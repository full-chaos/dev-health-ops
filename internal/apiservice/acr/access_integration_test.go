//go:build integration

package acr

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	devclickhouse "github.com/full-chaos/dev-health-go/clickhouse"
	"github.com/full-chaos/dev-health-go/workloadtoken"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	"github.com/full-chaos/dev-health-ops/internal/audit"
	"github.com/full-chaos/dev-health-ops/internal/auth/authapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/contracts"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/projectinventory"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/analytics"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/repoinventory"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pinrig"
	"github.com/full-chaos/dev-health-ops/internal/token"
)

// authServiceStates is auth-service's session state route as auth-service
// serves it: authapi.CompatRoutes, which mounts the route from the embedded
// endpoint-profile document, with the real go-api workload token check, over
// the rig's session store (the runtime role). It returns go-api's real
// sessionissue client, presenting the go-api workload token, so the access
// read decides on auth-service's own answer, read over HTTP.
func authServiceStates(t *testing.T, ctx context.Context, admin *pgxpool.Pool, rig *pinrig.PinRig) *sessionissue.Client {
	t.Helper()
	random := func() string {
		raw := make([]byte, 32)
		if _, err := rand.Read(raw); err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	keyDir := t.TempDir()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(keyDir, "k1.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	signer := token.NewFileSigner(token.FileConfig{KeyPath: keyPath, KeyID: "k1"})
	issuer, err := authapi.NewEdDSAIssuer("dev-health-api", signer, "https://auth.example.test")
	if err != nil {
		t.Fatal(err)
	}
	limits, err := authapi.NewLimits(httpapi.NewMemoryCounters(nil), random())
	if err != nil {
		t.Fatal(err)
	}
	projector, err := identity.New(identity.Config{Pool: admin, Schema: schema, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	plane, err := newIssuePlane("https://auth.access.example.test")
	if err != nil {
		t.Fatal(err)
	}
	workload, err := plane.workload()
	if err != nil {
		t.Fatal(err)
	}
	routes, err := authapi.CompatRoutes(authapi.CompatDeps{
		Sessions: rig.Sessions(), Users: authapi.PGUsers{Pool: admin}, Issuer: issuer, Logger: logger,
		Projector: projector, IssueWorkload: workload,
		AppendAudit: func(ctx context.Context, event audit.AuditEvent) error {
			return audit.Append(ctx, admin, schema, event)
		},
		Limits: limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mounted := false
	for _, route := range routes {
		mux.Handle(route.Method+" "+route.Pattern, route.Handler)
		mounted = mounted || route.Pattern == sessionissue.PathState
	}
	if !mounted {
		t.Fatalf("auth-service did not mount %s: the embedded endpoint-profile document has no row for it", sessionissue.PathState)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	if err := plane.seed(ctx, admin); err != nil {
		t.Fatal(err)
	}
	client, stop, err := plane.client(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	base, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	states, err := sessionissue.NewWorkload(base, client, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return states
}

// staticInventory is an org whose repositories exist and that the user reads by name: the empty-org probe and the
// read listing, fixed.
type staticInventory []string

func (s staticInventory) HasRepositories(context.Context, uuid.UUID) (bool, error) {
	return len(s) > 0, nil
}

func (s staticInventory) ReadableRepositories(context.Context, uuid.UUID, uuid.UUID) (sessionissue.Readable, error) {
	return sessionissue.Readable{Scope: sessionissue.ReadableRepositories, Repositories: s}, nil
}

func startAccessPostgres(t *testing.T, ctx context.Context) (*pgxpool.Pool, *containers.Instance) {
	t.Helper()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	})
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pgschema.Apply(ctx, t, pool)
	return pool, instance
}

func seedAccessUser(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, name string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO users (id, email, password_hash, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, $2, 'not-a-hash', true, true, false, 0, now(), now())`, id, "access-"+name+"@example.com"); err != nil {
		t.Fatalf("seed user %s: %v", name, err)
	}
}

func seedMembership(t *testing.T, ctx context.Context, pool *pgxpool.Pool, user, org uuid.UUID) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO memberships (id, user_id, org_id, role, joined_at, created_at, updated_at)
VALUES ($1, $2, $3, 'member', now(), now(), now())`, uuid.New(), user, org); err != nil {
		t.Fatalf("seed membership: %v", err)
	}
}

func setFeature(t *testing.T, ctx context.Context, pool *pgxpool.Pool, org uuid.UUID, key string, enabled bool) {
	t.Helper()
	if _, err := pool.Exec(ctx, `DELETE FROM org_feature_overrides WHERE org_id = $1 AND feature_id = (SELECT id FROM feature_flags WHERE key = $2)`, org, key); err != nil {
		t.Fatal(err)
	}
	var featureID string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM feature_flags WHERE key = $1`, key).Scan(&featureID); err != nil {
		t.Fatalf("feature %s is not registered by the migrations: %v", key, err)
	}
	pgseed.OrgOverride(ctx, t, pool, org.String(), featureID, enabled)
}

// TestPrincipalAccessReadsLiveStateEndToEnd drives the production store over a
// migrated public schema and a real auth schema whose sessions auth-service's
// own session store writes. The session is read from auth-service's session
// state route over HTTP (authServiceStates); go-api reads no auth table.
func TestPrincipalAccessReadsLiveStateEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pool, instance := startAccessPostgres(t, ctx)
	rig := pinrig.NewPinRig(t, ctx, pool, instance)

	org, otherOrg := uuid.New(), uuid.New()
	pgseed.Org(ctx, t, pool, org.String(), "community")
	pgseed.Org(ctx, t, pool, otherOrg.String(), "community")
	alice, bob := uuid.New(), uuid.New()
	seedAccessUser(t, ctx, pool, alice, "alice")
	seedAccessUser(t, ctx, pool, bob, "bob")
	seedMembership(t, ctx, pool, alice, org)
	seedMembership(t, ctx, pool, bob, org)
	setFeature(t, ctx, pool, org, "ask_dev", true)
	setFeature(t, ctx, pool, org, "agent_context_runtime", true)

	store := AccessStore{
		Organizations: postgresOrganizations{pool: pool},
		Reads:         policy.PGStore{Pool: pool},
		Features:      NewPostgresAccessStore(pool, policy.PGStore{Pool: pool}, nil, nil, nil).Features,
		Listing:       staticInventory{"acme/api"},
		Existence:     staticInventory{"acme/api"},
		Sessions:      authServiceStates(t, ctx, pool, rig),
	}
	read := func(t *testing.T, orgID, user uuid.UUID, sid *uuid.UUID) PrincipalAccess {
		t.Helper()
		access, err := store.Access(ctx, AccessQuery{OrgID: orgID, UserID: user, SessionID: sid})
		if err != nil {
			t.Fatalf("access: %v", err)
		}
		return access
	}
	aliceSession := rig.SignIn(t, ctx, alice, pinrig.BoundTo(org))
	bobSession := rig.SignIn(t, ctx, bob, pinrig.BoundTo(org))

	t.Run("live session, member, both flags, inventory", func(t *testing.T) {
		got := read(t, org, alice, &aliceSession)
		want := PrincipalAccess{Member: true, Session: &SessionAccess{Live: true, Reason: sessionReasonLive},
			AskDev: true, AgentContextRuntime: true, Repositories: []string{"acme/api"}, ListingReason: "repositories"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("access = %+v session %+v", got, got.Session)
		}
	})
	t.Run("another user's sid", func(t *testing.T) {
		if got := read(t, org, alice, &bobSession); got.Session.Live || got.Session.Reason != sessionReasonOtherUser {
			t.Fatalf("session = %+v", got.Session)
		}
	})
	t.Run("unknown sid", func(t *testing.T) {
		unknown := uuid.New()
		if got := read(t, org, alice, &unknown); got.Session.Live || got.Session.Reason != sessionReasonNotFound {
			t.Fatalf("session = %+v", got.Session)
		}
	})
	t.Run("not a member of the other org", func(t *testing.T) {
		if got := read(t, otherOrg, alice, &aliceSession); got.Member {
			t.Fatalf("member of an org with no membership row: %+v", got)
		}
	})
	t.Run("impersonation on, then off", func(t *testing.T) {
		impersonation := uuid.New()
		if _, err := pool.Exec(ctx, `INSERT INTO impersonation_sessions (id, admin_user_id, target_user_id, target_org_id, target_role, expires_at, created_at)
VALUES ($1, $2, $3, $4, 'member', now() + interval '1 hour', now())`, impersonation, alice, bob, org); err != nil {
			t.Fatal(err)
		}
		if got := read(t, org, alice, &aliceSession); !got.Impersonating || !got.Session.Impersonating {
			t.Fatalf("impersonating = %v (session %+v) while an impersonation is active", got.Impersonating, got.Session)
		}
		if got := read(t, org, alice, nil); !got.Impersonating {
			t.Fatal("a row-only read (no sid) does not see an active impersonation")
		}
		if got := read(t, org, bob, &bobSession); got.Session.Impersonating {
			t.Fatal("the impersonated user is not the one impersonating")
		}
		if _, err := pool.Exec(ctx, `UPDATE impersonation_sessions SET ended_at = now() WHERE id = $1`, impersonation); err != nil {
			t.Fatal(err)
		}
		if got := read(t, org, alice, &aliceSession); got.Impersonating || got.Session.Impersonating {
			t.Fatal("impersonating = true after the impersonation ended")
		}
	})
	t.Run("flag off is read on the next call", func(t *testing.T) {
		setFeature(t, ctx, pool, org, "ask_dev", false)
		// The org still holds the retired agent_context_runtime grant: it opens nothing (CHAOS-14806).
		if got := read(t, org, alice, nil); got.AskDev || got.AgentContextRuntime {
			t.Fatalf("ask_dev=%v agent_context_runtime=%v after ask_dev off, want both false", got.AskDev, got.AgentContextRuntime)
		}
		setFeature(t, ctx, pool, org, "ask_dev", true)
	})
	t.Run("stale token_version", func(t *testing.T) {
		session := rig.SignIn(t, ctx, bob, pinrig.BoundTo(org))
		if _, err := pool.Exec(ctx, `UPDATE users SET token_version = token_version + 1 WHERE id = $1`, bob); err != nil {
			t.Fatal(err)
		}
		if got := read(t, org, bob, &session); got.Session.Live || got.Session.Reason != sessionReasonVersionStale {
			t.Fatalf("session = %+v after a token_version bump", got.Session)
		}
	})
	t.Run("revoked session", func(t *testing.T) {
		session := rig.SignIn(t, ctx, alice, pinrig.BoundTo(org))
		if got := read(t, org, alice, &session); !got.Session.Live {
			t.Fatalf("new session not live: %+v", got.Session)
		}
		rig.Revoke(t, ctx, session)
		if got := read(t, org, alice, &session); got.Session.Live || got.Session.Reason != sessionReasonRevoked {
			t.Fatalf("session = %+v after revoke", got.Session)
		}
		if got := read(t, org, alice, &aliceSession); !got.Session.Live {
			t.Fatal("revoking one session ended another")
		}
	})
	t.Run("membership removed is read on the next call", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `DELETE FROM memberships WHERE user_id = $1 AND org_id = $2`, bob, org); err != nil {
			t.Fatal(err)
		}
		if got := read(t, org, bob, nil); got.Member {
			t.Fatal("member after the membership row was deleted")
		}
	})
	t.Run("deactivated user", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `UPDATE users SET is_active = false WHERE id = $1`, alice); err != nil {
			t.Fatal(err)
		}
		if got := read(t, org, alice, nil); got.Member {
			t.Fatal("a deactivated user reads as a member")
		}
		if _, err := pool.Exec(ctx, `UPDATE users SET is_active = true WHERE id = $1`, alice); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unknown org", func(t *testing.T) {
		if _, err := store.Access(ctx, AccessQuery{OrgID: uuid.New(), UserID: alice}); !errors.Is(err, ErrOrgUnknown) {
			t.Fatalf("err = %v, want ErrOrgUnknown", err)
		}
	})
	t.Run("store outage is unavailable", func(t *testing.T) {
		closed, err := pgxpool.New(ctx, instance.URI)
		if err != nil {
			t.Fatal(err)
		}
		closed.Close()
		down := store
		down.Organizations = postgresOrganizations{pool: closed}
		if _, err := down.Access(ctx, AccessQuery{OrgID: org, UserID: alice}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
	})

	// Latency receipt (CHAOS-12084 asks for p50/p95; target p95 < 100 ms). The
	// compose stack is not usable for lanes (2026-10-29), so the numbers come
	// from this run's containers. Recorded, not asserted: CI runners vary.
	const samples = 200
	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		started := time.Now()
		if _, err := store.Access(ctx, AccessQuery{OrgID: org, UserID: alice, SessionID: &aliceSession}); err != nil {
			t.Fatal(err)
		}
		durations = append(durations, time.Since(started))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	t.Logf("RECEIPT principal_access_postgres samples=%d p50=%s p95=%s max=%s", samples,
		durations[samples/2], durations[samples*95/100], durations[samples-1])
}

// TestPrincipalAccessSessionIsBoundToTheOrgAndItsExpiry holds the session.live
// clauses of the contract (design §2.4: "bound to the org, is not expired")
// on auth-service's own answer (acp ruling D6559). Every session is made by
// auth-service's own session store: one bound to another organization the user
// is also a member of, one bound to no organization, one older than a password
// change, one past its absolute lifetime, one past its refresh (idle)
// lifetime. Each reads session.live false with its reason; a session bound to
// the requested organization and within both lifetimes stays live. An
// auth-service without the state route is a 503, never a session that is not
// live.
func TestPrincipalAccessSessionIsBoundToTheOrgAndItsExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pool, instance := startAccessPostgres(t, ctx)
	rig := pinrig.NewPinRig(t, ctx, pool, instance)

	org, otherOrg := uuid.New(), uuid.New()
	pgseed.Org(ctx, t, pool, org.String(), "community")
	pgseed.Org(ctx, t, pool, otherOrg.String(), "community")
	alice, carol := uuid.New(), uuid.New()
	seedAccessUser(t, ctx, pool, alice, "alice")
	seedAccessUser(t, ctx, pool, carol, "carol")
	seedMembership(t, ctx, pool, alice, org)
	seedMembership(t, ctx, pool, alice, otherOrg)
	seedMembership(t, ctx, pool, carol, org)
	setFeature(t, ctx, pool, org, "ask_dev", true)
	setFeature(t, ctx, pool, org, "agent_context_runtime", true)

	store := AccessStore{
		Organizations: postgresOrganizations{pool: pool},
		Reads:         policy.PGStore{Pool: pool},
		Features:      NewPostgresAccessStore(pool, policy.PGStore{Pool: pool}, nil, nil, nil).Features,
		Listing:       staticInventory{"acme/api"},
		Existence:     staticInventory{"acme/api"},
		Sessions:      authServiceStates(t, ctx, pool, rig),
	}
	read := func(t *testing.T, user, sid uuid.UUID) *SessionAccess {
		t.Helper()
		access, err := store.Access(ctx, AccessQuery{OrgID: org, UserID: user, SessionID: &sid})
		if err != nil {
			t.Fatalf("access: %v", err)
		}
		if access.Session == nil {
			t.Fatal("a read with a sid answered no session")
		}
		return access.Session
	}
	want := func(t *testing.T, user, sid uuid.UUID, live bool, reason string) {
		t.Helper()
		if got := read(t, user, sid); got.Live != live || got.Reason != reason {
			t.Fatalf("session = %+v, want live=%v reason=%s", got, live, reason)
		}
	}

	const life = 2 * time.Second
	bound := rig.SignIn(t, ctx, alice, pinrig.BoundTo(org))
	otherOrgSession := rig.SignIn(t, ctx, alice, pinrig.BoundTo(otherOrg))
	unbound := rig.SignIn(t, ctx, alice)
	stamped := rig.SignIn(t, ctx, carol, pinrig.BoundTo(org))
	absolute := rig.SignIn(t, ctx, alice, pinrig.BoundTo(org), pinrig.Lifetimes(life, 0))
	idle := rig.SignIn(t, ctx, alice, pinrig.BoundTo(org), pinrig.Lifetimes(0, life))
	for name, sid := range map[string]uuid.UUID{"bound": bound, "absolute": absolute, "idle": idle} {
		if got := read(t, alice, sid); !got.Live {
			t.Fatalf("%s session not live while within its lifetime: %+v", name, got)
		}
	}
	want(t, carol, stamped, true, sessionReasonLive)
	// A password change after the session was created: auth-service's
	// effective revoke (Store.Current) ends it.
	if _, err := pool.Exec(ctx, `INSERT INTO auth.users (principal_id, email, email_lower, password_updated_at)
		VALUES ($1, $2, $2, clock_timestamp())
		ON CONFLICT (principal_id) DO UPDATE SET password_updated_at = EXCLUDED.password_updated_at`,
		carol.String(), carol.String()+"@example.com"); err != nil {
		t.Fatalf("password stamp: %v", err)
	}

	t.Run("a session bound to another organization", func(t *testing.T) {
		want(t, alice, otherOrgSession, false, sessionReasonOrgMismatch)
	})
	t.Run("a session bound to no organization", func(t *testing.T) {
		want(t, alice, unbound, false, sessionReasonOrgMismatch)
	})
	t.Run("a session older than a password change", func(t *testing.T) {
		want(t, carol, stamped, false, sessionReasonRevoked)
	})
	time.Sleep(life + 500*time.Millisecond)
	t.Run("past its absolute lifetime", func(t *testing.T) {
		want(t, alice, absolute, false, sessionReasonExpired)
	})
	t.Run("past its refresh lifetime", func(t *testing.T) {
		want(t, alice, idle, false, sessionReasonExpired)
	})
	t.Run("bound and within both lifetimes", func(t *testing.T) {
		want(t, alice, bound, true, sessionReasonLive)
	})
	t.Run("an auth-service without the state route is unavailable", func(t *testing.T) {
		older := httptest.NewServer(http.NotFoundHandler())
		t.Cleanup(older.Close)
		base, err := url.Parse(older.URL)
		if err != nil {
			t.Fatal(err)
		}
		plane, err := newIssuePlane("https://auth.access.example.test")
		if err != nil {
			t.Fatal(err)
		}
		workload, stop, err := plane.client(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stop)
		client, err := sessionissue.NewWorkload(base, workload, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		down := store
		down.Sessions = client
		if _, err := down.Access(ctx, AccessQuery{OrgID: org, UserID: alice, SessionID: &bound}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
	})
}

// TestClickHouseRepositoryExistenceEqualsTheCatalogBeingNonEmpty is the
// differential check of the empty-org probe (acp ruling Q3 on CHAOS-13561):
// go-api's ClickHouseRepositoryExistence on a native connection says an org has
// repositories exactly when query-api's catalog REPO dimension (the inventory
// the access read served before the read listing) is non-empty, over the same
// migrated repos table. An org above the catalog's limit has repositories: the
// probe reads one row and holds no limit.
func TestClickHouseRepositoryExistenceEqualsTheCatalogBeingNonEmpty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate ClickHouse: %v", err)
		}
	})
	chschema.Apply(ctx, t, instance)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := devclickhouse.NewClickHouseQueryClientWithOptions(devclickhouse.Options{DSN: instance.URI})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	org, other, empty, malformed, nested, big := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	insert := func(orgID uuid.UUID, repo string) {
		t.Helper()
		if err := conn.Exec(ctx, `INSERT INTO repos (id, repo, org_id, provider, last_synced) VALUES (?, ?, ?, ?, ?)`,
			uuid.New(), repo, orgID.String(), "github", time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	for _, repo := range []string{"Acme/Web", " acme/api ", "acme/api", "not-a-slug", "a/b/c"} {
		insert(org, repo)
	}
	insert(other, "elsewhere/repo")
	for _, repo := range []string{"not-a-slug", "a//b", "*", "a/b/", " "} {
		insert(malformed, repo)
	}
	for _, repo := range []string{"grp/sub/api", " Grp/Sub/Deep/Web "} {
		insert(nested, repo)
	}
	for i := 0; i <= repoinventory.Limit+4; i++ {
		insert(big, fmt.Sprintf("acme/r%03d", i))
	}

	probe := ClickHouseRepositoryExistence{Conn: conn}
	catalog := func(orgID uuid.UUID) []string {
		t.Helper()
		result, degraded, err := analytics.ResolveCatalog(ctx, client, orgID.String(), dimensionRef(model.DimensionInputRepo), nil)
		if err != nil || degraded {
			t.Fatalf("catalog: %v degraded=%v", err, degraded)
		}
		values := make([]string, 0, len(result.Values))
		for _, value := range result.Values {
			values = append(values, value.Value)
		}
		return values
	}
	for name, orgID := range map[string]uuid.UUID{"seeded": org, "other": other, "empty": empty, "malformed only": malformed, "nested only": nested} {
		got, err := probe.HasRepositories(ctx, orgID)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if want := len(catalog(orgID)) > 0; got != want {
			t.Fatalf("%s: probe %v, catalog non-empty %v", name, got, want)
		}
	}
	if got, err := probe.HasRepositories(ctx, big); err != nil || !got {
		t.Fatalf("an org above the catalog limit: %v, %v; want true", got, err)
	}
	if got, err := probe.HasRepositories(ctx, nested); err != nil || !got {
		t.Fatalf("a nested-only org: %v, %v; want true", got, err)
	}
	if got, want := catalog(nested), []string{"grp/sub/api", "grp/sub/deep/web"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("nested-only catalog = %v, want %v", got, want)
	}
	if got, err := probe.HasRepositories(ctx, malformed); err != nil || got {
		t.Fatalf("a malformed-only org: %v, %v; want false", got, err)
	}

	const samples = 200
	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		started := time.Now()
		if _, err := probe.HasRepositories(ctx, big); err != nil {
			t.Fatal(err)
		}
		durations = append(durations, time.Since(started))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	t.Logf("RECEIPT principal_access_existence_probe samples=%d p50=%s p95=%s max=%s", samples,
		durations[samples/2], durations[samples*95/100], durations[samples-1])
}

func dimensionRef(d model.DimensionInput) *model.DimensionInput { return &d }

// TestClickHouseProjectInventoryReadsTheOrgsProjects runs the project
// inventory read (projectinventory over go-api's native connection) on a
// migrated projects table: the org's (provider, id) pairs as stored, one per
// project however many row versions the ReplacingMergeTree holds, sorted; no
// row with an empty provider or id, no other org's project; an org with none
// is an empty list; an inventory above the limit is refused, never truncated.
func TestClickHouseProjectInventoryReadsTheOrgsProjects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate ClickHouse: %v", err)
		}
	})
	chschema.Apply(ctx, t, instance)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	org, other, empty, big := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	insert := func(orgID uuid.UUID, provider, id, name string, at time.Time) {
		t.Helper()
		if err := conn.Exec(ctx, `INSERT INTO projects (id, org_id, provider, name, updated_at) VALUES (?, ?, ?, ?, ?)`,
			id, orgID.String(), provider, name, at); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	insert(org, "linear", "P-2", "Payments", now.Add(-time.Hour))
	insert(org, "linear", "P-2", "Payments (renamed)", now)
	insert(org, "jira", "10001", "Platform", now)
	insert(org, "Linear", "p-1", "Case kept", now)
	insert(org, "", "orphan", "No provider", now)
	insert(org, "jira", "", "No id", now)
	insert(other, "linear", "P-9", "Another org", now)
	for i := 0; i <= projectinventory.Limit; i++ {
		insert(big, "jira", fmt.Sprintf("%04d", i), "Many", now)
	}
	inventory := ClickHouseProjectInventory{Conn: conn}

	got, err := inventory.Projects(ctx, org)
	if err != nil {
		t.Fatal(err)
	}
	want := []projectinventory.Item{{Provider: "Linear", ID: "p-1"}, {Provider: "jira", ID: "10001"}, {Provider: "linear", ID: "P-2"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projects = %+v, want %+v", got, want)
	}
	if got, err := inventory.Projects(ctx, empty); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("an org with no projects: %#v, %v; want a non-nil empty list", got, err)
	}
	if got, err := inventory.Projects(ctx, big); !errors.Is(err, projectinventory.ErrOverLimit) || got != nil {
		t.Fatalf("an org above the limit: %d projects, %v; want ErrOverLimit", len(got), err)
	}
}

// issuePlane is go-api's workload principal and one in-memory Ed25519 key: auth-service's key set and subject for
// the session issue route, and go-api's workload token client whose exchange answers a token that key signed.
// Kept local (no shared test API); it folds into internal/testsupport/workloadclient once CHAOS-12782 lands.
type issuePlane struct {
	issuer    string
	principal uuid.UUID
	subject   string
	private   ed25519.PrivateKey
	set       token.KeySet
}

const issuePlaneKeyID = "issue-workload-test"

func newIssuePlane(issuer string) (*issuePlane, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	set, err := token.NewKeySet([]token.Key{{KeyID: issuePlaneKeyID, State: token.StateActive, Algorithm: token.Algorithm, PublicKey: public}})
	if err != nil {
		return nil, err
	}
	principal := uuid.New()
	return &issuePlane{issuer: issuer, principal: principal, subject: session.WirePrincipalID(principal), private: private, set: set}, nil
}

// KeySet is the published key set (an authapi.KeySetSource).
func (p *issuePlane) KeySet(context.Context) (token.KeySet, error) { return p.set, nil }

// workload is the session issue route's workload path over the plane's key and subject.
func (p *issuePlane) workload() (*authapi.SessionIssueWorkload, error) {
	return authapi.NewSessionIssueWorkload(authapi.SessionIssueWorkloadConfig{IssuerURL: p.issuer, Keys: p, Subject: p.subject})
}

// mint is a fresh go-api workload token for auth-service, valid 300 s.
func (p *issuePlane) mint() (string, error) {
	now := time.Now()
	claims, err := json.Marshal(contracts.WorkloadTokenClaims{
		Iss: p.issuer, Aud: "auth-service", Sub: p.subject, PrincipalType: "workload", Jti: uuid.NewString(),
		Iat: now.Unix(), Nbf: now.Unix(), Exp: now.Unix() + 300,
	})
	if err != nil {
		return "", err
	}
	header, err := json.Marshal(map[string]string{"alg": token.Algorithm, "kid": issuePlaneKeyID, "typ": contracts.WorkloadTokenTyp})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	input := enc.EncodeToString(header) + "." + enc.EncodeToString(claims)
	return input + "." + enc.EncodeToString(ed25519.Sign(p.private, []byte(input))), nil
}

// seed writes the workload principal to auth.principals: the audit rows name it as their actor.
func (p *issuePlane) seed(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `INSERT INTO auth.principals (id, kind, display_name) VALUES ($1, 'workload', 'go-api-test')`, p.principal.String())
	return err
}

// client is go-api's workload token client over a bootstrap file in dir; its exchange (a local server, stopped by
// stop) answers a fresh mint on every exchange.
func (p *issuePlane) client(dir string) (client *workloadtoken.Client, stop func(), err error) {
	exchange := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		minted, err := p.mint()
		if err != nil {
			http.Error(w, "mint", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": minted, "issued_token_type": workloadtoken.TokenTypeJWT, "token_type": "Bearer", "expires_in": 300})
	}))
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		exchange.Close()
		return nil, nil, err
	}
	path := filepath.Join(dir, "bootstrap")
	if err := os.WriteFile(path, []byte(workloadtoken.BootstrapPrefix+base64.RawURLEncoding.EncodeToString(random)), 0o600); err != nil {
		exchange.Close()
		return nil, nil, err
	}
	client, err = workloadtoken.New(workloadtoken.Config{ExchangeURL: exchange.URL, AllowPlainHTTP: true, Issuer: p.issuer,
		Subject: workloadtoken.BootstrapCredentialFile(path), Transport: &http.Transport{}})
	if err != nil {
		exchange.Close()
		return nil, nil, err
	}
	return client, exchange.Close, nil
}
