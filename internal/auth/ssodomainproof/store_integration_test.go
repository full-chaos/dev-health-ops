//go:build integration

package ssodomainproof_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/ssodomainproof"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
)

// Every proof write commits on a real PostgreSQL as auth-service's runtime role (a LOGIN role with the posture's grants,
// not the superuser): issue, check, verify, lapse and delete each take the row to its state with exactly one audit row
// of the write's event type and no outbox row; the token is never stored, only its digest; every read and write is
// keyed by the organization; and one verified organization per domain holds (migration 0061).
func TestEveryProofWriteCommitsAsTheRuntimeRoleWithOneAuditRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, runtime, schema, orgs, who := proofEnv(t, ctx, 2)
	orgA, orgB := orgs[0], orgs[1]
	now := time.Now().UTC().Truncate(time.Microsecond)
	store := ssodomainproof.Store{Pool: runtime, Schema: schema, Now: func() time.Time { return now }}

	counts := func(eventType string) (audits, outbox int) {
		t.Helper()
		if err := admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM auth.security_audit_events WHERE event_type = $1),
			(SELECT count(*) FROM auth.auth_outbox_events)`, eventType).Scan(&audits, &outbox); err != nil {
			t.Fatal(err)
		}
		return
	}
	write := func(name, eventType string, do func() (ssodomainproof.Proof, error), wantState string) ssodomainproof.Proof {
		t.Helper()
		a0, o0 := counts(eventType)
		p, err := do()
		a1, o1 := counts(eventType)
		if err != nil || p.State != wantState || a1-a0 != 1 || o1-o0 != 0 {
			t.Fatalf("%s: err=%v, state %q (want %q), %s audit rows +%d (want +1), outbox rows +%d (want +0)", name, err, p.State, wantState, eventType, a1-a0, o1-o0)
		}
		return p
	}
	const domain = "corp.example.test"
	token, hash, err := ssodomainproof.NewToken(randomBytes{})
	if err != nil {
		t.Fatal(err)
	}
	issued := write("issue", ssodomainproof.EventIssued, func() (ssodomainproof.Proof, error) { return store.Issue(ctx, orgA, domain, hash, who) }, ssodomainproof.StatePending)
	if !issued.ExpiresAt.Equal(now.Add(ssodomainproof.PendingWindow)) || issued.TokenHash != hash {
		t.Fatalf("issued %+v, want the digest and a pending window", issued)
	}
	var stored int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM auth.sso_domain_proofs WHERE token_hash = $1 OR token_hash = $2`, token, hash).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("rows holding the token or its digest: %d (%v), want the one digest row", stored, err)
	}
	if _, err := store.Get(ctx, orgB, domain); !errors.Is(err, ssodomainproof.ErrNotFound) {
		t.Fatalf("organization B reads organization A's proof: %v", err)
	}
	notVerified := ssodomainproof.Result{Outcome: ssodomainproof.NotVerified, Reason: ssodomainproof.ReasonNoRecord}
	checked := write("check", ssodomainproof.EventChecked, func() (ssodomainproof.Proof, error) {
		return store.RecordCheck(ctx, orgA, issued, notVerified, who)
	}, ssodomainproof.StatePending)
	if checked.CheckedAt == nil || checked.VerifiedAt != nil {
		t.Fatalf("checked %+v", checked)
	}
	if _, err := store.RecordCheck(ctx, orgA, issued, notVerified, who); err != nil {
		t.Fatalf("a check of an unchanged digest and state: %v", err)
	}
	verified := write("verify", ssodomainproof.EventVerified, func() (ssodomainproof.Proof, error) {
		return store.RecordCheck(ctx, orgA, checked, ssodomainproof.Result{Outcome: ssodomainproof.Verified}, who)
	}, ssodomainproof.StateVerified)
	if verified.VerifiedAt == nil || !verified.ExpiresAt.Equal(now.Add(ssodomainproof.VerifiedValidity)) || !verified.Current(now) {
		t.Fatalf("verified %+v", verified)
	}
	if _, err := store.Issue(ctx, orgA, domain, ssodomainproof.HashToken("other"), who); !errors.Is(err, ssodomainproof.ErrAlreadyVerified) {
		t.Fatalf("an issue over a verified current proof: %v, want ErrAlreadyVerified", err)
	}
	if _, err := store.RecordCheck(ctx, orgA, checked, ssodomainproof.Result{Outcome: ssodomainproof.Verified}, who); !errors.Is(err, ssodomainproof.ErrChanged) {
		t.Fatalf("a check of a stale state: %v, want ErrChanged", err)
	}

	// Organization B holds a pending proof of the same domain; its verify is refused while A's proof is verified.
	_, hashB, _ := ssodomainproof.NewToken(randomBytes{})
	pendingB := write("issue B", ssodomainproof.EventIssued, func() (ssodomainproof.Proof, error) { return store.Issue(ctx, orgB, domain, hashB, who) }, ssodomainproof.StatePending)
	a0, _ := counts(ssodomainproof.EventVerified)
	if _, err := store.RecordCheck(ctx, orgB, pendingB, ssodomainproof.Result{Outcome: ssodomainproof.Verified}, who); !errors.Is(err, ssodomainproof.ErrClaimed) {
		t.Fatalf("a second organization's verify: %v, want ErrClaimed", err)
	}
	if a1, _ := counts(ssodomainproof.EventVerified); a1 != a0 {
		t.Fatal("a refused verify wrote an audit row")
	}
	if p, _ := store.Get(ctx, orgB, domain); p.State != ssodomainproof.StatePending {
		t.Fatalf("organization B's proof is %s, want pending", p.State)
	}

	lapsed := write("lapse", ssodomainproof.EventLapsed, func() (ssodomainproof.Proof, error) {
		return store.RecordCheck(ctx, orgA, verified, notVerified, who)
	}, ssodomainproof.StatePending)
	if lapsed.VerifiedAt != nil || !lapsed.ExpiresAt.Equal(now.Add(ssodomainproof.PendingWindow)) {
		t.Fatalf("lapsed %+v", lapsed)
	}
	write("verify B after A lapsed", ssodomainproof.EventVerified, func() (ssodomainproof.Proof, error) {
		return store.RecordCheck(ctx, orgB, pendingB, ssodomainproof.Result{Outcome: ssodomainproof.Verified}, who)
	}, ssodomainproof.StateVerified)

	list, total, err := store.List(ctx, orgA, 50, 0)
	if err != nil || total != 1 || len(list) != 1 || list[0].Domain != domain || list[0].OrganizationID != orgA {
		t.Fatalf("list of A: %+v %d %v", list, total, err)
	}
	if err := store.Delete(ctx, orgB, "missing.example.test", who); !errors.Is(err, ssodomainproof.ErrNotFound) {
		t.Fatalf("delete of a missing proof: %v", err)
	}
	d0, _ := counts(ssodomainproof.EventDeleted)
	if err := store.Delete(ctx, orgA, domain, who); err != nil {
		t.Fatal(err)
	}
	if d1, _ := counts(ssodomainproof.EventDeleted); d1-d0 != 1 {
		t.Fatalf("delete wrote %d audit rows, want 1", d1-d0)
	}
	if _, err := store.Get(ctx, orgA, domain); !errors.Is(err, ssodomainproof.ErrNotFound) {
		t.Fatalf("A's proof after delete: %v", err)
	}
	if p, err := store.Get(ctx, orgB, domain); err != nil || p.State != ssodomainproof.StateVerified {
		t.Fatalf("A's delete touched B's proof: %+v %v", p, err)
	}
	if _, err := runtime.Exec(ctx, `DELETE FROM auth.sso_domain_proofs`); err == nil {
		t.Fatal("a write outside audit.Commit was admitted")
	}
}

// proofEnv is a migrated PostgreSQL with auth-service's runtime role (a LOGIN role with the posture's grants, not the
// superuser), orgCount projected organizations and one projected actor.
func proofEnv(t *testing.T, ctx context.Context, orgCount int) (*pgxpool.Pool, *pgxpool.Pool, authschema.ValidatedIdentifier, []uuid.UUID, ssodomainproof.Actor) {
	t.Helper()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = instance.Close(closeCtx)
	})
	admin, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	pgschema.Apply(ctx, t, admin)
	role, err := containers.RoleName("ssodomainproof_runtime", instance)
	if err != nil {
		t.Fatal(err)
	}
	const password = "ssodomainproof-test-only-not-a-credential"
	if _, err := admin.Exec(ctx, fmt.Sprintf(`CREATE ROLE %q LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`, role, password)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containers.DropRole(admin, role, t.Logf) })
	if _, err := authschema.Apply(ctx, admin, authschema.Options{Schema: "auth", RuntimeRole: role, UsersOwned: true}); err != nil {
		t.Fatalf("authschema.Apply: %v", err)
	}
	cfg := admin.Config().Copy()
	cfg.ConnConfig.User, cfg.ConnConfig.Password = role, password
	runtime, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	schema, err := authschema.NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	orgs := make([]uuid.UUID, orgCount)
	for i := range orgs {
		orgs[i] = uuid.New()
	}
	actor := uuid.New()
	for _, org := range orgs {
		if _, err := admin.Exec(ctx, `INSERT INTO public.organizations (id, slug, name) VALUES ($1, $2, 'domain-proof-test')`, org, "dp-"+org.String()[:8]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := admin.Exec(ctx, `INSERT INTO public.users
	(id, email, password_hash, auth_provider, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, $2, NULL, 'local', true, true, false, 0, now(), now())`, actor, "dp-actor-"+actor.String()[:8]+"@example.test"); err != nil {
		t.Fatal(err)
	}
	ids, err := identity.New(identity.Config{Pool: runtime, Schema: schema, UsersOwnedByAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, org := range orgs {
		if err := ids.ProjectOrganization(ctx, org); err != nil {
			t.Fatalf("ProjectOrganization: %v", err)
		}
	}
	if err := ids.Project(ctx, actor); err != nil {
		t.Fatalf("Project: %v", err)
	}
	return admin, runtime, schema, orgs, ssodomainproof.Actor{PrincipalID: &actor}
}

// A verified claim past its 365-day validity no longer holds the domain: a second organization's verify lapses the
// expired claim (with its own audit row, organization = the claim's) and verifies. Control: an unexpired claim of
// another organization still refuses the verify (ErrClaimed) and writes nothing.
func TestAVerifyLapsesAnotherOrganizationsExpiredVerifiedClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, runtime, schema, orgs, who := proofEnv(t, ctx, 2)
	orgA, orgB := orgs[0], orgs[1]
	then := time.Now().UTC().Truncate(time.Microsecond)
	later := then.Add(ssodomainproof.VerifiedValidity + 24*time.Hour)
	early := ssodomainproof.Store{Pool: runtime, Schema: schema, Now: func() time.Time { return then }}
	late := ssodomainproof.Store{Pool: runtime, Schema: schema, Now: func() time.Time { return later }}
	verified := ssodomainproof.Result{Outcome: ssodomainproof.Verified}
	const domain = "claimed.example.test"
	_, hashA, _ := ssodomainproof.NewToken(randomBytes{})
	pendingA, err := early.Issue(ctx, orgA, domain, hashA, who)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := early.RecordCheck(ctx, orgA, pendingA, verified, who); err != nil {
		t.Fatalf("organization A's verify: %v", err)
	}
	_, hashB, _ := ssodomainproof.NewToken(randomBytes{})
	pendingB, err := early.Issue(ctx, orgB, domain, hashB, who)
	if err != nil {
		t.Fatal(err)
	}
	lapsedRows := func() int {
		t.Helper()
		var n int
		if err := admin.QueryRow(ctx, `SELECT count(*) FROM auth.security_audit_events WHERE event_type = $1 AND organization_id = $2`,
			ssodomainproof.EventLapsed, orgA).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Control: A's claim is current, so B's verify is refused and nothing moves.
	if _, err := early.RecordCheck(ctx, orgB, pendingB, verified, who); !errors.Is(err, ssodomainproof.ErrClaimed) {
		t.Fatalf("a verify against a current claim: %v, want ErrClaimed", err)
	}
	if a, _ := early.Get(ctx, orgA, domain); a.State != ssodomainproof.StateVerified || lapsedRows() != 0 {
		t.Fatalf("a refused verify moved the current claim: %+v, lapsed rows %d", a, lapsedRows())
	}
	// A's claim is past its validity: B's verify lapses it and verifies.
	got, err := late.RecordCheck(ctx, orgB, pendingB, verified, who)
	if err != nil || got.State != ssodomainproof.StateVerified {
		t.Fatalf("a verify against an expired claim: %+v %v, want verified", got, err)
	}
	a, err := late.Get(ctx, orgA, domain)
	if err != nil || a.State != ssodomainproof.StatePending || a.VerifiedAt != nil {
		t.Fatalf("the expired claim is %+v (%v), want pending", a, err)
	}
	if n := lapsedRows(); n != 1 {
		t.Fatalf("the expired claim's lapse wrote %d audit rows of organization A, want 1", n)
	}
}

// randomBytes is a counter source, so the test needs no entropy and two tokens differ.
type randomBytes struct{}

var next byte

func (randomBytes) Read(p []byte) (int, error) {
	next++
	for i := range p {
		p[i] = next + byte(i)
	}
	return len(p), nil
}
