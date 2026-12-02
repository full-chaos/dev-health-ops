//go:build integration

package acr

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

var askDevWireNow = time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)

// askDevWireCase is one org state: an ask_dev override, a retired agent_context_runtime override, and the license
// features_override JSON (empty: no license row).
type askDevWireCase struct {
	name           string
	askDev, legacy bool
	license        string
	want           bool
}

var askDevWireCases = []askDevWireCase{
	{name: "no grant"},
	{name: "ask_dev override", askDev: true, want: true},
	{name: "retired override only", legacy: true},
	{name: "retired license JSON key only", license: `{"agent_context_runtime": true}`},
	{name: "retired override and license JSON key", legacy: true, license: `{"agent_context_runtime": true}`},
	{name: "ask_dev license JSON key", license: `{"ask_dev": true}`, want: true},
	{name: "ask_dev and retired override", askDev: true, legacy: true, want: true},
}

// askDevWireRig is a migrated Postgres with ask_dev and the retired agent_context_runtime flag rows registered, and
// accessOrg as an active community org.
func askDevWireRig(ctx context.Context, t *testing.T) (pool *pgxpool.Pool, askDevID, legacyID string) {
	t.Helper()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err = pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schemaFor(ctx, t, pool)
	if err := pool.QueryRow(ctx, `SELECT id::text FROM feature_flags WHERE key = 'agent_context_runtime'`).Scan(&legacyID); err != nil {
		t.Fatalf("the migrations register agent_context_runtime: %v", err)
	}
	askDevID = uuid.NewString()
	if _, err := pool.Exec(ctx, `DELETE FROM feature_flags WHERE key = 'ask_dev'`); err != nil {
		t.Fatal(err)
	}
	pgseed.FeatureFlag(ctx, t, pool, askDevID, "ask_dev", "community", true)
	pgseed.Org(ctx, t, pool, accessOrg.String(), "community")
	return pool, askDevID, legacyID
}

func (c askDevWireCase) seed(ctx context.Context, t *testing.T, pool *pgxpool.Pool, askDevID, legacyID string) {
	t.Helper()
	for _, statement := range []string{`DELETE FROM org_feature_overrides WHERE org_id = $1`, `DELETE FROM org_licenses WHERE org_id = $1`} {
		if _, err := pool.Exec(ctx, statement, accessOrg); err != nil {
			t.Fatal(err)
		}
	}
	if c.askDev {
		pgseed.OrgOverride(ctx, t, pool, accessOrg.String(), askDevID, true)
	}
	if c.legacy {
		pgseed.OrgOverride(ctx, t, pool, accessOrg.String(), legacyID, true)
	}
	if c.license != "" {
		pgseed.OrgLicense(ctx, t, pool, accessOrg.String(), "community", c.license)
	}
}

// bothAnswers reads the acr_entitlement.v1 body through the real entitlement store and the acr_principal_access.v1
// body through the real licensing decider (the users, memberships and inventory reads are the unit fakes).
func bothAnswers(t *testing.T, pool *pgxpool.Pool) (entitlement, access string) {
	t.Helper()
	server := newTestServer(PostgresEntitlementStore{Pool: pool, Now: func() time.Time { return askDevWireNow }})
	defer server.Close()
	response, err := getAuthed(server.URL + "/api/v1/internal/acr/entitlements/" + accessOrg.String())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("entitlement route status %d body %s", response.StatusCode, raw)
	}
	fixture := newAccessFixture()
	store := fixture.store()
	store.Features = licensing.PostgresStore{Pool: pool, Now: func() time.Time { return askDevWireNow }}
	rec := do(accessServer(t, store, accessCreds(), Deps{}), accessPath(accessOrg.String(), accessUser.String(), ""), "Bearer "+accessToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("access read status %d body %s", rec.Code, rec.Body.String())
	}
	return string(raw), rec.Body.String()
}

func wantAnswers(allowed bool) (entitlement, access string) {
	entitlement = fmt.Sprintf(`{"schema_version":"acr_entitlement.v1","org_id":%q,"agent_context_runtime":%t,"acr_service_model":false,"platform_model_fallback":false}`,
		accessOrg.String(), allowed)
	access = fmt.Sprintf(`{"schema_version":"acr_principal_access.v1","org_id":%q,"user_id":%q,"member":true,"impersonating":false,`+
		`"entitlements":{"ask_dev":%t,"agent_context_runtime":%t},"repository_scope":{"kind":"repos","repos":["acme/api","acme/web"]}}`,
		accessOrg.String(), accessUser.String(), allowed, allowed)
	return entitlement, access
}

// CHAOS-14806 (F36 = b): on both acr answers the agent_context_runtime field is the ask_dev decision alone, decided
// on migrated tables with the retired agent_context_runtime feature still registered: an org that holds the retired
// grant only (an override row, a license JSON key, or both) is closed on both fields. Field names, key order and
// schema versions are unchanged (exact bytes).
func TestBothACRAnswersServeTheAskDevDecisionWhileTheRetiredKeyIsRegistered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	pool, askDevID, legacyID := askDevWireRig(ctx, t)
	for _, c := range askDevWireCases {
		t.Run(c.name, func(t *testing.T) {
			c.seed(ctx, t, pool, askDevID, legacyID)
			gotEntitlement, gotAccess := bothAnswers(t, pool)
			wantEntitlement, wantAccess := wantAnswers(c.want)
			if gotEntitlement != wantEntitlement {
				t.Errorf("acr_entitlement.v1 body\n%s\nwant\n%s", gotEntitlement, wantEntitlement)
			}
			if gotAccess != wantAccess {
				t.Errorf("acr_principal_access.v1 body\n%s\nwant\n%s", gotAccess, wantAccess)
			}
		})
	}
}

// CHAOS-14806, P3b safety (the later delete migration removes the retired override rows and the
// agent_context_runtime feature_flags row; license JSON keys stay, Q4): after that delete both acr answers still
// answer 200 with the ask_dev decision, and the one reader that still decides the retired key by name,
// licensing.PostgresStore.Decide (LoadState, then Decide; the billing entitlements read reaches the same Decide
// through orgs.Decisions), decides it closed as not registered, with no error.
func TestTheRetiredKeyDecidesClosedWithoutErrorOnceItsRowsAreDeleted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	pool, askDevID, legacyID := askDevWireRig(ctx, t)
	for _, c := range askDevWireCases {
		t.Run(c.name, func(t *testing.T) {
			c.seed(ctx, t, pool, askDevID, legacyID)
			if _, err := pool.Exec(ctx, `DELETE FROM org_feature_overrides WHERE feature_id = $1::uuid`, legacyID); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM feature_flags WHERE id = $1::uuid`, legacyID); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, err := pool.Exec(ctx, `INSERT INTO feature_flags (id, key, name, min_tier, is_enabled, created_at, updated_at)
VALUES ($1::uuid, 'agent_context_runtime', 'Agent Context Runtime', 'community', true, now(), now()) ON CONFLICT DO NOTHING`, legacyID); err != nil {
					t.Fatal(err)
				}
			})
			gotEntitlement, gotAccess := bothAnswers(t, pool)
			wantEntitlement, wantAccess := wantAnswers(c.want)
			if gotEntitlement != wantEntitlement || gotAccess != wantAccess {
				t.Errorf("after the delete:\n%s\n%s\nwant\n%s\n%s", gotEntitlement, gotAccess, wantEntitlement, wantAccess)
			}
			decision, err := (licensing.PostgresStore{Pool: pool, Now: func() time.Time { return askDevWireNow }}).Decide(ctx, accessOrg.String(), "agent_context_runtime")
			if err != nil || decision.Allowed || decision.Reason != licensing.ReasonFeatureNotRegistered {
				t.Fatalf("Decide(agent_context_runtime) after the delete = %+v, %v; want closed, no error", decision, err)
			}
		})
	}
}
