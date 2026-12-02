//go:build integration

package acr

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// CHAOS-14806 (F36 = b): the acr_entitlement.v1 wire field
// agent_context_runtime stays, and its value is the ask_dev decision alone,
// decided through the real licensing read on migrated tables. An org that
// holds only the retired agent_context_runtime grant (its rows are still
// present until the delete migration) is closed. The field names and the key
// order do not change.
func TestEntitlementRouteAgentContextRuntimeIsTheAskDevDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	pool, err := pgxpool.New(ctx, instance.URI)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	schemaFor(ctx, t, pool)

	var legacyID string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM feature_flags WHERE key = 'agent_context_runtime'`).Scan(&legacyID); err != nil {
		t.Fatalf("the migrations register agent_context_runtime: %v", err)
	}
	askDevID := uuid.NewString()
	if _, err := pool.Exec(ctx, `DELETE FROM feature_flags WHERE key = 'ask_dev'`); err != nil {
		t.Fatal(err)
	}
	pgseed.FeatureFlag(ctx, t, pool, askDevID, "ask_dev", "community", true)

	store := PostgresEntitlementStore{Pool: pool, Now: func() time.Time { return time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC) }}
	server := newTestServer(store)
	defer server.Close()
	for _, tc := range []struct{ askDev, legacy bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("ask_dev=%v legacy=%v", tc.askDev, tc.legacy), func(t *testing.T) {
			org := uuid.NewString()
			pgseed.Org(ctx, t, pool, org, "community")
			if tc.askDev {
				pgseed.OrgOverride(ctx, t, pool, org, askDevID, true)
			}
			if tc.legacy {
				pgseed.OrgOverride(ctx, t, pool, org, legacyID, true)
			}
			response, err := getAuthed(server.URL + "/api/v1/internal/acr/entitlements/" + org)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(response.Body)
			response.Body.Close()
			want := fmt.Sprintf(`{"schema_version":"acr_entitlement.v1","org_id":%q,"agent_context_runtime":%t,"acr_service_model":false,"platform_model_fallback":false}`,
				org, tc.askDev)
			if response.StatusCode != 200 || string(raw) != want {
				t.Fatalf("status %d body\n%s\nwant\n%s", response.StatusCode, raw, want)
			}
		})
	}
}
