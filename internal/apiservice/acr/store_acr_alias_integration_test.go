//go:build integration

package acr

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
)

// CHAOS-14926 (owner decision on CHAOS-14922: hosted MCP and Ask Dev are two entitlements): the entitlement route's
// agent_context_runtime is the agent_context_runtime grant only, decided through the real licensing read on migrated
// tables: each org holds an org override for none, one or both keys. ask_dev alone does not open it. The route body
// carries the same value. Those orgs are on the community plan; a team org with no override holds it by its plan.
func TestPostgresEntitlementStoreLookupFollowsTheAgentContextRuntimeGrantOnly(t *testing.T) {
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

	var runtimeID string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM feature_flags WHERE key = 'agent_context_runtime'`).Scan(&runtimeID); err != nil {
		t.Fatalf("the migrations register agent_context_runtime: %v", err)
	}
	askDevID := uuid.NewString()
	if _, err := pool.Exec(ctx, `DELETE FROM feature_flags WHERE key = 'ask_dev'`); err != nil {
		t.Fatal(err)
	}
	pgseed.FeatureFlag(ctx, t, pool, askDevID, "ask_dev", "community", true)

	store := PostgresEntitlementStore{Pool: pool, Now: func() time.Time { return time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC) }}
	mux := http.NewServeMux()
	for _, route := range Routes(Deps{Store: store, Auth: newFakeCredentials(), Workload: testWorkload}) {
		mux.Handle(route.Method+" "+route.Pattern, route.Handler)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	for _, tc := range []struct{ askDev, runtime bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("ask_dev=%v agent_context_runtime=%v", tc.askDev, tc.runtime), func(t *testing.T) {
			org := uuid.NewString()
			pgseed.Org(ctx, t, pool, org, "community")
			if tc.askDev {
				pgseed.OrgOverride(ctx, t, pool, org, askDevID, true)
			}
			if tc.runtime {
				pgseed.OrgOverride(ctx, t, pool, org, runtimeID, true)
			}
			got, err := store.Lookup(ctx, org)
			if err != nil {
				t.Fatal(err)
			}
			if got.AgentContextRuntime != tc.runtime {
				t.Fatalf("AgentContextRuntime = %v, want %v (the agent_context_runtime grant only)", got.AgentContextRuntime, tc.runtime)
			}
			response, err := getAuthed(server.URL + "/api/v1/internal/acr/entitlements/" + org)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := io.ReadAll(response.Body)
			response.Body.Close()
			want := fmt.Sprintf(`"org_id":%q,"agent_context_runtime":%v,`, org, tc.runtime)
			if response.StatusCode != http.StatusOK || !strings.Contains(string(raw), want) {
				t.Fatalf("status %d body %s, want 200 with %s", response.StatusCode, raw, want)
			}
		})
	}
	t.Run("team plan, no override: agent_context_runtime comes with the plan", func(t *testing.T) {
		org := uuid.NewString()
		pgseed.Org(ctx, t, pool, org, "team")
		got, err := store.Lookup(ctx, org)
		if err != nil {
			t.Fatal(err)
		}
		if !got.AgentContextRuntime {
			t.Fatal("AgentContextRuntime = false for a team org with no override, want true by its plan")
		}
		response, err := getAuthed(server.URL + "/api/v1/internal/acr/entitlements/" + org)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(response.Body)
		response.Body.Close()
		want := fmt.Sprintf(`"org_id":%q,"agent_context_runtime":true,`, org)
		if response.StatusCode != http.StatusOK || !strings.Contains(string(raw), want) {
			t.Fatalf("status %d body %s, want 200 with %s", response.StatusCode, raw, want)
		}
	})
}
