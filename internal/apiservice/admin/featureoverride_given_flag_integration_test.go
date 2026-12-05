//go:build integration

package admin_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// CHAOS-14926 (owner decision on CHAOS-14922: hosted MCP and Ask Dev are two entitlements): POST
// /api/v1/admin/orgs/{org_id}/feature-overrides stores the flag it is given. An agent_context_runtime flag id stores an
// agent_context_runtime override, also for an organization that holds an ask_dev override and when no ask_dev flag
// exists; the ask_dev row is never touched.
func TestAdminFeatureOverrideCreateStoresTheGivenFlag(t *testing.T) {
	ctx := context.Background()
	root := repoRoot(t)

	orgPlain, orgWithChat := uuid.New(), uuid.New()
	superID := uuid.New()
	runtimeFlag, askFlag := uuid.New(), uuid.New()
	orgs := map[string]uuid.UUID{"plain": orgPlain, "chat": orgWithChat}

	venue := venueoracle.Start(t, ctx, venueoracle.Options{
		GoOnly: true,
		Root:   root,
		Seed: withTokenMemberships(func(t *testing.T, ctx context.Context, admin *pgxpool.Pool, v *venueoracle.Venue) map[string]map[string]any {
			t.Helper()
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := admin.Exec(ctx, sql, args...); err != nil {
					t.Fatalf("seed: %v\n%s", err, sql)
				}
			}
			for slug, id := range orgs {
				exec(`INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, $2, $2, 'team', 'stripe', true, now(), now())`, id, "given-"+slug)
			}
			exec(`INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, 'given-super@example.com', true, true, true, 0, now(), now())`, superID)
			exec(`DELETE FROM feature_flags WHERE key IN ('agent_context_runtime', 'ask_dev')`)
			exec(`INSERT INTO feature_flags (id, key, name, description, category, min_tier, is_enabled, is_beta, is_deprecated, created_at, updated_at)
VALUES ($1, 'agent_context_runtime', 'Agent Context Runtime', NULL, 'integrations', 'team', true, false, false, now(), now())`, runtimeFlag)
			exec(`INSERT INTO feature_flags (id, key, name, description, category, min_tier, is_enabled, is_beta, is_deprecated, created_at, updated_at)
VALUES ($1, 'ask_dev', 'Ask Dev', NULL, 'integrations', 'team', true, false, false, now(), now())`, askFlag)
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, uuid.New(), orgWithChat, askFlag)
			return map[string]map[string]any{
				"super": {"user_id": superID.String(), "email": "given-super@example.com", "is_superuser": true},
			}
		}),
	})
	base, pool := startGoServer(t, ctx, venue)
	auth := map[string]string{"Authorization": "Bearer " + venue.Tokens["super"]}
	path := func(org uuid.UUID) string { return "/api/v1/admin/orgs/" + org.String() + "/feature-overrides" }
	create := func(org, flag uuid.UUID) routeResponse {
		return doJSONRequest(t, base, http.MethodPost, path(org), fmt.Sprintf(`{"feature_id":%q}`, flag), auth)
	}
	storedKeys := func(org uuid.UUID) []string {
		t.Helper()
		rows, err := pool.Query(ctx, `SELECT f.key FROM org_feature_overrides o JOIN feature_flags f ON f.id = o.feature_id WHERE o.org_id = $1 ORDER BY f.key`, org)
		if err != nil {
			t.Fatalf("stored keys: %v", err)
		}
		defer rows.Close()
		var keys []string
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				t.Fatalf("scan: %v", err)
			}
			keys = append(keys, k)
		}
		return keys
	}
	wantCreated := func(t *testing.T, resp routeResponse) {
		t.Helper()
		if resp.status != http.StatusCreated {
			t.Fatalf("status=%d body=%s, want 201", resp.status, resp.body)
		}
		got := decodeObject(t, resp)
		if got["feature_key"] != "agent_context_runtime" || got["feature_id"] != runtimeFlag.String() {
			t.Fatalf("body=%s, want feature_key agent_context_runtime and its own flag id", resp.body)
		}
	}

	t.Run("agent_context_runtime flag id stores agent_context_runtime", func(t *testing.T) {
		wantCreated(t, create(orgPlain, runtimeFlag))
		if keys := storedKeys(orgPlain); len(keys) != 1 || keys[0] != "agent_context_runtime" {
			t.Fatalf("stored keys=%v, want [agent_context_runtime]", keys)
		}
	})

	t.Run("an ask_dev override does not block or take the agent_context_runtime grant", func(t *testing.T) {
		wantCreated(t, create(orgWithChat, runtimeFlag))
		if keys := storedKeys(orgWithChat); len(keys) != 2 || keys[0] != "agent_context_runtime" || keys[1] != "ask_dev" {
			t.Fatalf("stored keys=%v, want [agent_context_runtime ask_dev]", keys)
		}
	})

	// Last: it removes the ask_dev flag.
	t.Run("agent_context_runtime does not need the ask_dev flag", func(t *testing.T) {
		admin, err := pgxpool.New(ctx, venue.AdminURI(t, venue.GoDB))
		if err != nil {
			t.Fatalf("admin pool: %v", err)
		}
		defer admin.Close()
		org := uuid.New()
		for _, step := range []struct {
			sql  string
			args []any
		}{
			{`INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, 'given-noask', 'given-noask', 'team', 'stripe', true, now(), now())`, []any{org}},
			{`DELETE FROM org_feature_overrides WHERE feature_id = $1`, []any{askFlag}},
			{`DELETE FROM feature_flags WHERE id = $1`, []any{askFlag}},
		} {
			if _, err := admin.Exec(ctx, step.sql, step.args...); err != nil {
				t.Fatalf("seed: %v\n%s", err, step.sql)
			}
		}
		wantCreated(t, create(org, runtimeFlag))
		if keys := storedKeys(org); len(keys) != 1 || keys[0] != "agent_context_runtime" {
			t.Fatalf("stored keys=%v, want [agent_context_runtime]", keys)
		}
	})

	venueoracle.WriteGoOnlyProof(t, "CHAOS-14926 admin feature-override create stores the flag it is given")
}
