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

func TestAdminFeatureOverrideCreateStoresCanonicalAskDevKey(t *testing.T) {
	ctx := context.Background()
	root := repoRoot(t)

	orgLegacy, orgDup, orgPatch, orgOld := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	oldLegacyRow := uuid.New()
	superID := uuid.New()
	legacyFlag, askFlag := uuid.New(), uuid.New()
	orgs := map[string]uuid.UUID{"legacy": orgLegacy, "dup": orgDup, "patch": orgPatch, "old": orgOld}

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
VALUES ($1, $2, $2, 'team', 'stripe', true, now(), now())`, id, "canon-"+slug)
			}
			exec(`INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, 'canon-super@example.com', true, true, true, 0, now(), now())`, superID)
			exec(`DELETE FROM feature_flags WHERE key IN ('agent_context_runtime', 'ask_dev')`)
			exec(`INSERT INTO feature_flags (id, key, name, description, category, min_tier, is_enabled, is_beta, is_deprecated, created_at, updated_at)
VALUES ($1, 'agent_context_runtime', 'Legacy', NULL, 'integrations', 'team', true, false, true, now(), now())`, legacyFlag)
			exec(`INSERT INTO feature_flags (id, key, name, description, category, min_tier, is_enabled, is_beta, is_deprecated, created_at, updated_at)
VALUES ($1, 'ask_dev', 'Ask Dev', NULL, 'integrations', 'team', true, false, false, now(), now())`, askFlag)
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, uuid.New(), orgDup, askFlag)
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, oldLegacyRow, orgOld, legacyFlag)
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, uuid.New(), orgOld, askFlag)
			return map[string]map[string]any{
				"super": {"user_id": superID.String(), "email": "canon-super@example.com", "is_superuser": true},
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

	t.Run("legacy flag id stores the ask_dev flag", func(t *testing.T) {
		resp := create(orgLegacy, legacyFlag)
		if resp.status != http.StatusCreated {
			t.Fatalf("status=%d body=%s", resp.status, resp.body)
		}
		got := decodeObject(t, resp)
		if got["feature_key"] != "ask_dev" || got["feature_id"] != askFlag.String() {
			t.Fatalf("body=%s, want feature_key ask_dev and the ask_dev flag id", resp.body)
		}
		if keys := storedKeys(orgLegacy); len(keys) != 1 || keys[0] != "ask_dev" {
			t.Fatalf("stored keys=%v, want [ask_dev]", keys)
		}
	})

	t.Run("ask_dev flag id stays ask_dev", func(t *testing.T) {
		resp := create(orgPatch, askFlag)
		if resp.status != http.StatusCreated {
			t.Fatalf("status=%d body=%s", resp.status, resp.body)
		}
		got := decodeObject(t, resp)
		id, _ := got["id"].(string)
		patch := doJSONRequest(t, base, http.MethodPatch, path(orgPatch)+"/"+id, `{"is_enabled": false}`, auth)
		if patch.status != http.StatusOK {
			t.Fatalf("PATCH status=%d body=%s", patch.status, patch.body)
		}
		if keys := storedKeys(orgPatch); len(keys) != 1 || keys[0] != "ask_dev" {
			t.Fatalf("stored keys=%v, want [ask_dev]", keys)
		}
	})

	t.Run("legacy flag id with an ask_dev override is a conflict", func(t *testing.T) {
		resp := create(orgDup, legacyFlag)
		if resp.status != http.StatusConflict {
			t.Fatalf("status=%d body=%s, want 409", resp.status, resp.body)
		}
		if keys := storedKeys(orgDup); len(keys) != 1 || keys[0] != "ask_dev" {
			t.Fatalf("stored keys=%v, want [ask_dev]", keys)
		}
	})

	t.Run("patch and delete of a pre-0171 legacy row touch only that row", func(t *testing.T) {
		type row struct {
			id      uuid.UUID
			key     string
			enabled bool
		}
		read := func() []row {
			t.Helper()
			got, err := pool.Query(ctx, `SELECT o.id, f.key, o.is_enabled FROM org_feature_overrides o JOIN feature_flags f ON f.id = o.feature_id WHERE o.org_id = $1 ORDER BY f.key`, orgOld)
			if err != nil {
				t.Fatalf("read rows: %v", err)
			}
			defer got.Close()
			var out []row
			for got.Next() {
				var r row
				if err := got.Scan(&r.id, &r.key, &r.enabled); err != nil {
					t.Fatalf("scan: %v", err)
				}
				out = append(out, r)
			}
			return out
		}
		resp := doJSONRequest(t, base, http.MethodPatch, path(orgOld)+"/"+oldLegacyRow.String(), `{"is_enabled": false}`, auth)
		if resp.status != http.StatusOK {
			t.Fatalf("PATCH status=%d body=%s", resp.status, resp.body)
		}
		if got := decodeObject(t, resp); got["feature_key"] != "agent_context_runtime" || got["feature_id"] != legacyFlag.String() {
			t.Fatalf("PATCH body=%s, want the row's own legacy key", resp.body)
		}
		stored := read()
		if len(stored) != 2 || stored[1].key != "ask_dev" || !stored[1].enabled || stored[0].id != oldLegacyRow || stored[0].key != "agent_context_runtime" || stored[0].enabled {
			t.Fatalf("rows after PATCH=%v, want the legacy row disabled and the ask_dev row unchanged", stored)
		}
		askRow := stored[1]
		resp = doJSONRequest(t, base, http.MethodDelete, path(orgOld)+"/"+oldLegacyRow.String(), "", auth)
		if resp.status != http.StatusNoContent || resp.body != "" {
			t.Fatalf("DELETE status=%d body=%q, want 204 with an empty body", resp.status, resp.body)
		}
		if after := read(); len(after) != 1 || after[0] != askRow {
			t.Fatalf("rows after DELETE=%v, want only %v", after, askRow)
		}
	})

	// Last: it removes the ask_dev flag the cells above use.
	t.Run("legacy flag id with no ask_dev flag is 404", func(t *testing.T) {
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
VALUES ($1, 'canon-noflag', 'canon-noflag', 'team', 'stripe', true, now(), now())`, []any{org}},
			{`DELETE FROM org_feature_overrides WHERE feature_id = $1`, []any{askFlag}},
			{`DELETE FROM feature_flags WHERE id = $1`, []any{askFlag}},
		} {
			if _, err := admin.Exec(ctx, step.sql, step.args...); err != nil {
				t.Fatalf("seed: %v\n%s", err, step.sql)
			}
		}
		resp := create(org, legacyFlag)
		if got := decodeObject(t, resp); resp.status != http.StatusNotFound || len(got) != 1 || got["detail"] != "Feature flag not found" {
			t.Fatalf("status=%d body=%s, want 404 {\"detail\":\"Feature flag not found\"}", resp.status, resp.body)
		}
		if keys := storedKeys(org); len(keys) != 0 {
			t.Fatalf("stored keys=%v, want none", keys)
		}
	})

	venueoracle.WriteGoOnlyProof(t, "CHAOS-14861 admin feature-override create stores the canonical ask_dev flag for the retired agent_context_runtime flag")
}
