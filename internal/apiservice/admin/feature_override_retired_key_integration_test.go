//go:build integration

package admin_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// TestAdminOverrideRetiredKey is CHAOS-14861: the admin override create route stores a grant of the retired
// agent_context_runtime flag under ask_dev, as every other grant write path does (CHAOS-14804). Update and delete act on
// the one row they name.
func TestAdminOverrideRetiredKey(t *testing.T) {
	ctx := context.Background()
	root := repoRoot(t)

	orgFresh, orgHeld, orgOld := uuid.New(), uuid.New(), uuid.New()
	superID := uuid.New()
	flagIDs := map[string]uuid.UUID{}
	oldLegacyRow := uuid.New()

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
			for slug, org := range map[string]uuid.UUID{"fresh": orgFresh, "held": orgHeld, "old": orgOld} {
				exec(`INSERT INTO organizations (id, slug, name, tier, managed_by, is_active, created_at, updated_at)
VALUES ($1, $2, $2, 'team', 'stripe', true, now(), now())`, org, "retiredkey-"+slug)
			}
			exec(`INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, 'retiredkey-super@example.com', true, true, true, 0, now(), now())`, superID)
			for _, key := range []string{"agent_context_runtime", "ask_dev"} {
				var id uuid.UUID
				err := admin.QueryRow(ctx, `SELECT id FROM feature_flags WHERE key = $1`, key).Scan(&id)
				if errors.Is(err, pgx.ErrNoRows) {
					id = uuid.New()
					exec(`INSERT INTO feature_flags (id, key, name, description, category, min_tier, is_enabled, is_beta, is_deprecated, created_at, updated_at)
VALUES ($1, $2, $2, NULL, 'integrations', 'community', true, false, false, now(), now())`, id, key)
				} else if err != nil {
					t.Fatalf("seed: flag %s: %v", key, err)
				}
				flagIDs[key] = id
			}
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, uuid.New(), orgHeld, flagIDs["ask_dev"])
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, oldLegacyRow, orgOld, flagIDs["agent_context_runtime"])
			exec(`INSERT INTO org_feature_overrides (id, org_id, feature_id, is_enabled, config, created_at, updated_at)
VALUES ($1, $2, $3, true, '{}'::json, now(), now())`, uuid.New(), orgOld, flagIDs["ask_dev"])
			return map[string]map[string]any{
				"super": {"user_id": superID.String(), "email": "retiredkey-super@example.com", "is_superuser": true},
			}
		}),
	})
	base, pool := startGoServer(t, ctx, venue)
	super := map[string]string{"Authorization": "Bearer " + venue.Tokens["super"]}
	overrides := func(org uuid.UUID) string { return "/api/v1/admin/orgs/" + org.String() + "/feature-overrides" }
	type storedRow struct {
		id        uuid.UUID
		key       string
		isEnabled bool
	}
	rows := func(org uuid.UUID) []storedRow {
		t.Helper()
		got, err := pool.Query(ctx, `SELECT o.id, f.key, o.is_enabled FROM org_feature_overrides o
JOIN feature_flags f ON f.id = o.feature_id WHERE o.org_id = $1 ORDER BY f.key`, org)
		if err != nil {
			t.Fatalf("read overrides of %s: %v", org, err)
		}
		defer got.Close()
		var out []storedRow
		for got.Next() {
			var row storedRow
			if err := got.Scan(&row.id, &row.key, &row.isEnabled); err != nil {
				t.Fatalf("scan override: %v", err)
			}
			out = append(out, row)
		}
		if err := got.Err(); err != nil {
			t.Fatalf("read overrides of %s: %v", org, err)
		}
		return out
	}
	keys := func(list []storedRow) []string {
		out := make([]string, 0, len(list))
		for _, row := range list {
			out = append(out, row.key)
		}
		return out
	}
	createLegacy := func(org uuid.UUID) routeResponse {
		return doJSONRequest(t, base, http.MethodPost, overrides(org), fmt.Sprintf(`{"feature_id":%q}`, flagIDs["agent_context_runtime"]), super)
	}

	t.Run("create of the retired key stores ask_dev and answers ask_dev", func(t *testing.T) {
		resp := createLegacy(orgFresh)
		if resp.status != http.StatusCreated {
			t.Fatalf("POST: status=%d body=%s", resp.status, resp.body)
		}
		got := decodeObject(t, resp)
		if got["feature_key"] != "ask_dev" || got["feature_id"] != flagIDs["ask_dev"].String() {
			t.Fatalf("POST body=%s, want feature_key ask_dev and feature_id %s", resp.body, flagIDs["ask_dev"])
		}
		stored := rows(orgFresh)
		if want := []string{"ask_dev"}; !slices.Equal(keys(stored), want) {
			t.Fatalf("stored keys=%v, want %v", keys(stored), want)
		}
		if got["id"] != stored[0].id.String() {
			t.Fatalf("POST id=%v, stored row id=%s", got["id"], stored[0].id)
		}
	})

	t.Run("create of the retired key conflicts with an ask_dev grant", func(t *testing.T) {
		before := rows(orgHeld)
		resp := createLegacy(orgHeld)
		if resp.status != http.StatusConflict || !detailOnly(t, resp, "Feature override already exists") {
			t.Fatalf("POST: status=%d body=%s, want 409 Feature override already exists", resp.status, resp.body)
		}
		if after := rows(orgHeld); !slices.Equal(after, before) {
			t.Fatalf("rows after=%v, before=%v", after, before)
		}
	})

	t.Run("patch and delete of a retired key row touch only that row", func(t *testing.T) {
		resp := doJSONRequest(t, base, http.MethodPatch, overrides(orgOld)+"/"+oldLegacyRow.String(), `{"is_enabled":false}`, super)
		if resp.status != http.StatusOK {
			t.Fatalf("PATCH: status=%d body=%s", resp.status, resp.body)
		}
		if got := decodeObject(t, resp); got["feature_key"] != "agent_context_runtime" || got["feature_id"] != flagIDs["agent_context_runtime"].String() {
			t.Fatalf("PATCH body=%s, want the row's own retired key", resp.body)
		}
		stored := rows(orgOld)
		if len(stored) != 2 {
			t.Fatalf("rows after PATCH=%v, want the retired key row and the ask_dev row", stored)
		}
		want :=[]storedRow{{oldLegacyRow, "agent_context_runtime", false}, {stored[1].id, "ask_dev", true}}
		if !slices.Equal(stored, want) {
			t.Fatalf("rows after PATCH=%v, want %v", stored, want)
		}
		askDevRow := stored[1]
		resp = doJSONRequest(t, base, http.MethodDelete, overrides(orgOld)+"/"+oldLegacyRow.String(), "", super)
		if resp.status != http.StatusNoContent && resp.status != http.StatusOK {
			t.Fatalf("DELETE: status=%d body=%s", resp.status, resp.body)
		}
		if after := rows(orgOld); !slices.Equal(after, []storedRow{askDevRow}) {
			t.Fatalf("rows after DELETE=%v, want only %v", after, askDevRow)
		}
	})

	// Last: it removes the ask_dev flag the cells above use.
	t.Run("create of the retired key with no ask_dev flag is the flag not-found answer", func(t *testing.T) {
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
VALUES ($1, 'retiredkey-noflag', 'retiredkey-noflag', 'team', 'stripe', true, now(), now())`, []any{org}},
			{`DELETE FROM org_feature_overrides WHERE feature_id = $1`, []any{flagIDs["ask_dev"]}},
			{`DELETE FROM feature_flags WHERE id = $1`, []any{flagIDs["ask_dev"]}},
		} {
			if _, err := admin.Exec(ctx, step.sql, step.args...); err != nil {
				t.Fatalf("seed: %v\n%s", err, step.sql)
			}
		}
		resp := createLegacy(org)
		if resp.status != http.StatusNotFound || !detailOnly(t, resp, "Feature flag not found") {
			t.Fatalf("POST: status=%d body=%s, want 404 Feature flag not found", resp.status, resp.body)
		}
		if stored := rows(org); len(stored) != 0 {
			t.Fatalf("rows=%v, want none", stored)
		}
	})
	venueoracle.WriteGoOnlyProof(t, "CHAOS-14861 admin override create of the retired key: stored row, response and not-found answer")
}

// detailOnly reports whether the body is exactly {"detail": want}.
func detailOnly(t *testing.T, resp routeResponse, want string) bool {
	t.Helper()
	got := decodeObject(t, resp)
	return len(got) == 1 && got["detail"] == want
}
