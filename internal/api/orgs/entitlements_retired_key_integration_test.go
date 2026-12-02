//go:build integration

package orgs

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/platformroleseam"
)

// CHAOS-14806: the licensing features map serves no agent_context_runtime key,
// though its feature_flags row, an org override on it and a license JSON key
// for it are still stored (the delete migration comes later); ask_dev is
// served as decided.
func TestEntitlementsServeNoRetiredAgentContextRuntimeKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := platformroleseam.Start(ctx, t, true)
	var legacyID string
	if err := env.Admin.QueryRow(ctx, `SELECT id::text FROM feature_flags WHERE key = 'agent_context_runtime'`).Scan(&legacyID); err != nil {
		t.Fatalf("the migrations register agent_context_runtime: %v", err)
	}
	for _, c := range []struct {
		name     string
		override bool
		license  string
		deleted  bool
	}{
		{"no grant", false, "", false},
		{"legacy override row", true, "", false},
		{"legacy license JSON key", false, `{"agent_context_runtime": true}`, false},
		// P3b safety: the delete migration removes the retired override rows and the feature_flags row; the license
		// JSON key stays (Q4). The billing entitlements read decides the key through orgs.LoadRows + Decisions
		// (EntitlementDecisionKeys still names it): closed, no error.
		{"after the delete, legacy license JSON key", true, `{"agent_context_runtime": true}`, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			org := uuid.New()
			pgseed.Org(ctx, t, env.Admin, org.String(), "team")
			if c.override {
				pgseed.OrgOverride(ctx, t, env.Admin, org.String(), legacyID, true)
			}
			if c.license != "" {
				pgseed.OrgLicense(ctx, t, env.Admin, org.String(), "team", c.license)
			}
			if c.deleted {
				for _, statement := range []string{`DELETE FROM org_feature_overrides WHERE feature_id = $1::uuid`, `DELETE FROM feature_flags WHERE id = $1::uuid`} {
					if _, err := env.Admin.Exec(ctx, statement, legacyID); err != nil {
						t.Fatal(err)
					}
				}
				keys := licensing.EntitlementDecisionKeys()
				rows, err := LoadRows(ctx, env.Admin, org, keys)
				if err != nil {
					t.Fatalf("LoadRows after the delete: %v", err)
				}
				if allowed, present := Decisions(keys, rows, time.Now().UTC())["agent_context_runtime"]; !present || allowed {
					t.Fatalf("billing decision for the retired key after the delete = %v (present %v), want false", allowed, present)
				}
			}
			r := httptest.NewRequest(http.MethodGet, "/api/v1/licensing/entitlements/"+org.String(), nil)
			r.SetPathValue("org_id", org.String())
			r = r.WithContext(policy.WithUser(r.Context(), &policy.User{OrgID: org.String()}))
			w := httptest.NewRecorder()

			handlers{pool: env.Admin, logger: slog.New(slog.DiscardHandler), now: time.Now}.entitlements(w, r)

			if w.Code != http.StatusOK {
				t.Fatalf("status %d body %s; want 200", w.Code, w.Body)
			}
			var body struct {
				Features map[string]bool `json:"features"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if _, present := body.Features["agent_context_runtime"]; present {
				t.Fatalf("features serve the retired agent_context_runtime key: %s", w.Body)
			}
			if allowed, present := body.Features["ask_dev"]; !present || allowed {
				t.Fatalf("features ask_dev = %v (present %v), want false: %s", allowed, present, w.Body)
			}
		})
	}
}
