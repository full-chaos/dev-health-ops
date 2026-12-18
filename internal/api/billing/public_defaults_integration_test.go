//go:build integration

package billing

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
)

func TestPlanListPublicDefaults(t *testing.T) {
	w := newTierWorld(t)
	h := w.off
	days := "21"
	h.config.TrialDaysRaw = &days
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := w.env.Admin.Exec(w.ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("DELETE FROM public.tier_limits WHERE tier = 'team'")
	exec(`INSERT INTO public.tier_limits (id,tier,limit_key,limit_value) VALUES
       (gen_random_uuid(),'team','max_repos','0'),
       (gen_random_uuid(),'team','max_users',NULL),
       (gen_random_uuid(),'team','max_work_items','4567'),
       (gen_random_uuid(),'team','private_limit','12345')`)
	read := func(user *policy.User, query string) string {
		t.Helper()
		ctx := w.ctx
		if user != nil {
			ctx = policy.WithUser(ctx, user)
		}
		res := httptest.NewRecorder()
		h.listPlans(res, httptest.NewRequestWithContext(ctx, http.MethodGet, prefix+"/plans"+query, nil))
		if res.Code != http.StatusOK {
			t.Fatalf("plan list: %d %s", res.Code, res.Body)
		}
		var legacy []struct {
			Key, Tier       string
			Prices, Bundles []json.RawMessage
		}
		if err := json.Unmarshal(res.Body.Bytes(), &legacy); err != nil {
			t.Fatal(err)
		}
		var plans []struct {
			PublicDefaults json.RawMessage `json:"public_defaults"`
		}
		if err := json.Unmarshal(res.Body.Bytes(), &plans); err != nil {
			t.Fatal(err)
		}
		for i, p := range legacy {
			if p.Key == "tier-intent-team" {
				if p.Tier != "team" || p.Prices == nil || p.Bundles == nil {
					t.Fatalf("legacy plan: %+v", p)
				}
				return string(plans[i].PublicDefaults)
			}
		}
		t.Fatal("missing team plan")
		return ""
	}
	for _, query := range []string{"", "?include_defaults=false", "?include_defaults=true&include_defaults=0"} {
		if got := read(nil, query); got != "" {
			t.Fatalf("legacy query %q received defaults %s", query, got)
		}
	}
	const optIn = "?include_defaults=true"
	const want = `{"max_repos":0,"max_users":null,"max_work_items":4567,"backfill_days":90,"trial_days":21,"priority_support":false}`
	if got := read(nil, optIn); got != want {
		t.Fatalf("anonymous defaults: %q, want %s", got, want)
	}
	managed := "manual"
	id := tierOrg(w.ctx, t, w.env, "enterprise", &managed)
	w.env.License(w.ctx, t, id, "enterprise", "manual")
	exec(`UPDATE org_licenses SET limits_override='{"max_repos":987}' WHERE org_id=$1`, id)
	if got := read(&policy.User{OrgID: id.String()}, optIn); got != want {
		t.Fatalf("tenant defaults: %q, want %s", got, want)
	}
	exec("UPDATE public.tier_limits SET limit_value='invalid' WHERE tier='team' AND limit_key='max_users'")
	if got := read(nil, optIn); got != "" {
		t.Fatalf("malformed limit published as %s", got)
	}
}
