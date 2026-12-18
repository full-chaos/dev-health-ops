package billing

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
)

func TestPublicDefaultsWithoutStoredLimits(t *testing.T) {
	h := newHandlers(Deps{})
	for tier, want := range map[string]string{
		"community":    `{"max_repos":3,"max_users":5,"max_work_items":1000,"backfill_days":30,"trial_days":null,"priority_support":false}`,
		"team":         `{"max_repos":10,"max_users":20,"max_work_items":10000,"backfill_days":90,"trial_days":14,"priority_support":false}`,
		"enterprise":   `{"max_repos":null,"max_users":null,"max_work_items":null,"backfill_days":null,"trial_days":null,"priority_support":true}`,
		"unrecognized": "null",
	} {
		got, err := json.Marshal(h.planDefaults(t.Context(), tier, nil))
		if err != nil || string(got) != want {
			t.Errorf("%s: got %s (%v), want %s", tier, got, err, want)
		}
	}
}

func TestPublicDefaultsSkipMalformedCounts(t *testing.T) {
	h := newHandlers(Deps{})
	for _, v := range []string{"bad", "NaN", "Inf", "-1", "2.5"} {
		rows := []licensing.TierLimitRow{{Key: "max_repos", Value: &v}}
		if d := h.planDefaults(t.Context(), "team", rows); d != nil {
			t.Errorf("published %q as %+v", v, d)
		}
	}
}

func TestPublicDefaultsRejectInvalidOptIn(t *testing.T) {
	h := newHandlers(Deps{})
	res := httptest.NewRecorder()
	h.listPlans(res, httptest.NewRequest(http.MethodGet, prefix+"/plans?include_defaults=invalid", nil))
	if res.Code != http.StatusUnprocessableEntity || !strings.Contains(res.Body.String(), "include_defaults") {
		t.Fatalf("invalid opt-in: %d %s", res.Code, res.Body)
	}
}
