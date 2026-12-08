package orgreactivate

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/google/uuid"
)

// The tier route gets the intent and no actor: the organization, the tier, the source, the sequence, and managed_by only
// when an admin intent sets it; the answer's applied and changed come back. A 403 is ErrForbidden, a 404 with no
// organization_not_found reason (the route is not mounted) a plain refusal, a 5xx unavailable; 400, 403 and 404 are
// permanent, 409 and 429 are not.
func TestTierApplySendsTheIntentAndNoActor(t *testing.T) {
	if TierApplyPath != "/internal/v1/organizations/tier-apply" {
		t.Fatalf("TierApplyPath = %q", TierApplyPath)
	}
	org := uuid.New()
	manual := "manual"
	for _, c := range []struct {
		in   TierIntent
		want map[string]any
	}{
		{TierIntent{Tier: "team", Source: "stripe", IntentSeq: 3},
			map[string]any{"organization_id": org.String(), "tier": "team", "source": "stripe", "intent_seq": float64(3)}},
		{TierIntent{Tier: "enterprise", ManagedBy: &manual, Source: "admin", IntentSeq: 4},
			map[string]any{"organization_id": org.String(), "tier": "enterprise", "managed_by": "manual", "source": "admin", "intent_seq": float64(4)}},
	} {
		var gotPath, gotAuth string
		var body map[string]any
		client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &body)
			_, _ = w.Write([]byte(`{"organization_id":"` + org.String() + `","tier":"x","managed_by":"stripe","intent_seq":9,"applied":true,"changed":true}`))
		})
		got, err := client.TierApply(context.Background(), org, c.in)
		if err != nil || !got.Applied || !got.Changed {
			t.Fatalf("%+v: answer %+v, %v", c.in, got, err)
		}
		if _, has := body["actor_principal_id"]; has {
			t.Fatalf("the tier intent sent an actor: %v", body)
		}
		wantRaw, _ := json.Marshal(c.want)
		gotRaw, _ := json.Marshal(body)
		if gotPath != TierApplyPath || gotAuth != "Bearer "+testToken || string(gotRaw) != string(wantRaw) {
			t.Fatalf("request %s auth=%v body %s, want body %s", gotPath, gotAuth == "Bearer "+testToken, gotRaw, wantRaw)
		}
	}
	stale, _ := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"organization_id":"` + org.String() + `","applied":false,"changed":false}`))
	})
	if got, err := stale.TierApply(context.Background(), org, TierIntent{Tier: "team", Source: "stripe", IntentSeq: 1}); err != nil || got.Applied || got.Changed {
		t.Fatalf("stale answer: %+v, %v", got, err)
	}

	for name, tc := range map[string]struct {
		status    int
		body      string
		want      error
		permanent bool
	}{
		"400":                        {http.StatusBadRequest, `{"reason_code":"malformed"}`, ErrRefused, true},
		"403":                        {http.StatusForbidden, `{"reason_code":"forbidden"}`, ErrForbidden, true},
		"404 organization_not_found": {http.StatusNotFound, `{"reason_code":"organization_not_found"}`, ErrNotFound, true},
		"404, route not mounted":     {http.StatusNotFound, `404 page not found`, ErrRefused, true},
		"409 state_changed":          {http.StatusConflict, `{"reason_code":"state_changed"}`, ErrRefused, false},
		"429":                        {http.StatusTooManyRequests, `{}`, ErrRefused, false},
		"503":                        {http.StatusServiceUnavailable, `{}`, ErrUnavailable, false},
		"200, another org":           {http.StatusOK, `{"organization_id":"` + uuid.NewString() + `","applied":true}`, ErrUnavailable, false},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			got, err := client.TierApply(context.Background(), org, TierIntent{Tier: "team", Source: "stripe", IntentSeq: 1})
			if !errors.Is(err, tc.want) || got.Applied {
				t.Fatalf("err = %v (applied %v), want %v", err, got.Applied, tc.want)
			}
			if tc.want != ErrNotFound && errors.Is(err, ErrNotFound) {
				t.Fatalf("err = %v: classed not found", err)
			}
			var refused *TierRefusedError
			if permanent := errors.As(err, &refused) && refused.Permanent(); permanent != tc.permanent {
				t.Fatalf("err = %v: permanent %v, want %v", err, permanent, tc.permanent)
			}
		})
	}
}
