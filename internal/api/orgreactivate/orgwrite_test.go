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

// Each organization write sends exactly its route's members: the organization, the actor and the fields given (a nil
// field is left out), with the workload token.
func TestOrgWritesSendTheirRouteAndOnlyTheFieldsGiven(t *testing.T) {
	if ProfilePath != "/internal/v1/organizations/profile" || OnboardingSkipPath != "/internal/v1/organizations/onboarding/skip-integration" ||
		AdminUpdatePath != "/internal/v1/organizations/admin-update" {
		t.Fatalf("paths = %q %q %q", ProfilePath, OnboardingSkipPath, AdminUpdatePath)
	}
	org, actor := uuid.New(), uuid.New()
	name, description := "Acme", ""
	for _, c := range []struct {
		path string
		call func(*Client) error
		want map[string]any
	}{
		{ProfilePath, func(c *Client) error { return c.Profile(context.Background(), org, actor, &name, nil) },
			map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String(), "name": "Acme"}},
		{ProfilePath, func(c *Client) error { return c.Profile(context.Background(), org, actor, nil, &description) },
			map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String(), "description": ""}},
		{OnboardingSkipPath, func(c *Client) error { return c.OnboardingSkip(context.Background(), org, actor) },
			map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String()}},
		{AdminUpdatePath, func(c *Client) error {
			return c.AdminUpdate(context.Background(), org, actor, nil, nil, json.RawMessage(`{"k":[1,"x"]}`))
		}, map[string]any{"organization_id": org.String(), "actor_principal_id": actor.String(), "settings": map[string]any{"k": []any{float64(1), "x"}}}},
	} {
		var gotPath, gotAuth string
		var body map[string]any
		client, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &body)
			_, _ = w.Write([]byte(`{"organization_id":"` + org.String() + `","changed":true}`))
		})
		if err := c.call(client); err != nil {
			t.Fatalf("%s: %v", c.path, err)
		}
		wantRaw, _ := json.Marshal(c.want)
		gotRaw, _ := json.Marshal(body)
		if gotPath != c.path || gotAuth != "Bearer "+testToken || string(gotRaw) != string(wantRaw) {
			t.Fatalf("%s: request %s auth=%v body %s, want body %s", c.path, gotPath, gotAuth == "Bearer "+testToken, gotRaw, wantRaw)
		}
	}
}

// A refusal is named by its class so go-api answers it as its own legacy refusal; a 404 with no organization_not_found
// reason (the route is not mounted: auth-service's switch is off) is a plain refusal, never "not found"; anything else
// is unavailable.
func TestOrgWritesClassTheirRefusals(t *testing.T) {
	org := uuid.New()
	for name, tc := range map[string]struct {
		status int
		body   string
		want   error
	}{
		"403":                        {http.StatusForbidden, `{"reason_code":"admin_required"}`, ErrForbidden},
		"422 name_invalid":           {http.StatusUnprocessableEntity, `{"reason_code":"name_invalid"}`, ErrNameInvalid},
		"404 organization_not_found": {http.StatusNotFound, `{"reason_code":"organization_not_found"}`, ErrNotFound},
		"404, route not mounted":     {http.StatusNotFound, `404 page not found`, ErrRefused},
		"409 state_changed":          {http.StatusConflict, `{"reason_code":"state_changed"}`, ErrRefused},
		"503":                        {http.StatusServiceUnavailable, `{}`, ErrUnavailable},
		"200, another org":           {http.StatusOK, `{"organization_id":"` + uuid.NewString() + `"}`, ErrUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			for verb, err := range map[string]error{
				"profile":      client.Profile(context.Background(), org, uuid.New(), nil, nil),
				"onboarding":   client.OnboardingSkip(context.Background(), org, uuid.New()),
				"admin update": client.AdminUpdate(context.Background(), org, uuid.New(), nil, nil, nil),
			} {
				if !errors.Is(err, tc.want) {
					t.Errorf("%s = %v, want %v", verb, err, tc.want)
				}
				if tc.want != ErrNotFound && errors.Is(err, ErrNotFound) {
					t.Errorf("%s = %v: classed not found", verb, err)
				}
			}
		})
	}
}
