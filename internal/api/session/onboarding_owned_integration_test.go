//go:build integration

package session

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/platformroleseam"
)

// countingOrgWriter records the onboarding skips go-api sends and answers err; it writes nothing.
type countingOrgWriter struct {
	err        error
	skips      int
	org, actor uuid.UUID
}

func (w *countingOrgWriter) Profile(context.Context, uuid.UUID, uuid.UUID, *string, *string) error {
	return w.err
}

func (w *countingOrgWriter) OnboardingSkip(_ context.Context, org, actor uuid.UUID) error {
	w.skips++
	w.org, w.actor = org, actor
	return w.err
}

func (w *countingOrgWriter) AdminUpdate(context.Context, uuid.UUID, uuid.UUID, *string, *string, json.RawMessage) error {
	return w.err
}

func skipAs(h handlers, user, org uuid.UUID) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/onboarding/skip-integration", nil)
	req = req.WithContext(policy.WithUser(req.Context(), &policy.User{UserID: user.String(), ID: user, OrgID: org.String()}))
	w := httptest.NewRecorder()
	h.skipIntegration(w, req)
	return w
}

// With the switch on (a writer), the onboarding skip is stamped by auth-service, as the caller: go-api writes no column
// of the row. go-api's membership rule still runs first, and a non-member makes no call. An auth refusal of the actor
// is go-api's 403, an unknown organization 404, any other answer 503; none of them stamps the row.
func TestOnboardingSkipWithTheSwitchOnWritesNothingInGoAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := platformroleseam.Start(ctx, t, true)
	org := uuid.New()
	pgseed.Org(ctx, t, env.Admin, org.String(), "free")
	member, outsider := env.User(ctx, t, false, false), env.User(ctx, t, false, false)
	for _, user := range []uuid.UUID{member, outsider} {
		if _, err := env.Admin.Exec(ctx, `UPDATE users SET is_verified = true WHERE id = $1`, user); err != nil {
			t.Fatal(err)
		}
	}
	pgseed.Membership(ctx, t, env.Admin, uuid.NewString(), member.String(), org.String(), "viewer")
	stamp := func() *time.Time {
		var at *time.Time
		if err := env.Admin.QueryRow(ctx, `SELECT onboarding_integration_skipped_at FROM organizations WHERE id = $1`, org).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}

	writer := &countingOrgWriter{}
	h := handlers{Deps: Deps{Pool: env.Admin, Now: time.Now, Logger: slog.New(slog.DiscardHandler), OrgWriter: writer,
		PlatformRoles: policy.PlatformRoleRead{Owned: true, AuthSchema: "auth"}}}
	if w := skipAs(h, member, org); w.Code != http.StatusOK {
		t.Fatalf("member: %d %s", w.Code, w.Body)
	}
	if writer.skips != 1 || writer.org != org || writer.actor != member {
		t.Fatalf("skip calls %d: org %v actor %v", writer.skips, writer.org, writer.actor)
	}
	if at := stamp(); at != nil {
		t.Fatalf("go-api stamped the row with the switch on: %v", at)
	}
	if w := skipAs(h, outsider, org); w.Code != http.StatusForbidden || writer.skips != 1 {
		t.Fatalf("non-member: %d %s, %d calls; want go-api's 403 and no call", w.Code, w.Body, writer.skips)
	}
	for name, c := range map[string]struct {
		err    error
		status int
	}{
		"actor refused": {orgreactivate.ErrForbidden, http.StatusForbidden},
		"not found":     {orgreactivate.ErrNotFound, http.StatusNotFound},
		"down":          {orgreactivate.ErrUnavailable, http.StatusServiceUnavailable},
	} {
		writer.err = c.err
		if w := skipAs(h, member, org); w.Code != c.status {
			t.Errorf("%s: %d %s, want %d", name, w.Code, w.Body, c.status)
		}
	}
	if at := stamp(); at != nil {
		t.Fatalf("a refused skip stamped the row: %v", at)
	}

	// Switch off (no writer): go-api stamps the row itself, as today.
	off := handlers{Deps: Deps{Pool: env.Admin, Now: time.Now, Logger: slog.New(slog.DiscardHandler),
		PlatformRoles: policy.PlatformRoleRead{Owned: true, AuthSchema: "auth"}}}
	if w := skipAs(off, member, org); w.Code != http.StatusOK {
		t.Fatalf("switch off: %d %s", w.Code, w.Body)
	}
	if at := stamp(); at == nil {
		t.Fatal("switch off: go-api did not stamp the row")
	}
}
