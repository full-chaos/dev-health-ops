//go:build integration

package orgs

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pybody"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/platformroleseam"
)

// recordingOrgWriter is auth-service's organization write client as go-api sees it: it records each call and answers
// err. It writes nothing, so a changed row after a call is go-api's own write.
type recordingOrgWriter struct {
	err               error
	profiles          int
	org, actor        uuid.UUID
	name, description *string
}

func (w *recordingOrgWriter) Profile(_ context.Context, org, actor uuid.UUID, name, description *string) error {
	w.profiles++
	w.org, w.actor, w.name, w.description = org, actor, name, description
	return w.err
}

func (w *recordingOrgWriter) OnboardingSkip(context.Context, uuid.UUID, uuid.UUID) error {
	return w.err
}

func (w *recordingOrgWriter) AdminUpdate(context.Context, uuid.UUID, uuid.UUID, *string, *string, json.RawMessage) error {
	return w.err
}

type orgRowState struct {
	name        string
	description *string
	updated     time.Time
}

func readOrgRow(ctx context.Context, t *testing.T, env *platformroleseam.Env, org uuid.UUID) orgRowState {
	t.Helper()
	var r orgRowState
	if err := env.Admin.QueryRow(ctx, `SELECT name, description, updated_at FROM organizations WHERE id = $1`, org).
		Scan(&r.name, &r.description, &r.updated); err != nil {
		t.Fatal(err)
	}
	return r
}

func patchOwnOrg(t *testing.T, h http.Handler, user uuid.UUID, org uuid.UUID, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPatch, "/api/v1/orgs/me", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	decoded, outcome, _, err := pybody.Read(req)
	if err != nil || outcome != pybody.Ready {
		t.Fatalf("read the body: %v %v", outcome, err)
	}
	ctx := policy.WithUser(policy.WithBody(req.Context(), decoded), &policy.User{UserID: user.String(), ID: user, OrgID: org.String()})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req.WithContext(ctx))
	return w
}

// With the switch on (a writer), PATCH /api/v1/orgs/me sends the name and the description to auth-service, as the
// caller, and go-api writes no column of the row; go-api's own rule (an owner or admin) still runs first, and a refused
// caller makes no call. An auth refusal of the actor is go-api's 403, an unknown organization 404, any other answer 503;
// none of them changes the row.
func TestOwnOrgPatchWithTheSwitchOnWritesNothingInGoAPI(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := platformroleseam.Start(ctx, t, true)
	org := uuid.New()
	pgseed.Org(ctx, t, env.Admin, org.String(), "free")
	owner, viewer := env.User(ctx, t, false, false), env.User(ctx, t, false, false)
	for user, role := range map[uuid.UUID]string{owner: "owner", viewer: "viewer"} {
		pgseed.Membership(ctx, t, env.Admin, uuid.NewString(), user.String(), org.String(), role)
	}
	before := readOrgRow(ctx, t, env, org)

	writer := &recordingOrgWriter{}
	h := handlers{pool: env.Admin, logger: slog.New(slog.DiscardHandler), now: time.Now}.updateOwnOrgWith(writer)
	if w := patchOwnOrg(t, h, owner, org, `{"name": "Renamed", "description": "About"}`); w.Code != http.StatusOK {
		t.Fatalf("owner: %d %s", w.Code, w.Body)
	}
	if writer.profiles != 1 || writer.org != org || writer.actor != owner || writer.name == nil || *writer.name != "Renamed" ||
		writer.description == nil || *writer.description != "About" {
		t.Fatalf("profile calls %d: org %v actor %v name %v description %v", writer.profiles, writer.org, writer.actor, writer.name, writer.description)
	}
	if got := readOrgRow(ctx, t, env, org); got.name != before.name || !got.updated.Equal(before.updated) {
		t.Fatalf("go-api wrote the row with the switch on: %+v -> %+v", before, got)
	}

	if w := patchOwnOrg(t, h, viewer, org, `{"name": "X"}`); w.Code != http.StatusForbidden ||
		!strings.Contains(w.Body.String(), updateOwnOrgDenied) {
		t.Fatalf("viewer: %d %s, want go-api's 403", w.Code, w.Body)
	}
	if w := patchOwnOrg(t, h, owner, org, `{}`); w.Code != http.StatusOK {
		t.Fatalf("empty body: %d %s", w.Code, w.Body)
	}
	if writer.profiles != 1 {
		t.Fatalf("a refused caller or an empty body made an auth call: %d calls", writer.profiles)
	}

	for name, c := range map[string]struct {
		err    error
		status int
	}{
		"actor refused": {orgreactivate.ErrForbidden, http.StatusForbidden},
		"not found":     {orgreactivate.ErrNotFound, http.StatusNotFound},
		"refused":       {orgreactivate.ErrRefused, http.StatusServiceUnavailable},
		"down":          {orgreactivate.ErrUnavailable, http.StatusServiceUnavailable},
	} {
		writer.err = c.err
		if w := patchOwnOrg(t, h, owner, org, `{"name": "Y"}`); w.Code != c.status {
			t.Errorf("%s: %d %s, want %d", name, w.Code, w.Body, c.status)
		}
	}
	if got := readOrgRow(ctx, t, env, org); got.name != before.name || !got.updated.Equal(before.updated) {
		t.Fatalf("a refused write changed the row: %+v -> %+v", before, got)
	}

	// Switch off (no writer): go-api writes the row itself, as today.
	off := handlers{pool: env.Admin, logger: slog.New(slog.DiscardHandler), now: time.Now}.updateOwnOrgWith(nil)
	if w := patchOwnOrg(t, off, owner, org, `{"name": "Legacy"}`); w.Code != http.StatusOK {
		t.Fatalf("switch off: %d %s", w.Code, w.Body)
	}
	if got := readOrgRow(ctx, t, env, org); got.name != "Legacy" {
		t.Fatalf("switch off: name %q, want go-api's write", got.name)
	}
}
