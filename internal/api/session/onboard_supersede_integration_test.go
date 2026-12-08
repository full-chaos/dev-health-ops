//go:build integration

package session_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/authmail"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/edtokens"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/sessionscenario"
)

// caller is an active verified local user with no membership and a routed
// access token whose sid is sid.
type caller struct {
	id    uuid.UUID
	email string
	token string
	sid   uuid.UUID
}

func newCaller(t *testing.T, ctx context.Context, st stack) caller {
	t.Helper()
	id := uuid.New()
	email := "supersede-" + id.String()[:8] + "@example.com"
	if _, err := st.pool.Exec(ctx, `INSERT INTO users (id, email, username, full_name, password_hash, auth_provider, is_active, is_verified,
		is_superuser, token_version, created_at, updated_at) VALUES ($1, $2, NULL, 'Supersede', NULL, 'local', true, true, false, 0, now(), now())`,
		id, email); err != nil {
		t.Fatalf("seed caller: %v", err)
	}
	sid := uuid.New()
	return caller{id: id, email: email, token: st.access.MustMint(t, edtokens.Claims{UserID: id, SessionID: &sid}), sid: sid}
}

// siteBody is the request body of a site for c; it seeds what the site needs.
type siteBody func(t *testing.T, ctx context.Context, st stack, c caller) string

// supersedeSite is one go-api path that ends in the membership token issue.
type supersedeSite struct {
	name, path string
	body       siteBody
}

func setRefusal(route *switchIssueRoute, reason string) {
	route.mu.Lock()
	route.refuse = reason
	route.mu.Unlock()
}

// supersedeSites runs each site three times, each with a fresh caller: the
// issue request names the caller's own session as predecessor_session_id; an
// issue refused because that session ended first (401 session_revoked) answers
// 401; any other refusal keeps the 503 of an unavailable auth-service.
func supersedeSites(t *testing.T, ctx context.Context, st stack, route *switchIssueRoute, sites []supersedeSite) {
	t.Helper()
	for _, site := range sites {
		c := newCaller(t, ctx, st)
		status, body := changeRequest(t, ctx, st, http.MethodPost, site.path, c.token, site.body(t, ctx, st, c))
		if status != http.StatusOK {
			t.Fatalf("%s: %d %s", site.name, status, body)
		}
		if got := route.last(t)["predecessor_session_id"]; got != c.sid.String() {
			t.Errorf("%s: predecessor_session_id %v, want the caller's session %s", site.name, got, c.sid)
		}

		setRefusal(route, "session_revoked")
		c = newCaller(t, ctx, st)
		status, body = changeRequest(t, ctx, st, http.MethodPost, site.path, c.token, site.body(t, ctx, st, c))
		if status != http.StatusUnauthorized || !strings.Contains(body, "Invalid or expired token") {
			t.Errorf("%s: issue refused because the caller's session ended first: %d %s, want 401", site.name, status, body)
		}

		setRefusal(route, "invalid_credentials")
		c = newCaller(t, ctx, st)
		status, body = changeRequest(t, ctx, st, http.MethodPost, site.path, c.token, site.body(t, ctx, st, c))
		if status != http.StatusServiceUnavailable {
			t.Errorf("%s: issue refused for another reason: %d %s, want 503", site.name, status, body)
		}
		setRefusal(route, "")
	}
}

func inviteToken(t *testing.T, ctx context.Context, st stack, c caller) string {
	return `{"token": "` + pendingInviteFor(t, ctx, st, ownedOrgD, c.email) + `"}`
}

func inviteCode(t *testing.T, ctx context.Context, st stack, c caller) string {
	return `{"action": "join_org", "invite_code": "` + pendingInviteFor(t, ctx, st, ownedOrgD, c.email) + `"}`
}

func createOrg(*testing.T, context.Context, stack, caller) string {
	return `{"action": "create_org", "org_name": "Supersede Onboarding Org"}`
}

func authAccept(*testing.T, context.Context, stack, caller) string { return `{"token": "a.b"}` }

func authJoin(*testing.T, context.Context, stack, caller) string {
	return `{"action": "join_org", "invite_code": "a.b"}`
}

// With auth-service owning sessions, onboarding and an invite accept
// supersede the caller's own session, as switch-org does (CHAOS-14887): all
// six paths into the membership token issue, with org provisioning off (go-api
// writes the membership) and on (auth-service writes it).
func TestOnboardAndAcceptSupersedeTheCallersSession(t *testing.T) {
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1,::1")
	t.Run("local", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		route := &switchIssueRoute{}
		auth := httptest.NewServer(route)
		defer auth.Close()
		st := startStackWith(t, ctx, issueClient(t, auth.URL), nil)
		supersedeSites(t, ctx, st, route, []supersedeSite{
			{"local accept-invite", "/api/v1/auth/accept-invite", inviteToken},
			{"local onboard join_org", "/api/v1/auth/onboard", inviteCode},
			{"local onboard create_org", "/api/v1/auth/onboard", createOrg},
		})
	})
	t.Run("provisioned", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		route := &switchIssueRoute{}
		auth := httptest.NewServer(route)
		defer auth.Close()
		st := startStackProvisioned(t, ctx, authmail.Config{}, issueClient(t, auth.URL), nil, &acceptRoute{})
		supersedeSites(t, ctx, st, route, []supersedeSite{
			{"provisioned accept-invite", "/api/v1/auth/accept-invite", authAccept},
			{"provisioned onboard join_org", "/api/v1/auth/onboard", authJoin},
			{"provisioned onboard create_org", "/api/v1/auth/onboard", createOrg},
		})
	})
}

// A sign-in starts a session and supersedes none: its issue request carries
// no predecessor_session_id.
func TestSignInsSendNoPredecessor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1,::1")
	route := &switchIssueRoute{}
	auth := httptest.NewServer(route)
	defer auth.Close()
	st := startStackWith(t, ctx, issueClient(t, auth.URL), nil)
	for _, step := range []struct{ name, path, body string }{
		{"login", "/api/v1/auth/login", `{"email": "alice@example.com", "password": "` + sessionscenario.Password + `"}`},
		{"social", "/api/v1/auth/social-login", `{"provider": "github", "provider_access_token": "gh-frank"}`},
	} {
		status, body := changeRequest(t, ctx, st, http.MethodPost, step.path, "", step.body)
		if status != http.StatusOK {
			t.Fatalf("%s: %d %s", step.name, status, body)
		}
		if got, sent := route.last(t)["predecessor_session_id"]; sent {
			t.Fatalf("%s: the sign-in sent predecessor_session_id %v, want none", step.name, got)
		}
	}
}

// A delegated session's bearer never reaches the session issue on these
// routes: the Guard refuses it first (their endpoint-profile rows deny it; the
// rows are pinned by apiservice's delegated rows cells), so no delegated
// session is ever a predecessor here.
func TestDelegatedBearerCannotOnboardOrAcceptInvite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	t.Setenv("TRUSTED_PROXIES", "127.0.0.1,::1")
	route := &switchIssueRoute{}
	auth := httptest.NewServer(route)
	defer auth.Close()
	st := startStackWith(t, ctx, issueClient(t, auth.URL), nil)
	c := newCaller(t, ctx, st)
	actor := uuid.New()
	delegated := st.access.MustMint(t, edtokens.Claims{UserID: c.id, Actor: &actor, SessionID: &c.sid})
	for _, step := range []struct{ name, path, body string }{
		{"onboard create_org", "/api/v1/auth/onboard", createOrg(t, ctx, st, c)},
		{"onboard join_org", "/api/v1/auth/onboard", inviteCode(t, ctx, st, c)},
		{"accept-invite", "/api/v1/auth/accept-invite", inviteToken(t, ctx, st, c)},
	} {
		status, body := changeRequest(t, ctx, st, http.MethodPost, step.path, delegated, step.body)
		if status != http.StatusForbidden || !strings.Contains(body, "Not allowed in an impersonation session") {
			t.Fatalf("%s: delegated bearer: %d %s, want 403 Not allowed in an impersonation session", step.name, status, body)
		}
	}
	if calls := route.calls(); calls != 0 {
		t.Fatalf("a delegated bearer reached the issue route %d times", calls)
	}
}
