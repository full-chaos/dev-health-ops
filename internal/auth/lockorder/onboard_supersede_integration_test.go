//go:build integration

package lockorder

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/sessionissue"
	authsession "github.com/full-chaos/dev-health-ops/internal/auth/session"
)

// The cells below hold go-api's onboard and accept-invite to the switch-org
// rule (CHAOS-14887): the new session supersedes the caller's own session, so
// the session the caller signed in with ends with the call. Other sessions of
// the user are not touched.

// supersedeStep is the request of step for user: a fresh organization with an
// owner and a go-api invite for user's email for the join steps.
func (e *env) supersedeStep(t *testing.T, ctx context.Context, step string, user uuid.UUID) (string, map[string]any) {
	t.Helper()
	if step == "onboard create_org" {
		return "/api/v1/auth/onboard", map[string]any{"action": "create_org", "org_name": "Lockorder Onboard"}
	}
	org, owner := e.seedOrg(t, ctx), e.seedUser(t, ctx)
	e.add(t, ctx, org, owner, "owner", nil)
	_, token := e.goInvite(t, ctx, org, owner, email(user))
	if step == "onboard join_org" {
		return "/api/v1/auth/onboard", map[string]any{"action": "join_org", "invite_code": token}
	}
	return "/api/v1/auth/accept-invite", map[string]any{"token": token}
}

// predecessorState is sid as auth-service holds it, as
// revoked:revoked_reason:live sessions of user.
func (e *env) predecessorState(t *testing.T, ctx context.Context, user, sid uuid.UUID) string {
	t.Helper()
	return e.scalar(t, ctx, `SELECT (s.revoked_at IS NOT NULL)::text || ':' || coalesce(s.revoked_reason, '-') || ':' ||
  (SELECT count(*) FROM auth.sessions l WHERE l.principal_id = $1 AND l.revoked_at IS NULL)::text
FROM auth.sessions s WHERE s.id = $2`, user.String(), sid.String())
}

// endedState is how sid ended, as revoked_reason/revoke audit rows/live
// sessions of user. A revoke row counts only when it names sid with
// session_revoked and carries the request id of an auth.session.issued row of
// user (the successor's issue writes both in one transaction).
func (e *env) endedState(t *testing.T, ctx context.Context, user, sid uuid.UUID) string {
	t.Helper()
	return e.scalar(t, ctx, `SELECT coalesce((SELECT s.revoked_reason FROM auth.sessions s WHERE s.id = $2), '-') || '/' ||
  (SELECT count(*) FROM auth.security_audit_events r WHERE r.event_type = 'auth.session.revoked' AND r.subject_principal_id = $1
    AND r.attributes->>'target_id' = $3 AND r.attributes->>'reason_code' = 'session_revoked'
    AND EXISTS (SELECT 1 FROM auth.security_audit_events i WHERE i.event_type = 'auth.session.issued'
      AND i.subject_principal_id = $1 AND i.request_id IS NOT DISTINCT FROM r.request_id))::text || '/' ||
  (SELECT count(*) FROM auth.sessions l WHERE l.principal_id = $4 AND l.revoked_at IS NULL)::text`,
		user.String(), sid.String(), sid.String(), user.String())
}

// A user signed in with a session onboards (create_org, join_org) or accepts an
// invite with that session's bearer. Afterwards that session is revoked
// (session_revoked), the user has one live session (the new one), and its
// refresh credential no longer refreshes.
func TestOnboardEndsTheCallersSession(t *testing.T) {
	e, ctx := getEnv(t), cellContext(t)
	e.cleanup(t)
	for _, step := range []string{"onboard create_org", "onboard join_org", "accept-invite"} {
		t.Run(step, func(t *testing.T) {
			cell := "onboard-ends-the-callers-session/" + step
			user := e.seedUser(t, ctx)
			path, body := e.supersedeStep(t, ctx, step, user)
			bearer, signed := e.signedIn(t, ctx, user)
			if got := e.call(ctx, bearer, http.MethodPost, path, body); got.status != http.StatusOK {
				t.Fatalf("%s: answer %s, want 200", cell, shape(got))
			}
			if state := e.predecessorState(t, ctx, user, signed.Session.ID); state != "true:session_revoked:1" {
				t.Errorf("%s: the session the caller signed in with is %q (revoked:reason:live sessions), want true:session_revoked:1", cell, state)
			}
			result, err := e.sessions.Exchange(ctx, signed.Credential)
			if err != nil {
				t.Fatalf("%s: refresh of the signed-in session: %v", cell, err)
			}
			if result.Reason != authsession.ReasonSessionRevoked {
				t.Errorf("%s: the signed-in session's refresh answered %q, want %q: it still refreshes", cell, result.Reason, authsession.ReasonSessionRevoked)
			}
		})
	}
}

// The session an onboard join supersedes ends as the one a switch-org
// supersedes (go-api's issue request with predecessor_session_id): the same
// revoked_reason, one revoke audit row tied to the successor's issue, and one
// live session left.
func TestOnboardAndSwitchEndThePredecessorAlike(t *testing.T) {
	const cell = "onboard-and-switch-end-the-predecessor-alike"
	e, ctx := getEnv(t), cellContext(t)
	e.cleanup(t)

	switcher, org := e.seedUser(t, ctx), e.seedOrg(t, ctx)
	e.add(t, ctx, org, switcher, "member", nil)
	_, switched := e.signedIn(t, ctx, switcher)
	predecessor := switched.Session.ID
	if _, err := e.issueOne.Issue(ctx, httptest.NewRequest(http.MethodPost, "/api/v1/auth/switch-org", nil),
		sessionissue.Request{PrincipalID: switcher, OrganizationID: &org, AMR: []string{"pwd"}, PredecessorSessionID: &predecessor}); err != nil {
		t.Fatalf("%s: switch issue: %v", cell, err)
	}
	want := e.endedState(t, ctx, switcher, predecessor)
	if want != "session_revoked/1/1" {
		t.Fatalf("%s: the switch ended its predecessor as %q (revoked_reason/revoke audit rows/live sessions), want session_revoked/1/1", cell, want)
	}

	onboarder := e.seedUser(t, ctx)
	path, body := e.supersedeStep(t, ctx, "onboard join_org", onboarder)
	bearer, onboarded := e.signedIn(t, ctx, onboarder)
	if got := e.call(ctx, bearer, http.MethodPost, path, body); got.status != http.StatusOK {
		t.Fatalf("%s: onboard answer %s, want 200", cell, shape(got))
	}
	if got := e.endedState(t, ctx, onboarder, onboarded.Session.ID); got != want {
		t.Errorf("%s: the onboard ended the caller's session as %q, the switch as %q (revoked_reason/revoke audit rows/live sessions)", cell, got, want)
	}
}

// Two accepts with one signed-in bearer, to two organizations, at once. The
// first is held at its new session's insert; the second waits on a lock the
// first holds (the caller's session row, which the first supersedes), then
// finds that session ended. One accept answers 200, the other 401, and the
// user has one live session.
func TestTwoJoinsFromOneSessionLeaveOneLiveSession(t *testing.T) {
	const cell = "two-joins-from-one-session"
	e, ctx := getEnv(t), cellContext(t)
	e.cleanup(t)
	t.Cleanup(e.authBarrier.Release)
	user := e.seedUser(t, ctx)
	path, first := e.supersedeStep(t, ctx, "accept-invite", user)
	_, second := e.supersedeStep(t, ctx, "accept-invite", user)
	bearer, signed := e.signedIn(t, ctx, user)

	reached := e.authBarrier.Arm(`INSERT INTO "auth".sessions`)
	g1 := goAPI("go-api accept-invite (first)", func() response { return e.call(ctx, bearer, http.MethodPost, path, first) })
	awaitReached(t, cell, "the first issue's session insert", reached, g1)
	g2 := goAPI("go-api accept-invite (second)", func() response { return e.call(ctx, bearer, http.MethodPost, path, second) })
	e.awaitWaiters(t, ctx, cell, 1, g1, g2)
	e.authBarrier.Release()
	e.finish(t, cell, g1, g2)

	wantStatus(t, cell, g1, http.StatusOK)
	if g2.resp.status != http.StatusUnauthorized || !strings.Contains(g2.resp.raw, "Invalid or expired token") {
		t.Fatalf("%s: race answer: %s, want 401 Invalid or expired token", cell, g2)
	}
	if state := e.predecessorState(t, ctx, user, signed.Session.ID); state != "true:session_revoked:1" {
		t.Fatalf("%s: the shared session is %q (revoked:reason:live sessions), want true:session_revoked:1", cell, state)
	}
}
