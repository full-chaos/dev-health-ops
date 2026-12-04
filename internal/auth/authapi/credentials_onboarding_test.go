package authapi

import (
	"net/http"
	"testing"

	"github.com/google/uuid"
)

// CHAOS-13357: go-api forwards change-password to auth-service, so auth-service keeps go-api's onboarding flag (the
// deleted go-api cell internal/api/session/changepassword_integration_test.go TestChangePasswordKeepsOnboardingFlag):
// a user with no membership, who is no superuser, gets needs_onboarding true on the new session's answer.
func TestChangePasswordOfAMemberlessUserKeepsNeedsOnboarding(t *testing.T) {
	c := newCredFixture(t)
	state := c.users.users[c.principal]
	state.IsSuperuser = false
	c.users.users[c.principal] = state
	delete(c.users.roles, [2]uuid.UUID{c.principal, c.org})
	record := c.sessions.records[c.record.ID]
	record.OrganizationID = nil
	c.sessions.records[c.record.ID] = record
	c.fakes.rowNoOrg = true
	grant := Grant{PrincipalID: c.principal, Role: "member", SessionID: c.record.ID, User: state}
	r := c.call(http.MethodPost, PatternChangePassword, changeOrgBody, c.bearer(grant))
	if r.Code != http.StatusOK || c.fakes.pwdSet != 1 {
		t.Fatalf("change = %d, writes %d; %s", r.Code, c.fakes.pwdSet, r.Body)
	}
	if got := jsonBody(t, r)["needs_onboarding"]; got != true {
		t.Fatalf("needs_onboarding = %v, want true for a user with no membership", got)
	}
	// Control: the fixture's member (a membership on the issued row) gets false, so the cell reads the flag's rule.
	member := newCredFixture(t)
	state = member.users.users[member.principal]
	state.IsSuperuser = false
	member.users.users[member.principal] = state
	g := member.grant()
	g.User = state
	m := member.call(http.MethodPost, PatternChangePassword, changeOrgBody, member.bearer(g))
	if m.Code != http.StatusOK {
		t.Fatalf("member change = %d %s", m.Code, m.Body)
	}
	if got := jsonBody(t, m)["needs_onboarding"]; got != false {
		t.Fatalf("member needs_onboarding = %v, want false", got)
	}
}
