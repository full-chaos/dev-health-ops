package docs_test

import (
	"strings"
	"testing"
)

const authSessionsFlipRunbook = "docs/operate/runbooks/auth-sessions-flip-and-rollback.md"

// Under the eddsa access token class, switch-org takes only the session_access_token (audience auth-service), which
// go-api's own guard refuses. The runbook's eddsa section must carry a Gate line that puts AUTH_PROXY_SESSIONS on
// before the flip and names the route, as it does for change-password and AUTH_PROXY_CREDENTIALS.
func TestTheEdDSAFlipGatesNameSwitchOrgUnderTheSessionsAggregate(t *testing.T) {
	text, err := realTree(t).read(authSessionsFlipRunbook)
	if err != nil {
		t.Fatal(err)
	}
	section, ok := sectionOf(text, "## Access token class eddsa")
	if !ok {
		t.Fatal("no eddsa section in " + authSessionsFlipRunbook)
	}
	var gate string
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "Gate:") && strings.Contains(line, "POST /api/v1/auth/switch-org") {
			gate = line
		}
	}
	if gate == "" {
		t.Fatal("no Gate line names POST /api/v1/auth/switch-org")
	}
	for _, want := range []string{"AUTH_PROXY_SESSIONS", "before eddsa is set", "session_access_token"} {
		if !strings.Contains(gate, want) {
			t.Errorf("the switch-org gate line lacks %q: %s", want, gate)
		}
	}
}

// The River step refuses AUTH_PLATFORM_ROLES_OWNED on with AUTH_PROXY_SESSIONS off only while it grants the query-api role
// (internal/rivermigrate/rivermigrate.go: the queryAPIRole gate around queryAPISessionReadFor). Each line of the auth
// configuration page that names that refusal must name the condition QUERY_API_DATABASE_ROLE.
func TestTheSessionsRefusalNamesTheQueryAPIRoleCondition(t *testing.T) {
	text, err := realTree(t).read(authConfigPage)
	if err != nil {
		t.Fatal(err)
	}
	const refusal = "AUTH_PLATFORM_ROLES_OWNED is on: AUTH_PROXY_SESSIONS must be on too"
	found := 0
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, refusal) {
			continue
		}
		found++
		if !strings.Contains(line, "QUERY_API_DATABASE_ROLE") {
			t.Errorf("%s: the line that names the refusal %q does not name its condition QUERY_API_DATABASE_ROLE: %s", authConfigPage, refusal, line)
		}
	}
	if found == 0 {
		t.Fatalf("%s: no line names the refusal %q", authConfigPage, refusal)
	}
}
