package devhealth_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// A phase 3 render without the acknowledgement passes no grant flag to either auth-migrate Job: no acknowledgement and
// no -defer-narrowing (the chart has no deferral).
func TestPhase3WithoutTheAcknowledgementRendersNoDefer(t *testing.T) {
	t.Parallel()

	docs := renderPhase(t, 3)
	for _, job := range []string{"a-dev-health-auth-migrate", "a-dev-health-auth-grants"} {
		for _, arg := range jobArgs(t, authDoc(docs, "Job", job)) {
			if strings.HasPrefix(arg, "-ack-grant-narrowing") || arg == "-defer-narrowing" {
				t.Errorf("phase 3 without the acknowledgement: %s carries %s", job, arg)
			}
		}
	}
}

const usersOwnedRunbook = "../../../docs/operate/runbooks/auth-users-owned-flip-and-rollback.md"

// CHAOS-13360: phase 4 alone is users owned. The runbook calls the stage key a retired no-op, names the roll windows of
// the credential routes, and has no flip back to not-owned: rollback is an image revert of the same roll.
func TestUsersOwnedRunbookHasNoStageAndNoFlipBack(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(usersOwnedRunbook)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, path := range []string{"/api/v1/auth/verify", "/api/v1/auth/resend-verification", "/api/v1/auth/forgot-password",
		"/api/v1/auth/reset-password", "/api/v1/auth/change-password", "/api/v1/auth/register"} {
		if !strings.Contains(text, "`"+path+"`") {
			t.Errorf("the runbook does not name the credential route %s", path)
		}
	}
	for _, want := range []string{
		"retired no-op",
		"up to 60 seconds",
		"low-traffic window",
		"status notice",
		"There is no flip back to not-owned",
		"revert the go-api, auth-service and `auth-migrate` images together",
		"fails closed",
		"not in a pod spec",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the runbook lacks %q", want)
		}
	}
	for _, bad := range []string{"usersOwnedStage: goApi", "usersOwnedStage: owned", "**D1.**", "**D2.**", "**D3.**", "goApi stage", "stage clock", "false,false,false"} {
		if strings.Contains(text, bad) {
			t.Errorf("the runbook still describes the stage as a switch: %q", bad)
		}
	}
}

// No credential on argv: a database command never puts a DSN or password in a command line (ps, shell history).
func TestUsersOwnedDocsPutNoDSNOnArgv(t *testing.T) {
	t.Parallel()

	for _, path := range []string{
		usersOwnedRunbook,
		"../../../docs/contribute/architecture/auth-control-plane-deployment.md",
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(raw), "\n") {
			if regexp.MustCompile(`psql\s+("?\$|.*(postgres(ql)?://|DSN|PASSWORD))`).MatchString(line) {
				t.Errorf("%s:%d puts a DSN or password on a psql command line: %.120s", path, i+1, line)
			}
		}
	}
}
