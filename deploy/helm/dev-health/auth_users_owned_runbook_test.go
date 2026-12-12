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
