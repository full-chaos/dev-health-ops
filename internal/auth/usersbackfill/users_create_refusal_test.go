package usersbackfill

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cli"
)

func TestUsersCreateRefusalNamesTheSwitchNotADeadEndVerb(t *testing.T) {
	unset := func(string) (string, bool) { return "", false }
	code, _, stderr := runAuthVerb(t, usersCreateVerb, unset, "-email", "a@example.test", "-password-stdin")
	if code != cli.ExitRefused {
		t.Fatalf("exit = %d, want %d", code, cli.ExitRefused)
	}
	if !strings.Contains(stderr, "set AUTH_USERS_OWNED=true") {
		t.Fatalf("the refusal must name the fix, got %q", stderr)
	}
	if strings.Contains(stderr, "dho admin users create") {
		t.Fatalf("the refusal must not point at the verb that refuses in return, got %q", stderr)
	}
}
