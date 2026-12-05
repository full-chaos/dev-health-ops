package usersbackfill

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// verbRun runs one auth verb with a stub connect and reports whether the run reached it.
func verbRun(t *testing.T, name string, values map[string]string, stdin string, args ...string) (code int, reached bool, stdout, stderr string) {
	t.Helper()
	orig := connectFn
	connectFn = func(context.Context, cli.Env, string) (*pgxpool.Pool, authschema.ValidatedIdentifier, int) {
		reached = true
		return nil, authschema.ValidatedIdentifier{}, cli.ExitFailure
	}
	t.Cleanup(func() { connectFn = orig })
	var out, errOut bytes.Buffer
	code = authVerb(t, name).Run(context.Background(), cli.Env{Args: args, Lookup: envLookup(values), Stdin: strings.NewReader(stdin), Stdout: &out, Stderr: &errOut})
	return code, reached, out.String(), errOut.String()
}

// usersOwnedWarnings are the stderr lines that are the users-owned WARN.
func usersOwnedWarnings(stderr string) []string {
	var lines []string
	for _, line := range strings.Split(stderr, "\n") {
		if strings.Contains(line, `"level":"WARN"`) && strings.Contains(line, "AUTH_USERS_OWNED") {
			lines = append(lines, line)
		}
	}
	return lines
}

var usersOwnedCases = []struct {
	name   string
	values map[string]string
	warn   bool
}{
	{"unset", map[string]string{}, true},
	{"empty", map[string]string{"AUTH_USERS_OWNED": ""}, true},
	{"false", map[string]string{"AUTH_USERS_OWNED": "false"}, true},
	{"true", map[string]string{"AUTH_USERS_OWNED": "true"}, false},
}

// checkOwnedRun asserts the owned answer: the run went on to connect, with one WARN naming the switch and its value for
// every value but true, and none for true.
func checkOwnedRun(t *testing.T, label string, values map[string]string, warn bool, code int, reached bool, stderr string) {
	t.Helper()
	if code != cli.ExitFailure || !reached {
		t.Errorf("%s: exit %d, connect reached %v, want the run to go on to connect (the stub fails it); stderr %q", label, code, reached, stderr)
	}
	warnings := usersOwnedWarnings(stderr)
	if !warn {
		if len(warnings) != 0 {
			t.Errorf("%s: %d users-owned WARN lines, want none: %q", label, len(warnings), stderr)
		}
		return
	}
	want := `"msg":"AUTH_USERS_OWNED ignored: users are owned","name":"AUTH_USERS_OWNED","value_class":"`
	raw := values["AUTH_USERS_OWNED"]
	if len(warnings) != 1 || !strings.Contains(warnings[0], want) || !strings.Contains(warnings[0], `"value_len":`+strconv.Itoa(len(raw))+"}") || strings.Contains(warnings[0], `"value":`) || strings.Contains(warnings[0], "sk-test") {
		t.Errorf("%s: users-owned WARN lines %q, want exactly one ending %q", label, warnings, want)
	}
}

// CHAOS-13382: users-backfill (the seed tool) no longer refuses on the users-owned switch: every value but true is
// one WARN, and the verb runs owned (insert-only) with or without -insert-only.
func TestUsersBackfillWarnsAndRunsOwnedForEveryValueButTrue(t *testing.T) {
	for _, tc := range usersOwnedCases {
		for _, args := range [][]string{nil, {"-dry-run"}, {"-insert-only"}, {"-insert-only", "-dry-run"}} {
			code, reached, _, stderr := verbRun(t, "users-backfill", tc.values, "", args...)
			checkOwnedRun(t, tc.name+" "+strings.Join(args, " "), tc.values, tc.warn, code, reached, stderr)
		}
	}
}

// CHAOS-13382: users-create no longer refuses while the switch is not true: one WARN, then it runs owned.
func TestUsersCreateWarnsAndRunsOwnedForEveryValueButTrue(t *testing.T) {
	for _, tc := range usersOwnedCases {
		code, reached, stdout, stderr := verbRun(t, usersCreateVerb, tc.values, goodPassword+"\n", createArgs...)
		if stdout != "" || strings.Contains(stderr, goodPassword) {
			t.Errorf("%s: stdout %q, stderr %q", tc.name, stdout, stderr)
		}
		checkOwnedRun(t, tc.name, tc.values, tc.warn, code, reached, stderr)
	}
}

// A value that is not true or false is one WARN and the verb runs owned: it goes on to connect, never refuses.
func TestUsersOwnedVerbsWarnOnAMalformedSwitchAndRunOwned(t *testing.T) {
	for _, verb := range []string{"users-backfill", usersCreateVerb} {
		var args []string
		if verb == usersCreateVerb {
			args = createArgs
		}
		values := map[string]string{"AUTH_USERS_OWNED": "sk-test-0000000000000000synthetic"}
		code, reached, _, stderr := verbRun(t, verb, values, goodPassword+"\n", args...)
		checkOwnedRun(t, verb, values, true, code, reached, stderr)
		if strings.Contains(stderr, "must be true or false") {
			t.Errorf("%s: stderr %q, want no refusal", verb, stderr)
		}
	}
}

// CHAOS-13382: orgs-backfill is removed but the chart's Job verb list still names it (PR-C trims it), so the verb
// answers one refusal that names the way, for any arguments and switch values, and never connects.
func TestOrgsBackfillRefusesAndNamesOrgsReconcile(t *testing.T) {
	want := "orgs-backfill: refused: this verb is removed. Users are owned: the auth schema is the authority and auth-service writes organizations and memberships to both schemas, so there is nothing to copy. Check the two copies with `dho auth orgs-reconcile`.\n"
	for _, values := range []map[string]string{{}, {"AUTH_USERS_OWNED": "false"}, {"AUTH_USERS_OWNED": "true", "AUTH_ORGS_OWNED": "true"}} {
		for _, args := range [][]string{nil, {"--batch=500", "--dry-run"}, {"--batch=500"}} {
			code, reached, stdout, stderr := verbRun(t, "orgs-backfill", values, "", args...)
			if code != cli.ExitRefused || reached || stdout != "" || stderr != want {
				t.Errorf("values %v args %v: exit %d, connect reached %v, stdout %q, stderr %q", values, args, code, reached, stdout, stderr)
			}
		}
	}
}
