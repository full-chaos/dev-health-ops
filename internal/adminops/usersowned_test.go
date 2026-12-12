package adminops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

func TestReportAnswersARefusedExitForTheUsersOwnedSwitch(t *testing.T) {
	var stdout, stderr bytes.Buffer
	env := cli.Env{Stdout: &stdout, Stderr: &stderr}
	code := report(env, func(err error) error { return err }, fmt.Errorf("create user: %w", admin.ErrUsersOwned))
	if code != cli.ExitRefused {
		t.Fatalf("exit %d, want ExitRefused (%d)", code, cli.ExitRefused)
	}
	if !strings.Contains(stderr.String(), "authentication service") || stdout.Len() != 0 {
		t.Fatalf("stderr %q stdout %q, want the moved-operation text on stderr only", stderr.String(), stdout.String())
	}
	var refusal *admin.OperatorError
	if errors.As(admin.ErrUsersOwned, &refusal) {
		t.Fatal("ErrUsersOwned must not be an OperatorError (that prints on stdout and exits 1)")
	}
}

// usersWriteVerbs are the verbs that write public.users, with arguments that
// reach the operator. auth-service owns users, so whatever AUTH_USERS_OWNED
// holds each answers the refusal before it resolves a DSN or builds a pool, so
// a bad DSN cannot replace the refusal.
var usersWriteVerbs = []struct {
	name  string
	run   func(context.Context, cli.Env) int
	args  []string
	stdin string
}{
	{"users create", runUsersCreate, []string{"--email", "a@example.test", "--password-stdin"}, "long-enough-line\n"},
	{"users update profile", runUsersUpdate, []string{"--email", "a@example.test", "--full-name", "New Name"}, ""},
	{"users update password", runUsersUpdate, []string{"--email", "a@example.test", "--password-stdin"}, "long-enough-line\n"},
	{"users delete", runUsersDelete, []string{"--email", "a@example.test", "--yes"}, ""},
	{"users delete force", runUsersDelete, []string{"--email", "a@example.test", "--yes", "--force"}, ""},
}

func badDSNLookup(owned string) func(string) (string, bool) {
	values := map[string]string{"API_DATABASE_URI": "postgres://user@[::1/db", "AUTH_USERS_OWNED": owned}
	return func(key string) (string, bool) { value, ok := values[key]; return value, ok }
}

func TestUsersWriteVerbsRefuseBeforeDialingABadDSN(t *testing.T) {
	for _, owned := range []string{"", "false", "true"} {
		for _, verb := range usersWriteVerbs {
			t.Run(verb.name+"/AUTH_USERS_OWNED="+owned, func(t *testing.T) {
				var stdout, stderr bytes.Buffer
				code := verb.run(context.Background(), cli.Env{Args: verb.args, Lookup: badDSNLookup(owned), Stdin: strings.NewReader(verb.stdin), Stdout: &stdout, Stderr: &stderr})
				if code != cli.ExitRefused || !strings.Contains(stderr.String(), "authentication service") {
					t.Fatalf("exit %d stderr %q stdout %q, want ExitRefused with the moved-operation text", code, stderr.String(), stdout.String())
				}
			})
		}
	}
}

// For a list and an update that writes no users column the refusal does not
// apply: a bad DSN still answers postgres_unavailable.
func TestUsersVerbsStillDialWhenNoUsersWriteIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		run    func(context.Context, cli.Env) int
		args   []string
		stdin  string
		owned  string
		wantIn string
	}{
		{"list", runUsersList, []string{"--limit", "5"}, "", "true", "postgres_unavailable"},
		{"update membership only", runUsersUpdate, []string{"--email", "a@example.test", "--org", "x", "--role", "member"}, "", "true", "postgres_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := tc.run(context.Background(), cli.Env{Args: tc.args, Lookup: badDSNLookup(tc.owned), Stdin: strings.NewReader(tc.stdin), Stdout: &stdout, Stderr: &stderr})
			if code == cli.ExitRefused || !strings.Contains(stderr.String(), tc.wantIn) {
				t.Fatalf("exit %d stderr %q, want a %s failure", code, stderr.String(), tc.wantIn)
			}
		})
	}
}

// A verb that calls an operator method which writes users must be in
// usersWriteVerbs, so a new write verb cannot skip the pre-dial refusal. Every
// selector of a verb name counts once, so a method value or a parenthesized
// call is a site too. No receiver is checked: any type's selector of the name
// counts, which fails closed. Declarations and keyed literal fields are not
// selectors and are not counted.
var usersWriteCallRule = astcensus.Rule{
	Dirs:     []string{"internal/adminops"},
	MinFiles: 10,
	SkipDir:  func(rel string) bool { return rel != "internal/adminops" },
	Match:    matchUsersWriteCall,
}

func matchUsersWriteCall(_ *ast.File, stack []ast.Node) []string {
	sel, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	switch sel.Sel.Name {
	case "CreateUser", "UpdateUser", "DeleteUser":
		return []string{"calls Operator." + sel.Sel.Name}
	}
	return nil
}

var usersWriteCalls = map[string]astcensus.Row{
	astcensus.Key("internal/adminops/users.go", "runUsersUpdate", "calls Operator.UpdateUser"): {
		Count: 1, Why: "the update verb; its profile and password rows are in usersWriteVerbs",
	},
}

func TestEveryUsersWriteVerbIsInTheRefusalTable(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, usersWriteCallRule, usersWriteCalls)
	if len(usersWriteVerbs) != 5 {
		t.Fatalf("usersWriteVerbs holds %d rows, want create, update profile, update password, delete, delete force", len(usersWriteVerbs))
	}
}

func TestUsersWriteCallCensusNamesAPlantedVerb(t *testing.T) {
	root := t.TempDir()
	for rel, source := range map[string]string{
		"internal/adminops/x.go":     "package adminops\n\nfunc runUsersPurge(op *Operator) {\n\top.DeleteUser(nil)\n}\n",
		"internal/adminops/sub/y.go": "package sub\n\nfunc skipped(op *Operator) {\n\top.DeleteUser(nil)\n}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := usersWriteCallRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := astcensus.Key("internal/adminops/x.go", "runUsersPurge", "calls Operator.DeleteUser") + ": found 1, no row"
	if len(problems) != 1 || problems[0] != want {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestUsersWriteCallCensusNamesEveryReferenceForm(t *testing.T) {
	for _, tc := range []struct{ name, source, fn string }{
		{"method value", "package adminops\n\nfunc runValue(op *Operator) {\n\tdel := op.DeleteUser\n\tdel(nil)\n}\n", "runValue"},
		{"passed value", "package adminops\n\nfunc runPassed(op *Operator) {\n\tretry(nil, op.DeleteUser)\n}\n", "runPassed"},
		{"parenthesized call", "package adminops\n\nfunc runParen(op *Operator) {\n\t(op.DeleteUser)(nil)\n}\n", "runParen"},
		{"control other name", "package adminops\n\nfunc runOther(op *Operator) {\n\top.Delete(nil)\n}\n", ""},
		{"control declaration", "package adminops\n\nfunc (o *Operator) DeleteUser() {}\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "internal", "adminops", "x.go")
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(tc.source), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := usersWriteCallRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.fn == "" {
				if len(problems) != 0 {
					t.Fatalf("problems %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/adminops/x.go", tc.fn, "calls Operator.DeleteUser") + ": found 1, no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems %q, want exactly %q", problems, want)
			}
		})
	}
}

// Each refused users verb names the operator's way to make the change: the auth verb or the admin API route that sends
// it to auth-service.
func TestUsersWriteRefusalsNameTheOperatorsWay(t *testing.T) {
	for _, tc := range []struct {
		name        string
		run         func(context.Context, cli.Env) int
		args        []string
		stdin, want string
	}{
		{"create", runUsersCreate, []string{"--email", "a@example.test", "--password-stdin"}, "long-enough-line\n",
			"next step: dho auth users-create --email <email> --password-stdin (runs with the auth runtime login; it never grants a platform role), or POST /api/v1/admin/users on go-api\n"},
		{"update", runUsersUpdate, []string{"--email", "a@example.test", "--full-name", "New Name"}, "",
			"next step: PATCH /api/v1/admin/users/{user_id} or POST /api/v1/admin/users/{user_id}/password on go-api (the admin API sends the change to auth-service); --org, --role and --remove-from-org still run here\n"},
		{"delete", runUsersDelete, []string{"--email", "a@example.test", "--yes"}, "",
			"next step: DELETE /api/v1/admin/users/{user_id} on go-api (add ?force=true for a permanent delete); the admin API sends it to auth-service\n"},
	} {
		var stdout, stderr bytes.Buffer
		code := tc.run(context.Background(), cli.Env{Args: tc.args, Lookup: badDSNLookup(""), Stdin: strings.NewReader(tc.stdin), Stdout: &stdout, Stderr: &stderr})
		want := "refused: This operation is served by the authentication service while it owns users\n" + tc.want
		if code != cli.ExitRefused || stderr.String() != want || stdout.Len() != 0 {
			t.Errorf("%s: exit %d stderr %q stdout %q, want ExitRefused and %q", tc.name, code, stderr.String(), stdout.String(), want)
		}
	}
}
