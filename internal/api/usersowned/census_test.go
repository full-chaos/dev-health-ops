package usersowned

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// goAPIProductionDirs are the go-api production trees: the routes, the service wiring, the dho admin verbs, the dho
// binary that runs go-api, and the River migration that grants the api role.
var goAPIProductionDirs = []string{"internal/api", "internal/apiservice", "internal/adminops", "cmd/dho", "internal/rivermigrate"}

// minScannedFiles guards against a scan that read (nearly) nothing and so passed vacuously.
const minScannedFiles = 200

var reservedReasons = []string{"users_not_owned", "operation_moved"}

var emitterRule = astcensus.Rule{
	Dirs:     goAPIProductionDirs,
	MinFiles: minScannedFiles,
	Match:    matchEmitter,
}

// matchEmitter counts each reference once, called or held as a value (f := usersowned.Write).
func matchEmitter(_ *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.BasicLit:
		if n.Kind != token.STRING {
			return nil
		}
		value, err := strconv.Unquote(n.Value)
		if err != nil {
			value = n.Value
		}
		var kinds []string
		for _, reason := range reservedReasons {
			if strings.Contains(value, reason) {
				kinds = append(kinds, "literal "+reason)
			}
		}
		return kinds
	case *ast.SelectorExpr:
		if x, ok := ast.Unparen(n.X).(*ast.Ident); ok && x.Name == "usersowned" && n.Sel.Name == "Write" {
			return []string{"call usersowned.Write"}
		}
	case *ast.Ident:
		if n.Name == "writeUsersOwned" && !isNameNotReference(stack, n) {
			return []string{"call writeUsersOwned"}
		}
	}
	return nil
}

// isNameNotReference is true for an identifier that is a declared name, the Sel of a selector or a keyed field.
func isNameNotReference(stack []ast.Node, id *ast.Ident) bool {
	switch p := stack[len(stack)-2].(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.FuncDecl:
		return p.Name == id
	case *ast.Field:
		return slices.Contains(p.Names, id)
	case *ast.ValueSpec:
		return slices.Contains(p.Names, id)
	case *ast.KeyValueExpr:
		return p.Key == id
	}
	return false
}

// emitterRows are the only production sites that hold a users-switch reason code (users_not_owned, operation_moved) or
// answer one (usersowned.Write, writeUsersOwned), by file, function and kind, with the reason each is kept (CHAOS-13357).
var emitterRows = map[string]astcensus.Row{
	astcensus.Key("internal/api/usersowned/usersowned.go", "<decl>", "literal operation_moved"): {
		Count: 1, Why: "the one definition of the reserved reason",
	},
	astcensus.Key("internal/api/session/social.go", "handlers.socialLogin", "call usersowned.Write"): {
		Count: 1, Why: "no forward while AUTH_PROXY_SOCIAL is off",
	},
	astcensus.Key("internal/api/session/register.go", "handlers.register", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/api/session/verify.go", "handlers.verify", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/api/session/verify.go", "handlers.resendVerification", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/api/session/verify.go", "handlers.forgotPassword", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/api/session/verify.go", "handlers.resetPassword", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/api/session/changepassword.go", "handlers.changePassword", "call usersowned.Write"): {
		Count: 1, Why: "owned refusal kept per CHAOS-13362",
	},
	astcensus.Key("internal/apiservice/admin/usersowned.go", "writeUsersOwned", "call usersowned.Write"): {
		Count: 1, Why: "writeUsersOwned, the platform-roles forward answer",
	},
	astcensus.Key("internal/apiservice/admin/users_owned_forward.go", "handlers.createUserInAuth", "call writeUsersOwned"): {
		Count: 1, Why: "platform roles: is_superuser create while AUTH_PLATFORM_ROLES_OWNED is off",
	},
	astcensus.Key("internal/apiservice/admin/users_owned_forward.go", "handlers.updateUserInAuth", "call writeUsersOwned"): {
		Count: 1, Why: "platform roles: is_superuser change while AUTH_PLATFORM_ROLES_OWNED is off",
	},
	astcensus.Key("internal/apiservice/admin/orgdeletion_auth.go", "<decl>", "literal users_not_owned"): {
		Count: 1, Why: "auth-service-originated reason go-api reads (deprovision skip label)",
	},
	astcensus.Key("internal/apiservice/admin/orgdeletion_auth.go", "handlers.deprovisionSwitchOff", "literal users_not_owned"): {
		Count: 1, Why: "auth-service-originated reason go-api reads (deprovision refusal)",
	},
	astcensus.Key("internal/apiservice/admin/serviceaccounts.go", "<decl>", "literal users_not_owned"): {
		Count: 1, Why: "auth-service-originated reason go-api maps to its answer",
	},
}

// No go-api production code holds or answers the users-switch reason codes users_not_owned or operation_moved, apart
// from the named rows.
func TestNoGoAPIProductionCodeEmitsTheUsersSwitchReasons(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, emitterRule, emitterRows)
}

func TestEmitterCensusNamesAPlantedSite(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "api", "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nfunc Planted() string { return \"users_not_owned\" }\n"
	if err := os.WriteFile(filepath.Join(root, "internal", "api", "x", "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := emitterRule
	rule.Dirs = []string{"internal/api/x"}
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key("internal/api/x/x.go", "Planted", "literal users_not_owned")
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}

func TestEmitterCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name string
		call string
		kind string
		want int
	}{
		{"selector control", "usersowned.Write(w)", "call usersowned.Write", 1},
		{"selector callee", "(usersowned.Write)(w)", "call usersowned.Write", 1},
		{"selector receiver", "(usersowned).Write(w)", "call usersowned.Write", 1},
		{"selector callee and receiver", "((usersowned).Write)(w)", "call usersowned.Write", 1},
		{"ident control", "writeUsersOwned(w)", "call writeUsersOwned", 1},
		{"ident callee", "(writeUsersOwned)(w)", "call writeUsersOwned", 1},
		{"other receiver control", "(other).Write(w)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "internal", "api", "x"), 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\nfunc Planted() { " + tc.call + " }\n"
			if err := os.WriteFile(filepath.Join(root, "internal", "api", "x", "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := emitterRule
			rule.Dirs = []string{"internal/api/x"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := astcensus.Key("internal/api/x/x.go", "Planted", tc.kind)
			if len(problems) != tc.want || (tc.want == 1 && !strings.Contains(problems[0], key)) {
				t.Fatalf("problems = %q, want %d naming %q", problems, tc.want, key)
			}
		})
	}
}

func TestEmitterCensusNamesEveryReferenceForm(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   string
		kind  string
		found int
	}{
		{"selector method value", "func Planted() { f := usersowned.Write; f(w) }", "call usersowned.Write", 1},
		{"selector passed value", "func Planted() { use(usersowned.Write) }", "call usersowned.Write", 1},
		{"selector call and value", "func Planted() { usersowned.Write(w); use(usersowned.Write) }", "call usersowned.Write", 2},
		{"ident method value", "func Planted() { f := writeUsersOwned; f(w) }", "call writeUsersOwned", 1},
		{"ident passed value", "func Planted() { use(writeUsersOwned) }", "call writeUsersOwned", 1},
		{"ident call and value", "func Planted() { writeUsersOwned(w); use(writeUsersOwned) }", "call writeUsersOwned", 2},
		{"declaration control", "func writeUsersOwned(w W) {}", "", 0},
		{"method declaration control", "func (h handlers) writeUsersOwned(w W) {}", "", 0},
		{"method call control", "func Planted() { h.writeUsersOwned(w); use(h.writeUsersOwned) }", "", 0},
		{"other receiver control", "func Planted() { use(other.Write) }", "", 0},
		{"keyed field control", "var _ = T{writeUsersOwned: nil}", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.MkdirAll(filepath.Join(root, "internal", "api", "x"), 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\n" + tc.src + "\n"
			if err := os.WriteFile(filepath.Join(root, "internal", "api", "x", "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := emitterRule
			rule.Dirs = []string{"internal/api/x"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/api/x/x.go", "Planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
