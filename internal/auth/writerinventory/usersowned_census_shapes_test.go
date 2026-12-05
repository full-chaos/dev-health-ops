package writerinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// usersOwnedOperatorRefusals are the operator verbs that refuse a users write before any database work (CHAOS-13357).
var usersOwnedOperatorRefusals = []string{"internal/apiservice/admin/operator.go|Operator.UpdateUser"}

// behaviourTests names, for every forwarded route and operator refusal, the test that runs it and proves it writes nothing
// to public.users.
var behaviourTests = map[string]string{
	"internal/apiservice/admin/users.go|handlers.createUser":      "internal/apiservice/admin/users_owned_forward_test.go|TestUsersOwnedPlatformCreateForwardsToAuth",
	"internal/apiservice/admin/users.go|handlers.updateUser":      "internal/apiservice/admin/users_owned_forward_test.go|TestUsersOwnedPatchVerifiedForwardsToAuth",
	"internal/apiservice/admin/users.go|handlers.setUserPassword": "internal/apiservice/admin/users_owned_forward_test.go|TestUsersOwnedSetPasswordForwardsToAuth",
	"internal/apiservice/admin/users.go|handlers.deleteUser":      "internal/apiservice/admin/users_owned_forward_test.go|TestUsersOwnedSoftDeleteForwardsAndRepeatIs404",
	"internal/apiservice/admin/operator.go|Operator.UpdateUser":   "internal/apiservice/admin/usersowned_test.go|TestUsersOwnedOperatorVerbsRefuseBeforeAnyDatabaseWork",
}

// testFuncExists answers why ref (file|TestName) is not a test that runs: a
// _test.go file, a func(*testing.T) with a body that calls the test handle.
func testFuncExists(root, ref string) string {
	file, name, _ := strings.Cut(ref, "|")
	if !strings.HasSuffix(file, "_test.go") {
		return file + " is not a _test.go file"
	}
	parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, file), nil, 0)
	if err != nil {
		return "cannot parse " + file + ": " + err.Error()
	}
	for _, decl := range parsed.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name.Name != name {
			continue
		}
		params := fn.Type.Params.List
		if len(params) != 1 || len(params[0].Names) != 1 || types.ExprString(params[0].Type) != "*testing.T" {
			return name + " in " + file + " is not func(*testing.T)"
		}
		handle := params[0].Names[0].Name
		used := false
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					if id, ok := sel.X.(*ast.Ident); ok && id.Name == handle {
						used = true
					}
				}
			}
			return !used
		})
		if !used {
			return name + " in " + file + " never calls its testing handle"
		}
		return ""
	}
	return "no test " + name + " in " + file
}

func TestEveryUsersOwnedWriterHasABehaviourTest(t *testing.T) {
	root := repoRoot(t)
	keys := map[string]bool{}
	for _, key := range usersOwnedOperatorRefusals {
		keys[key] = true
	}
	for key := range usersOwnedForwardedEntryPoints {
		keys[key] = true
	}
	for key := range keys {
		ref, ok := behaviourTests[key]
		if !ok {
			t.Errorf("no behaviour test named for %s", key)
			continue
		}
		if why := testFuncExists(root, ref); why != "" {
			t.Errorf("%s: %s", key, why)
		}
	}
	for key := range behaviourTests {
		if !keys[key] {
			t.Errorf("behaviour test row for an entry point the census does not list: %s", key)
		}
	}
}

func TestUsersOwnedBehaviourLinkNeedsARealTest(t *testing.T) {
	dir := t.TempDir()
	write := func(name, src string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("empty_test.go", "package a\nimport \"testing\"\nfunc TestEmpty(t *testing.T) {}\n")
	write("nottest.go", "package a\nimport \"testing\"\nfunc TestInPlainFile(t *testing.T) { t.Fatal(1) }\n")
	write("badsig_test.go", "package a\nfunc TestNoArgs() {}\n")
	write("real_test.go", "package a\nimport \"testing\"\nfunc TestReal(t *testing.T) { t.Setenv(\"A\", \"b\"); t.Run(\"x\", func(t *testing.T) {}) }\n")
	for ref, wantProblem := range map[string]bool{
		"empty_test.go|TestEmpty":     true,
		"nottest.go|TestInPlainFile":  true,
		"badsig_test.go|TestNoArgs":   true,
		"real_test.go|TestReal":       false,
		"real_test.go|TestMissing":    true,
		"missing_test.go|TestMissing": true,
	} {
		if got := testFuncExists(dir, ref); (got != "") != wantProblem {
			t.Errorf("%s: verdict %q, want problem=%v", ref, got, wantProblem)
		}
	}
}
