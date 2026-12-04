package writerinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// usersOwnedForwardedEntryPoints are the admin users routes that send their write to auth-service's user-admin routes
// (CHAOS-13379; unconditional since CHAOS-13357 retired AUTH_USERS_OWNED): each maps to its forward. The route ends in an
// unconditional call of the forward, branches on no UsersOwned switch and reaches no local users write, and the forward
// calls the users client and no local users write.
var usersOwnedForwardedEntryPoints = map[string]string{
	"internal/apiservice/admin/users.go|handlers.createUser":      "internal/apiservice/admin/users_owned_forward.go|handlers.createUserInAuth",
	"internal/apiservice/admin/users.go|handlers.updateUser":      "internal/apiservice/admin/users_owned_forward.go|handlers.updateUserInAuth",
	"internal/apiservice/admin/users.go|handlers.setUserPassword": "internal/apiservice/admin/users_owned_forward.go|handlers.setUserPasswordInAuth",
	"internal/apiservice/admin/users.go|handlers.deleteUser":      "internal/apiservice/admin/users_owned_forward.go|handlers.deleteUserInAuth",
}

// localUserWrites are the names of the go-api local users writes CHAOS-13357 deleted and the membership write
// transaction; a route or forward that calls one again fails.
var localUserWrites = map[string]bool{"insertUser": true, "updateUser": true, "setUserPassword": true, "softDeleteUser": true,
	"forceDeleteUser": true, "insertUserWithMembership": true, "insertMembershipTx": true, "superuserGuardedWrite": true}

func findFunc(root, key string) (*ast.FuncDecl, string) {
	file, name, _ := strings.Cut(key, "|")
	parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, file), nil, 0)
	if err != nil {
		return nil, "cannot parse " + file + ": " + err.Error()
	}
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil && funcName(fn) == name {
			return fn, ""
		}
	}
	return nil, "no function " + name + " in " + file
}

func containsCall(node ast.Node, match func(*ast.CallExpr) bool) bool {
	found := false
	if node == nil {
		return false
	}
	ast.Inspect(node, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok && match(call) {
			found = true
		}
		return !found
	})
	return found
}

func usesGoto(fn *ast.FuncDecl) bool {
	found := false
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.LabeledStmt:
			found = true
		case *ast.BranchStmt:
			if s.Tok == token.GOTO {
				found = true
			}
		}
		return !found
	})
	return found
}

func callsOneOf(names map[string]bool) func(*ast.CallExpr) bool {
	return func(c *ast.CallExpr) bool { return names[calleeName(c)] }
}

func mentionsUsersOwned(node ast.Node) bool {
	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "UsersOwned" {
			found = true
		}
		return !found
	})
	return found
}

func isUsersAdminCall(c *ast.CallExpr) bool {
	sel, ok := c.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	inner, ok := sel.X.(*ast.SelectorExpr)
	return ok && inner.Sel.Name == "usersAdmin"
}

func forwardProblem(root, key, forward string) string {
	fn, problem := findFunc(root, key)
	if fn == nil {
		return problem
	}
	_, method, _ := strings.Cut(forward, "|")
	_, forwardName, _ := strings.Cut(method, ".")
	var last *ast.CallExpr
	if n := len(fn.Body.List); n > 0 {
		if stmt, ok := fn.Body.List[n-1].(*ast.ExprStmt); ok {
			last, _ = stmt.X.(*ast.CallExpr)
		}
	}
	if last == nil || calleeName(last) != forwardName {
		return "does not end in an unconditional " + forwardName + "(...) call"
	}
	if usesGoto(fn) {
		return "uses goto or a label, so the forward may be jumped over"
	}
	if mentionsUsersOwned(fn.Body) {
		return "branches on a UsersOwned switch"
	}
	if containsCall(fn.Body, callsOneOf(localUserWrites)) {
		return "reaches a local users write"
	}
	target, problem := findFunc(root, forward)
	if target == nil {
		return problem
	}
	if containsCall(target.Body, callsOneOf(localUserWrites)) {
		return forward + " reaches a local users write"
	}
	if !containsCall(target.Body, isUsersAdminCall) {
		return forward + " does not call the users client (h.usersAdmin)"
	}
	return ""
}

func TestEveryGoAPIUsersForwarderSendsItsWriteToAuth(t *testing.T) {
	root := repoRoot(t)
	for key, forward := range usersOwnedForwardedEntryPoints {
		if why := forwardProblem(root, key, forward); why != "" {
			t.Errorf("forwarded entry point %s: %s", key, why)
		}
	}
}

func TestForwardCensusIsRedOnAConditionalOrLocalWrite(t *testing.T) {
	dir := t.TempDir()
	src := `package a
type handlers struct{ usersAdmin c; store s }
func (h *handlers) fwd() { h.usersAdmin.Create() }
func (h *handlers) local() { h.store.insertUser() }
func (h *handlers) good() { if bad { return }; h.fwd() }
func (h *handlers) switched() { if h.store.UsersOwned { h.fwd(); return }; h.store.insertUser() }
func (h *handlers) notLast() { h.fwd(); h.audit() }
func (h *handlers) writesFirst() { h.store.insertUser(); h.fwd() }
func (h *handlers) toLocal() { h.local() }
func (h *handlers) branchy() { if h.store.UsersOwned { return }; h.fwd() }
`
	if err := os.WriteFile(filepath.Join(dir, "a.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := forwardProblem(dir, "a.go|handlers.good", "a.go|handlers.fwd"); got != "" {
		t.Errorf("good flagged: %s", got)
	}
	for name, want := range map[string]string{
		"switched":    "does not end in",
		"notLast":     "does not end in",
		"writesFirst": "reaches a local users write",
		"branchy":     "UsersOwned",
	} {
		if got := forwardProblem(dir, "a.go|handlers."+name, "a.go|handlers.fwd"); !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want it to contain %q", name, got, want)
		}
	}
	if got := forwardProblem(dir, "a.go|handlers.toLocal", "a.go|handlers.local"); !strings.Contains(got, "reaches a local users write") {
		t.Errorf("toLocal: got %q", got)
	}
}
