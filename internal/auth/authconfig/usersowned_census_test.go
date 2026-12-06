package authconfig

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// usersOwnedCensusMin is the fewest production files each root must hold, so a scan that read (nearly) nothing fails.
var usersOwnedCensusMin = map[string]int{"internal/auth": 350, "cmd/auth-migrate": 10, "cmd/auth-service": 1, "internal/storage/postgres/authschema": 20}

// usersOwnedNamers are the only declarations that name AUTH_USERS_OWNED, by file|declaration: the constant, the parse,
// the WARN helper, the chart tests' reader, and the --users-owned option row that keeps the flag accepted.
var usersOwnedNamers = map[string]bool{
	"internal/auth/authconfig/config.go|const":                    true,
	"internal/auth/authconfig/config.go|usersOwned":               true,
	"internal/auth/authconfig/usersowned.go|CheckUsersOwned":      true,
	"internal/auth/authconfig/usersowned.go|UsersOwnedFromLookup": true,
	"internal/auth/authconfig/options.go|var":                     true,
}

// usersOwnedWarnCallers are the only functions that call the WARN helper: auth-service, auth-migrate and the dho verbs.
var usersOwnedWarnCallers = []string{
	"cmd/auth-migrate/main.go|execute",
	"internal/auth/authruntime/runtime.go|Execute",
	"internal/auth/usersbackfill/command.go|checkUsersOwned",
}

// notOwnedNames are the names of the deleted users-not-owned branches: the store switches, the refusal, the users
// guard, the 503 credentials stub, the grants switch and the flip-back retention of the grants pass.
// session.ErrNotOwned is the platform-roles refusal and stays.
var notOwnedNames = map[string]bool{
	"ErrNotOwned": true, "OwnsUsers": true, "ownsUsers": true, "UsersOwnedByAuth": true, "UsersOwned": true,
	"usersOwned": true, "ErrUsersOwnedNotReady": true, "NotOwnedCredentialRoutes": true, "DeferNarrowing": true,
	"deferNarrowing": true, "usersOwnedPublicGrant": true, "retainUsersOwnedGrants": true, "retainReaderPlatformGrants": true,
	"excuseRetained": true,
}

// notOwnedAllowed are the uses of those names that stay, by file|declaration|name.
var notOwnedAllowed = map[string]bool{
	"internal/auth/authconfig/config.go|usersOwned|usersOwned":               true,
	"internal/auth/authconfig/usersowned.go|CheckUsersOwned|usersOwned":      true,
	"internal/auth/authconfig/usersowned.go|UsersOwnedFromLookup|usersOwned": true,
}

type usersOwnedCensus struct {
	files       map[string]int
	namers      []string
	warnCallers []string
	notOwned    []string
}

func declName(decl ast.Decl) string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		return d.Name.Name
	case *ast.GenDecl:
		return d.Tok.String()
	}
	return ""
}

func scanUsersOwnedCensus(t *testing.T, root string) usersOwnedCensus {
	t.Helper()
	census := usersOwnedCensus{files: map[string]int{}}
	fset := token.NewFileSet()
	for _, dir := range []string{"internal/auth", "cmd/auth-migrate", "cmd/auth-service", "internal/storage/postgres/authschema"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && d.Name() == "testdata" {
				return filepath.SkipDir
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			census.files[dir]++
			inSession := file.Name.Name == "session"
			for _, decl := range file.Decls {
				owner := rel + "|" + declName(decl)
				selected := map[*ast.Ident]bool{}
				ast.Inspect(decl, func(node ast.Node) bool {
					switch n := node.(type) {
					case *ast.BasicLit:
						if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && strings.Contains(value, "AUTH_USERS_OWNED") {
							census.namers = append(census.namers, owner+" literal")
						}
					case *ast.SelectorExpr:
						selected[n.Sel] = true
						x, _ := n.X.(*ast.Ident)
						switch {
						case n.Sel.Name == "EnvUsersOwned" || n.Sel.Name == "UsersOwnedFromLookup" || (x != nil && x.Name == "usersowned" && n.Sel.Name == "Env"):
							census.namers = append(census.namers, owner+" "+n.Sel.Name)
						case n.Sel.Name == "CheckUsersOwned":
							census.warnCallers = append(census.warnCallers, owner)
						case n.Sel.Name == "ErrNotOwned" && x != nil && x.Name == "session":
						case notOwnedNames[n.Sel.Name] && !notOwnedAllowed[owner+"|"+n.Sel.Name]:
							census.notOwned = append(census.notOwned, rel+":"+strconv.Itoa(fset.Position(n.Pos()).Line)+" "+n.Sel.Name)
						}
					case *ast.Ident:
						if selected[n] {
							return true
						}
						switch {
						case n.Name == "EnvUsersOwned" || n.Name == "UsersOwnedFromLookup":
							census.namers = append(census.namers, owner+" "+n.Name)
						case n.Name == "ErrNotOwned" && inSession:
						case notOwnedNames[n.Name] && !notOwnedAllowed[owner+"|"+n.Name]:
							census.notOwned = append(census.notOwned, rel+":"+strconv.Itoa(fset.Position(n.Pos()).Line)+" "+n.Name)
						}
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(census.warnCallers)
	return census
}

// auth-service, auth-migrate and their libraries read AUTH_USERS_OWNED only through authconfig.CheckUsersOwned, once
// at start, and hold no users-not-owned branch: no store switch, no ErrNotOwned refusal outside the platform-roles one
// of the session package, no users guard and no caller of the 503 credentials stub.
func TestOnlyCheckUsersOwnedReadsTheUsersSwitchInAuthServiceAndAuthMigrate(t *testing.T) {
	census := scanUsersOwnedCensus(t, filepath.Join("..", "..", ".."))
	for dir, min := range usersOwnedCensusMin {
		if census.files[dir] < min {
			t.Fatalf("scanned %d production files under %s, want at least %d: the census would pass vacuously", census.files[dir], dir, min)
		}
	}
	for _, namer := range census.namers {
		owner := namer[:strings.LastIndex(namer, " ")]
		if !usersOwnedNamers[owner] {
			t.Errorf("%s: names or reads AUTH_USERS_OWNED; read it only through authconfig.CheckUsersOwned", namer)
		}
	}
	if strings.Join(census.warnCallers, ",") != strings.Join(usersOwnedWarnCallers, ",") {
		t.Errorf("authconfig.CheckUsersOwned is called from %v, want only %v (once each)", census.warnCallers, usersOwnedWarnCallers)
	}
	for _, use := range census.notOwned {
		t.Errorf("%s: a users-not-owned branch name; users are always owned", use)
	}
}

// CheckUsersOwned never refuses a start: each caller discards its result (bare or into _), so no exit and no returned error hangs on
// the switch.
func TestNoCallerOfCheckUsersOwnedUsesItsResult(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	fset := token.NewFileSet()
	for _, rel := range []string{"cmd/auth-migrate/main.go", "internal/auth/authruntime/runtime.go", "internal/auth/usersbackfill/command.go"} {
		file, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		isCheck := func(call *ast.CallExpr) bool {
			sel, ok := call.Fun.(*ast.SelectorExpr)
			return ok && sel.Sel.Name == "CheckUsersOwned"
		}
		discarded, all := 0, 0
		ast.Inspect(file, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.ExprStmt:
				if call, ok := n.X.(*ast.CallExpr); ok && isCheck(call) {
					discarded++
				}
			case *ast.AssignStmt:
				if id, ok := n.Lhs[0].(*ast.Ident); ok && id.Name == "_" && len(n.Lhs) == 1 && len(n.Rhs) == 1 {
					if call, ok := n.Rhs[0].(*ast.CallExpr); ok && isCheck(call) {
						discarded++
					}
				}
			case *ast.CallExpr:
				if isCheck(n) {
					all++
				}
			}
			return true
		})
		if all != 1 || discarded != 1 {
			t.Errorf("%s: %d calls of CheckUsersOwned, %d with the result discarded, want 1 and 1", rel, all, discarded)
		}
	}
}
