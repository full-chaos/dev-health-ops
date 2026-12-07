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

	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
)

// usersOwnedCensusMin is the fewest production files each root must hold, so a scan that read (nearly) nothing fails.
var usersOwnedCensusMin = map[string]int{"internal/auth": 350, "cmd/auth-migrate": 10, "cmd/auth-service": 1, "internal/storage/postgres/authschema": 20}

// notOwnedNames are the names of the deleted users-not-owned branches: the store switches, the refusal, the users
// guard, the 503 credentials stub, the grants switch and the flip-back retention of the grants pass.
// session.ErrNotOwned is the platform-roles refusal and stays.
var notOwnedNames = map[string]bool{
	"ErrNotOwned": true, "OwnsUsers": true, "ownsUsers": true, "UsersOwnedByAuth": true, "UsersOwned": true,
	"usersOwned": true, "ErrUsersOwnedNotReady": true, "NotOwnedCredentialRoutes": true, "DeferNarrowing": true,
	"deferNarrowing": true, "usersOwnedPublicGrant": true, "retainUsersOwnedGrants": true, "retainReaderPlatformGrants": true,
	"excuseRetained": true,
}

type usersOwnedCensus struct {
	files    map[string]int
	notOwned []string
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
				selected := map[*ast.Ident]bool{}
				ast.Inspect(decl, func(node ast.Node) bool {
					switch n := node.(type) {
					case *ast.SelectorExpr:
						selected[n.Sel] = true
						x, _ := n.X.(*ast.Ident)
						switch {
						case n.Sel.Name == "ErrNotOwned" && x != nil && x.Name == "session":
						case notOwnedNames[n.Sel.Name]:
							census.notOwned = append(census.notOwned, rel+":"+strconv.Itoa(fset.Position(n.Pos()).Line)+" "+n.Sel.Name)
						}
					case *ast.Ident:
						if selected[n] {
							return true
						}
						switch {
						case n.Name == "ErrNotOwned" && inSession:
						case notOwnedNames[n.Name]:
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
	return census
}

// auth-service, auth-migrate and their libraries hold no users-not-owned branch: no store switch, no ErrNotOwned refusal
// outside the platform-roles one of the session package, no users guard and no caller of the 503 credentials stub. The
// one reader of AUTH_USERS_OWNED is checked by internal/platform/usersownedswitch.
func TestNoUsersNotOwnedBranchInAuthServiceAndAuthMigrate(t *testing.T) {
	census := scanUsersOwnedCensus(t, filepath.Join("..", "..", ".."))
	for dir, min := range usersOwnedCensusMin {
		if census.files[dir] < min {
			t.Fatalf("scanned %d production files under %s, want at least %d: the census would pass vacuously", census.files[dir], dir, min)
		}
	}
	for _, use := range census.notOwned {
		t.Errorf("%s: a users-not-owned branch name; users are always owned", use)
	}
}

// ownedSwitchWarnCallers are the only calls of authconfig.WarnInvalidOwnedSwitches, by file|declaration, the count
// argument and the switch names: auth-service ticks the counter, auth-migrate (no metrics provider) writes the WARN
// only, and every name is an authconfig switch constant, so the counter's name label holds one of three values.
var ownedSwitchWarnCallers = []string{
	"cmd/auth-migrate/main.go|execute count=false names=EnvSSOProvidersOwned,EnvOrgWritesOwned",
	"internal/auth/authruntime/runtime.go|Execute count=true names=EnvSSOProvidersOwned,EnvOrgWritesOwned,EnvSSODomainProofs",
}

// One writer of auth_owned_switch_ignored_total: the ownedswitch package (its constant and ownedswitch.Warn) is the only
// code that names the counter (its constant or its literal), and WarnInvalidOwnedSwitches is called once by auth-service
// (counting) and once by auth-migrate (WARN only). platformrole's owned_parse census pins every ownedswitch.Warn caller.
func TestOnlyWarnInvalidOwnedSwitchesWritesTheOwnedSwitchCounter(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	files := map[string]int{}
	var callers, namers []string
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
			files[dir]++
			for _, decl := range file.Decls {
				owner := rel + "|" + declName(decl)
				ast.Inspect(decl, func(node ast.Node) bool {
					switch n := node.(type) {
					case *ast.BasicLit:
						if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && strings.Contains(value, ownedswitch.IgnoredMetric) {
							namers = append(namers, owner)
						}
					case *ast.Ident:
						if n.Name == "IgnoredMetric" || n.Name == "OwnedSwitchIgnoredMetric" {
							namers = append(namers, owner)
						}
					case *ast.CallExpr:
						name := ""
						switch fun := n.Fun.(type) {
						case *ast.SelectorExpr:
							name = fun.Sel.Name
						case *ast.Ident:
							name = fun.Name
						}
						if name == "WarnInvalidOwnedSwitches" {
							count := "?"
							if len(n.Args) > 2 {
								if id, ok := n.Args[2].(*ast.Ident); ok {
									count = id.Name
								}
							}
							var names []string
							for _, arg := range n.Args[min(3, len(n.Args)):] {
								sel, ok := arg.(*ast.SelectorExpr)
								if !ok {
									names = append(names, "?")
									continue
								}
								names = append(names, sel.Sel.Name)
							}
							callers = append(callers, owner+" count="+count+" names="+strings.Join(names, ","))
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
	for dir, min := range usersOwnedCensusMin {
		if files[dir] < min {
			t.Fatalf("scanned %d production files under %s, want at least %d: the census would pass vacuously", files[dir], dir, min)
		}
	}
	sort.Strings(callers)
	if strings.Join(callers, ",") != strings.Join(ownedSwitchWarnCallers, ",") {
		t.Errorf("authconfig.WarnInvalidOwnedSwitches is called from %v, want only %v", callers, ownedSwitchWarnCallers)
	}
	for _, namer := range namers {
		if !strings.HasPrefix(namer, "internal/auth/ownedswitch/ownedswitch.go|") {
			t.Errorf("%s names %s; only ownedswitch.Warn writes it", namer, ownedswitch.IgnoredMetric)
		}
	}
	if len(namers) == 0 {
		t.Errorf("no declaration names %s: the census read nothing", ownedswitch.IgnoredMetric)
	}
}
