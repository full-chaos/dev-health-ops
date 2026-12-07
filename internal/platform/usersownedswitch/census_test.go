package usersownedswitch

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

// censusRoots are the production trees the census reads, with the fewest production files each must hold, so a scan
// that read (nearly) nothing fails.
var censusRoots = map[string]int{"internal": 2500, "cmd": 25}

// nameRows are the only declarations that NAME the switch (the literal, usersownedswitch.Env, authconfig.EnvUsersOwned,
// the bare EnvUsersOwned inside package authconfig, or a const or var whose value is one of these), by file|declaration.
var nameRows = map[string]string{
	"internal/platform/usersownedswitch/usersownedswitch.go|const":    "the one definition of the name",
	"internal/platform/usersownedswitch/usersownedswitch.go|classify": "the one read",
	"internal/auth/authconfig/config.go|const":                        "the alias that keeps authconfig.EnvUsersOwned for the option table and the tests",
	"internal/auth/authconfig/options.go|var":                         "the --users-owned option row that keeps the flag accepted",
}

// readRows are the only declarations that READ the switch: a call with a name argument (os.Getenv, os.LookupEnv, a
// secrets lookup, any lookup(x) or func-value call) or a call of usersownedswitch.Parse.
var readRows = []string{"internal/platform/usersownedswitch/usersownedswitch.go|classify"}

// callRows are the only declarations that call usersownedswitch.Observe, once each.
var callRows = []string{
	"cmd/auth-migrate/main.go|execute",
	"internal/apiservice/service.go|configureWith",
	"internal/auth/authruntime/runtime.go|Execute",
	"internal/auth/usersbackfill/command.go|run",
	"internal/auth/usersbackfill/users_create.go|runUsersCreate",
}

type census struct {
	files map[string]int
	names []string
	reads []string
	calls []string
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

func scanCensus(t *testing.T, root string, roots map[string]int) census {
	t.Helper()
	found := census{files: map[string]int{}}
	fset := token.NewFileSet()
	for dir := range roots {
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
			found.files[dir]++
			scanFile(file, rel, &found)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(found.names)
	sort.Strings(found.reads)
	sort.Strings(found.calls)
	return found
}

func scanFile(file *ast.File, rel string, found *census) {
	inAuthconfig := file.Name.Name == "authconfig"
	inLeaf := file.Name.Name == "usersownedswitch"
	isName := func(expr ast.Expr) bool {
		switch e := expr.(type) {
		case *ast.BasicLit:
			value, err := strconv.Unquote(e.Value)
			return e.Kind == token.STRING && err == nil && value == Env
		case *ast.SelectorExpr:
			x, _ := e.X.(*ast.Ident)
			return x != nil && ((x.Name == "usersownedswitch" && e.Sel.Name == "Env") || e.Sel.Name == "EnvUsersOwned")
		case *ast.Ident:
			if inAuthconfig {
				return e.Name == "EnvUsersOwned"
			}
			return inLeaf && e.Name == "Env"
		}
		return false
	}
	nameIdents := map[string]bool{}
	for _, decl := range file.Decls {
		ast.Inspect(decl, func(node ast.Node) bool {
			if spec, ok := node.(*ast.ValueSpec); ok {
				for index, value := range spec.Values {
					if isName(value) && index < len(spec.Names) {
						nameIdents[spec.Names[index].Name] = true
					}
				}
			}
			return true
		})
	}
	for _, decl := range file.Decls {
		owner := rel + "|" + declName(decl)
		ast.Inspect(decl, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.BasicLit:
				if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && strings.Contains(value, Env) {
					found.names = append(found.names, owner+" literal")
				}
			case *ast.SelectorExpr:
				if isName(n) {
					found.names = append(found.names, owner+" "+n.Sel.Name)
				}
			case *ast.Ident:
				if isName(n) && !strings.HasPrefix(owner, "internal/platform/usersownedswitch/") {
					found.names = append(found.names, owner+" "+n.Name)
				}
			case *ast.CallExpr:
				if sel, ok := n.Fun.(*ast.SelectorExpr); ok {
					if x, _ := sel.X.(*ast.Ident); x != nil && x.Name == "usersownedswitch" {
						switch sel.Sel.Name {
						case "Observe":
							found.calls = append(found.calls, owner)
						case "Parse":
							found.reads = append(found.reads, owner)
						}
					}
				}
				if _, funcValue := n.Fun.(*ast.Ident); inLeaf && !funcValue {
					return true
				}
				for _, arg := range n.Args {
					if id, ok := arg.(*ast.Ident); (ok && nameIdents[id.Name]) || isName(arg) {
						found.reads = append(found.reads, owner)
					}
				}
			}
			return true
		})
	}
}

// Only the leaf reads the users-owned switch: a second reader of the name, in any production file under internal/ or
// cmd/, fails here. Names that are not reads are rows, and usersownedswitch.Observe is called once from each binary.
func TestOnlyTheLeafReadsTheUsersSwitch(t *testing.T) {
	found := scanCensus(t, filepath.Join("..", "..", ".."), censusRoots)
	for dir, min := range censusRoots {
		if found.files[dir] < min {
			t.Fatalf("scanned %d production files under %s, want at least %d: the census would pass vacuously", found.files[dir], dir, min)
		}
	}
	for _, name := range found.names {
		owner := name[:strings.LastIndex(name, " ")]
		if _, ok := nameRows[owner]; !ok {
			t.Errorf("%s: names AUTH_USERS_OWNED; only the leaf reads it, and a name needs a row in nameRows", name)
		}
	}
	reads := map[string]bool{}
	for _, read := range found.reads {
		reads[read] = true
	}
	var gotReads []string
	for read := range reads {
		gotReads = append(gotReads, read)
	}
	sort.Strings(gotReads)
	if strings.Join(gotReads, ",") != strings.Join(readRows, ",") {
		t.Errorf("AUTH_USERS_OWNED is read from %v, want only %v", gotReads, readRows)
	}
	if strings.Join(found.calls, ",") != strings.Join(callRows, ",") {
		t.Errorf("usersownedswitch.Observe is called from %v, want %v (one call each)", found.calls, callRows)
	}
}
