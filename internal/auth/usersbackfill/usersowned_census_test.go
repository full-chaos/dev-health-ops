package usersbackfill

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// usersOwnedScanDirs are the dho verb trees of CHAOS-13382: this package and the dho binary.
var usersOwnedScanDirs = []string{"internal/auth/usersbackfill", "cmd/dho"}

// minUsersOwnedScanned guards against a scan that read (nearly) nothing and so passed vacuously.
const minUsersOwnedScanned = 13

// usersOwnedWarnCallers are the only functions that call the WARN helper, by file|func.
var usersOwnedWarnCallers = []string{"internal/auth/usersbackfill/command.go|checkUsersOwned"}

type usersOwnedScan struct {
	files       map[string]int
	readers     []string
	warnCallers []string
}

func scanUsersOwned(t *testing.T, root string) usersOwnedScan {
	t.Helper()
	scan := usersOwnedScan{files: map[string]int{}}
	for _, dir := range usersOwnedScanDirs {
		entries, err := os.ReadDir(filepath.Join(root, dir))
		if err != nil {
			t.Fatalf("scan %s: %v", dir, err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			rel := dir + "/" + name
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, filepath.Join(root, dir, name), nil, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", rel, err)
			}
			scan.files[dir]++
			at := func(node ast.Node) string { return rel + ":" + strconv.Itoa(fset.Position(node.Pos()).Line) }
			for _, decl := range file.Decls {
				fn := ""
				if f, ok := decl.(*ast.FuncDecl); ok {
					fn = f.Name.Name
				}
				ast.Inspect(decl, func(node ast.Node) bool {
					switch n := node.(type) {
					case *ast.BasicLit:
						if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && strings.Contains(value, "AUTH_USERS_OWNED") {
							scan.readers = append(scan.readers, at(n)+" literal")
						}
					case *ast.SelectorExpr:
						x, ok := n.X.(*ast.Ident)
						switch {
						case n.Sel.Name == "EnvUsersOwned" || (ok && x.Name == "usersowned" && n.Sel.Name == "Env"):
							scan.readers = append(scan.readers, at(n)+" "+n.Sel.Name)
						case ok && x.Name == "authconfig" && n.Sel.Name == "UsersOwnedFromLookup":
							scan.readers = append(scan.readers, at(n)+" UsersOwnedFromLookup")
						case ok && x.Name == "authconfig" && n.Sel.Name == "CheckUsersOwned":
							scan.warnCallers = append(scan.warnCallers, rel+"|"+fn)
						}
					}
					return true
				})
			}
		}
	}
	sort.Strings(scan.readers)
	sort.Strings(scan.warnCallers)
	return scan
}

// CHAOS-13382: in the dho verbs only the WARN helper (authconfig.CheckUsersOwned, called from checkUsersOwned) reads
// AUTH_USERS_OWNED: no other production code names the switch (a literal, authconfig.EnvUsersOwned, usersowned.Env) or
// reads it with authconfig.UsersOwnedFromLookup.
func TestOnlyTheWarnHelperReadsTheUsersSwitchInTheDhoVerbs(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	scan := scanUsersOwned(t, root)
	total := 0
	for _, dir := range usersOwnedScanDirs {
		if scan.files[dir] == 0 {
			t.Fatalf("scanned no production file under %s: the census would pass vacuously", dir)
		}
		total += scan.files[dir]
	}
	if total < minUsersOwnedScanned {
		t.Fatalf("scanned %d production files under %v, want at least %d: the census would pass vacuously", total, usersOwnedScanDirs, minUsersOwnedScanned)
	}
	for _, reader := range scan.readers {
		t.Errorf("%s: names or reads AUTH_USERS_OWNED outside the WARN helper; read it through checkUsersOwned", reader)
	}
	if strings.Join(scan.warnCallers, ",") != strings.Join(usersOwnedWarnCallers, ",") {
		t.Errorf("authconfig.CheckUsersOwned is called from %v, want only %v", scan.warnCallers, usersOwnedWarnCallers)
	}
}
