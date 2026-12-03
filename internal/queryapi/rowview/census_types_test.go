package rowview

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"golang.org/x/tools/go/packages"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const rowviewPackagePath = "github.com/full-chaos/dev-health-ops/internal/queryapi/rowview"

// censusHelpers are the helper funcs whose uses the census binds, by class: a predicate helper takes the org or scope
// view, a team helper takes the team view, a set helper takes the team-set view.
var censusHelpers = map[string]string{
	"OrgPredicate":        "predicate",
	"ScopePredicate":      "predicate",
	"TeamSource":          "team",
	"TeamPick":            "team",
	"ServedTeamSource":    "team",
	"ServedTeamPick":      "team",
	"ServedTeamSetSource": "set",
	"ServedTeamSetPick":   "set",
	"TeamSetSource":       "set",
}

// helperSite is one use of a helper func in a non-test file.
type helperSite struct {
	file, decl, object, table string
	offset                    int
	label                     string
}

// helperSites type-checks the packages of the module at dir that import the package at pkgPath, in the default build
// and in the integration build, and returns every use of a func of censusHelpers (types.Info.Uses) in a non-test
// file of those packages: a call, through any import name, and a use that is not a call (a func value stored or
// passed). The label of a site is "file:declaration:object:table#n": table is the constant first argument of a call
// ("?" when it is not constant, "value" for a use that is not a call); n counts the sites of the same
// file:declaration:object:table in source order. Not checked: _test.go files, build tags other than the default and
// integration, nested modules, reflection.
func helperSites(dir, pkgPath string) ([]helperSite, error) {
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	var sites []helperSite
	seen := map[string]bool{}
	for _, flags := range [][]string{nil, {"-tags=integration"}} {
		env := append(os.Environ(), "GOWORK=off")
		listed, err := packages.Load(&packages.Config{
			Mode: packages.NeedName | packages.NeedImports, Dir: dir, Env: env, BuildFlags: flags,
		}, "./...")
		if err != nil {
			return nil, err
		}
		var patterns []string
		for _, pkg := range listed {
			if _, imports := pkg.Imports[pkgPath]; imports && pkg.PkgPath != pkgPath {
				patterns = append(patterns, pkg.PkgPath)
			}
		}
		if len(patterns) == 0 {
			continue
		}
		typed, err := packages.Load(&packages.Config{
			Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedImports,
			Dir:  dir, Env: env, BuildFlags: flags,
		}, patterns...)
		if err != nil {
			return nil, err
		}
		for _, pkg := range typed {
			if len(pkg.Errors) > 0 {
				return nil, fmt.Errorf("%s: %v", pkg.PkgPath, pkg.Errors[0])
			}
			for _, file := range pkg.Syntax {
				pos := pkg.Fset.Position(file.Pos())
				rel, err := filepath.Rel(dir, pos.Filename)
				if err != nil {
					return nil, err
				}
				rel = filepath.ToSlash(rel)
				for _, decl := range file.Decls {
					calls := map[*ast.Ident]*ast.CallExpr{}
					ast.Inspect(decl, func(n ast.Node) bool {
						if call, ok := n.(*ast.CallExpr); ok {
							switch f := ast.Unparen(call.Fun).(type) {
							case *ast.Ident:
								calls[f] = call
							case *ast.SelectorExpr:
								calls[f.Sel] = call
							}
						}
						return true
					})
					ast.Inspect(decl, func(n ast.Node) bool {
						id, ok := n.(*ast.Ident)
						if !ok {
							return true
						}
						fn, ok := pkg.TypesInfo.Uses[id].(*types.Func)
						if !ok || fn.Pkg() == nil || fn.Pkg().Path() != pkgPath || censusHelpers[fn.Name()] == "" {
							return true
						}
						at := fmt.Sprintf("%s:%d", rel, pkg.Fset.Position(id.Pos()).Offset)
						if seen[at] {
							return true
						}
						seen[at] = true
						table := "value"
						if call := calls[id]; call != nil {
							table = "?"
							if len(call.Args) > 0 {
								if value := pkg.TypesInfo.Types[call.Args[0]].Value; value != nil && value.Kind() == constant.String {
									table = constant.StringVal(value)
								}
							}
						}
						sites = append(sites, helperSite{
							file: rel, decl: declName(decl, id), object: fn.Name(), table: table,
							offset: pkg.Fset.Position(id.Pos()).Offset,
						})
						return true
					})
				}
			}
		}
	}
	sort.Slice(sites, func(i, j int) bool {
		if sites[i].file != sites[j].file {
			return sites[i].file < sites[j].file
		}
		return sites[i].offset < sites[j].offset
	})
	counts := map[string]int{}
	for i := range sites {
		key := strings.Join([]string{sites[i].file, sites[i].decl, sites[i].object, sites[i].table}, ":")
		counts[key]++
		sites[i].label = fmt.Sprintf("%s#%d", key, counts[key])
	}
	return sites, nil
}

func declName(decl ast.Decl, node ast.Node) string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Recv != nil && len(d.Recv.List) == 1 {
			return receiverName(d.Recv.List[0].Type) + "." + d.Name.Name
		}
		return d.Name.Name
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			if vs, ok := spec.(*ast.ValueSpec); ok && vs.Pos() <= node.Pos() && node.End() <= vs.End() {
				names := make([]string, len(vs.Names))
				for i, name := range vs.Names {
					names[i] = name.Name
				}
				return strings.Join(names, ",")
			}
		}
	}
	return "?"
}

func receiverName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.ParenExpr:
		return receiverName(x.X)
	case *ast.StarExpr:
		return receiverName(x.X)
	case *ast.Ident:
		return x.Name
	case *ast.IndexExpr:
		return receiverName(x.X)
	case *ast.IndexListExpr:
		return receiverName(x.X)
	}
	return "?"
}

// checkHelperSites returns one line per site without its own label and per label without a site.
func checkHelperSites(sites []helperSite, labelled []string) []string {
	have := map[string]bool{}
	var problems []string
	for _, label := range labelled {
		if have[label] {
			problems = append(problems, label+" is labelled twice")
		}
		have[label] = true
	}
	found := map[string]bool{}
	for _, site := range sites {
		found[site.label] = true
		if !have[site.label] {
			problems = append(problems, site.label+" is a use of a rowview helper with no label: label the site in helperSiteLabels")
		}
	}
	for label := range have {
		if !found[label] {
			problems = append(problems, label+" is labelled and no use of a rowview helper has that label any more: remove it")
		}
	}
	sort.Strings(problems)
	return problems
}

func TestCheckHelperSitesRefusesADuplicateLabel(t *testing.T) {
	sites := []helperSite{{label: "a/a.go:Query:TeamSource:table_one#1"}}
	problems := checkHelperSites(sites, []string{"a/a.go:Query:TeamSource:table_one#1", "a/a.go:Query:TeamSource:table_one#1"})
	want := []string{"a/a.go:Query:TeamSource:table_one#1 is labelled twice"}
	if !reflect.DeepEqual(problems, want) {
		t.Fatalf("problems = %q, want %q", problems, want)
	}
}

var (
	repoSitesOnce sync.Once
	repoSites     []helperSite
	repoSitesErr  error
)

func repoHelperSites(t *testing.T) []helperSite {
	t.Helper()
	repoSitesOnce.Do(func() {
		root, err := moduleroot.Root()
		if err != nil {
			repoSitesErr = err
			return
		}
		repoSites, repoSitesErr = helperSites(root, rowviewPackagePath)
	})
	if repoSitesErr != nil {
		t.Fatal(repoSitesErr)
	}
	return repoSites
}

// Every use of a rowview helper in the module, found through go/types, has its own label; a stale label fails.
func TestHelperSitesAreLabelled(t *testing.T) {
	sites := repoHelperSites(t)
	if len(sites) < 50 {
		t.Fatalf("the census found %d sites: it read too little", len(sites))
	}
	for _, problem := range checkHelperSites(sites, helperSiteLabels) {
		t.Error(problem)
	}
}

func copyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		target := filepath.Join(to, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, body, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func fixtureSites(t *testing.T, name string) []helperSite {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module example.com/fix\n\ngo 1.24\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	copyTree(t, filepath.Join("testdata", "census", "stub"), root)
	copyTree(t, filepath.Join("testdata", "census", name), root)
	sites, err := helperSites(root, "example.com/fix/rowview")
	if err != nil {
		t.Fatal(err)
	}
	return sites
}

// The fixtures under testdata/census are small modules with a stub rowview package. Each bypass form of the text
// census (a renamed import, a func value, a second read in a labelled file) is a site here and a problem when it has
// no label; a stale label is a problem; a name that is not the helper (a shadowed name, a comment, a string, a
// _test.go file) is no site.
func TestHelperSiteCensusBindsGoTypes(t *testing.T) {
	cases := []struct {
		name         string
		labelled     []string
		wantSites    []string
		wantProblems []string
	}{
		{"renamed-import", nil,
			[]string{"a/a.go:Query:TeamSource:table_one#1"},
			[]string{"a/a.go:Query:TeamSource:table_one#1 is a use of a rowview helper with no label: label the site in helperSiteLabels"}},
		{"renamed-import", []string{"a/a.go:Query:TeamSource:table_one#1"},
			[]string{"a/a.go:Query:TeamSource:table_one#1"}, nil},
		{"func-value", nil,
			[]string{"a/a.go:Query:OrgPredicate:value#1"},
			[]string{"a/a.go:Query:OrgPredicate:value#1 is a use of a rowview helper with no label: label the site in helperSiteLabels"}},
		{"second-read", []string{"a/a.go:Query:TeamSource:table_one#1"},
			[]string{"a/a.go:Query:TeamSource:table_one#1", "a/a.go:Query:TeamSource:table_one#2"},
			[]string{"a/a.go:Query:TeamSource:table_one#2 is a use of a rowview helper with no label: label the site in helperSiteLabels"}},
		{"second-read", []string{"a/a.go:Query:TeamSource:table_one#1", "a/a.go:Query:TeamSource:table_one#2"},
			[]string{"a/a.go:Query:TeamSource:table_one#1", "a/a.go:Query:TeamSource:table_one#2"}, nil},
		{"dot-import", []string{"a/a.go:Query:OrgPredicate:table_one#1", "a/a.go:Query:OrgPredicate:table_one#2"},
			[]string{"a/a.go:Query:OrgPredicate:table_one#1"},
			[]string{"a/a.go:Query:OrgPredicate:table_one#2 is labelled and no use of a rowview helper has that label any more: remove it"}},
		{"shadowed-name", []string{"a/a.go:Real:OrgPredicate:table_one#1"},
			[]string{"a/a.go:Real:OrgPredicate:table_one#1"}, nil},
		{"constant-table", []string{"a/a.go:Query:TeamPick:table_one#1", "a/a.go:Query:TeamPick:?#1"},
			[]string{"a/a.go:Query:TeamPick:table_one#1", "a/a.go:Query:TeamPick:?#1"}, nil},
		{"text-only", nil, nil, nil},
		{"tag-and-test", []string{"a/a.go:Tagged:ServedTeamSetSource:table_one#1"},
			[]string{"a/a.go:Tagged:ServedTeamSetSource:table_one#1"}, nil},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s/%d labels", c.name, len(c.labelled)), func(t *testing.T) {
			sites := fixtureSites(t, c.name)
			var got []string
			for _, site := range sites {
				got = append(got, site.label)
			}
			if !reflect.DeepEqual(got, c.wantSites) {
				t.Fatalf("sites = %q, want %q", got, c.wantSites)
			}
			if problems := checkHelperSites(sites, c.labelled); !reflect.DeepEqual(problems, c.wantProblems) {
				t.Fatalf("problems = %q, want %q", problems, c.wantProblems)
			}
		})
	}
}
