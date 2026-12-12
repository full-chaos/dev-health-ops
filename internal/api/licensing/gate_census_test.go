package licensing

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const modulePath = "github.com/full-chaos/dev-health-ops"

const licensingDir = "internal/api/licensing"

const adminDir = "internal/apiservice/admin"

const ssoDir = "internal/api/sso"

// The feature-key gate census: a function that names a registry feature key (a literal or a package-level const holding
// one) must call a licensing gate before its first store call, or be a listed row.

var versioned = regexp.MustCompile("^v[0-9]+$")

var featureConstName = regexp.MustCompile("(?i)feature(key)?$")

var storeCallNames = []string{"Query", "QueryRow", "Exec", "Begin", "BeginTx", "SendBatch", "CopyFrom"}

type gateCensus struct {
	keys        map[string]bool
	dirs        []string
	consts      map[string]map[string]string
	problemList []string
	stats       map[string]int
	rel         string
	dir         string
	minFiles    int
	minUses     int
	minGated    int
	uses        int
	gated       int
}

func newGateCensus(root string, dirs []string, keys map[string]bool) (*gateCensus, error) {
	c := &gateCensus{keys: keys, dirs: dirs, consts: map[string]map[string]string{}, stats: map[string]int{}}
	fset := token.NewFileSet()
	for _, dir := range dirs {
		walk := func(full string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			file, perr := parser.ParseFile(fset, full, nil, parser.SkipObjectResolution)
			if perr != nil {
				return perr
			}
			relPath, rerr := filepath.Rel(root, full)
			if rerr != nil {
				return rerr
			}
			c.collect(filepath.ToSlash(relPath), file)
			return nil
		}
		if err := filepath.WalkDir(filepath.Join(root, filepath.FromSlash(dir)), walk); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// collect is pass 1: the package-level string consts and vars, by package dir.
func (c *gateCensus) collect(rel string, file *ast.File) {
	dir := path.Dir(rel)
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || (gen.Tok != token.CONST && gen.Tok != token.VAR) {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Names) != len(vs.Values) {
				continue
			}
			for i, name := range vs.Names {
				value, ok := stringLiteral(vs.Values[i])
				if !ok || name.Name == "_" {
					continue
				}
				if c.keys[value] {
					if c.consts[dir] == nil {
						c.consts[dir] = map[string]string{}
					}
					c.consts[dir][name.Name] = value
				} else if featureConstName.MatchString(name.Name) {
					c.problemList = append(c.problemList, fmt.Sprintf("%s: %s = %q is named like a feature key but is not a registry key", rel, name.Name, value))
				}
			}
		}
	}
}

func stringLiteral(e ast.Expr) (string, bool) {
	lit, ok := ast.Unparen(e).(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(lit.Value)
	return value, err == nil
}

// fileScope is what a gate call and a const reference resolve against: the file's package dir and its imports of
// packages of this module (local name to repo-relative dir).
type fileScope struct {
	dir      string
	imports  map[string]string
	packages map[string]bool
}

func newFileScope(dir string, f *ast.File) fileScope {
	scope := fileScope{dir: dir, imports: map[string]string{}, packages: map[string]bool{}}
	for _, spec := range f.Imports {
		got, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		name := path.Base(got)
		if versioned.MatchString(name) {
			name = path.Base(path.Dir(got))
		}
		if spec.Name != nil {
			name = spec.Name.Name
		}
		scope.packages[name] = true
		if strings.HasPrefix(got, modulePath+"/") {
			scope.imports[name] = strings.TrimPrefix(got, modulePath+"/")
		}
	}
	return scope
}

// gateFamily names the gate family of a call, "" when the call is no gate. The eight families: the licensing calls
// OrgHasFeature, ProcessHasFeature, LoadState/Decide, FeatureFlagState, a three-argument .Decide(ctx, org, key) on a
// store, and the wrappers over them: the admin requireFeature and gatedOrg and the sso gate.
func gateFamily(scope fileScope, call *ast.CallExpr) string {
	switch fun := ast.Unparen(call.Fun).(type) {
	case *ast.Ident:
		if scope.dir == licensingDir {
			return licensingGate(fun.Name)
		}
	case *ast.SelectorExpr:
		if x, ok := ast.Unparen(fun.X).(*ast.Ident); ok && scope.imports[x.Name] == licensingDir {
			return licensingGate(fun.Sel.Name)
		}
		switch {
		case fun.Sel.Name == "Decide" && len(call.Args) == 3:
			return "Store.Decide"
		case scope.dir == adminDir && fun.Sel.Name == "requireFeature":
			return "admin requireFeature"
		case scope.dir == adminDir && fun.Sel.Name == "gatedOrg":
			return "admin gatedOrg"
		case scope.dir == ssoDir && fun.Sel.Name == "gate":
			return "sso gate"
		}
	}
	return ""
}

func licensingGate(name string) string {
	switch name {
	case "OrgHasFeature", "ProcessHasFeature", "FeatureFlagState":
		return name
	case "LoadState", "Decide":
		return "LoadState/Decide"
	}
	return ""
}

// declaredNames is every name the function declares: its receiver, parameters and results, and the names of := and var
// declarations, range and type-switch variables and local types, closures included. A receiver named like an import
// but declared here is a value, not the package.
func declaredNames(root ast.Node) map[string]bool {
	names := map[string]bool{}
	fields := func(list *ast.FieldList) {
		if list == nil {
			return
		}
		for _, field := range list.List {
			for _, name := range field.Names {
				names[name.Name] = true
			}
		}
	}
	define := func(e ast.Expr) {
		if id, ok := e.(*ast.Ident); ok {
			names[id.Name] = true
		}
	}
	ast.Inspect(root, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncDecl:
			fields(x.Recv)
			fields(x.Type.Params)
			fields(x.Type.Results)
		case *ast.FuncLit:
			fields(x.Type.Params)
			fields(x.Type.Results)
		case *ast.AssignStmt:
			if x.Tok == token.DEFINE {
				for _, lhs := range x.Lhs {
					define(lhs)
				}
			}
		case *ast.RangeStmt:
			if x.Tok == token.DEFINE {
				define(x.Key)
				define(x.Value)
			}
		case *ast.ValueSpec:
			for _, name := range x.Names {
				names[name.Name] = true
			}
		case *ast.TypeSpec:
			names[x.Name.Name] = true
		}
		return true
	})
	return names
}

// isStoreRef is a selector named in storeCallNames, called or held as a value (q := db.Query); one qualified by an
// imported package name (httpapi.Query) is not one unless the function declares that name. A dot import is not
// resolved.
func isStoreRef(scope fileScope, declared map[string]bool, sel *ast.SelectorExpr) bool {
	if !slices.Contains(storeCallNames, sel.Sel.Name) {
		return false
	}
	if recv, ok := ast.Unparen(sel.X).(*ast.Ident); ok && scope.packages[recv.Name] && !declared[recv.Name] {
		return false
	}
	return true
}

func isFeatureLabelKey(e ast.Expr) bool {
	value, ok := stringLiteral(e)
	return ok && value == "feature"
}

// useClass is "gate:<family>" for an argument of a gate call, "label" for the value of a "feature" pair (a call argument
// pair or a map/composite key) and "use" for anything else.
func (c *gateCensus) useClass(scope fileScope, use ast.Node, parent ast.Node) string {
	switch p := parent.(type) {
	case *ast.CallExpr:
		for i, arg := range p.Args {
			if arg != use {
				continue
			}
			if family := gateFamily(scope, p); family != "" {
				return "gate:" + family
			}
			if i > 0 && isFeatureLabelKey(p.Args[i-1]) {
				return "label"
			}
		}
	case *ast.KeyValueExpr:
		if p.Value == use && isFeatureLabelKey(p.Key) {
			return "label"
		}
	}
	return "use"
}

// resolve is the registry key a node names: a string literal in the key set that is a direct call argument, or a
// reference to a pass-1 const wherever it stands.
func (c *gateCensus) resolve(scope fileScope, n ast.Node, use ast.Node, parent ast.Node) (string, bool) {
	switch x := n.(type) {
	case *ast.BasicLit:
		call, isArg := parent.(*ast.CallExpr)
		if !isArg || !slices.ContainsFunc(call.Args, func(arg ast.Expr) bool { return arg == use }) {
			return "", false
		}
		value, ok := stringLiteral(x)
		return value, ok && c.keys[value]
	case *ast.SelectorExpr:
		if pkg, ok := ast.Unparen(x.X).(*ast.Ident); ok {
			if dir, imported := scope.imports[pkg.Name]; imported {
				value, found := c.consts[dir][x.Sel.Name]
				return value, found
			}
		}
	case *ast.Ident:
		if declaresName(x, parent) {
			return "", false
		}
		value, found := c.consts[scope.dir][x.Name]
		return value, found
	}
	return "", false
}

// declaresName is true for an identifier that is the Sel of a selector or a declared name, not a reference.
func declaresName(id *ast.Ident, parent ast.Node) bool {
	switch p := parent.(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.ValueSpec:
		return slices.Contains(p.Names, id)
	case *ast.Field:
		return slices.Contains(p.Names, id)
	case *ast.FuncDecl:
		return p.Name == id
	}
	return false
}

// enter runs before each file is parsed (astcensus.Scan walks one file at a time), so match knows its file path.
func (c *gateCensus) enter(rel string) bool {
	c.rel = rel
	c.dir = path.Dir(rel)
	return false
}

func (c *gateCensus) rule() astcensus.Rule {
	return astcensus.Rule{Dirs: c.dirs, Skip: c.enter, MinFiles: c.minFiles, Match: c.match}
}

func (c *gateCensus) match(f *ast.File, stack []ast.Node) []string {
	switch top := stack[len(stack)-1].(type) {
	case *ast.FuncDecl:
		return c.analyze(f, top, astcensus.FuncName(top))
	case *ast.GenDecl:
		if len(stack) == 2 && (top.Tok == token.VAR || top.Tok == token.CONST) {
			return c.analyze(f, top, "<decl>")
		}
	}
	return nil
}

func (c *gateCensus) analyze(f *ast.File, root ast.Node, fn string) []string {
	scope := newFileScope(c.dir, f)
	declared := declaredNames(root)
	var uses, gateArgs []string
	var gates, stores, gateArgPos []token.Pos
	var stack []ast.Node
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		use, parent := n, ast.Node(nil)
		for i := len(stack) - 2; i >= 0; i-- {
			if paren, ok := stack[i].(*ast.ParenExpr); ok {
				use = paren
				continue
			}
			parent = stack[i]
			break
		}
		if call, ok := n.(*ast.CallExpr); ok {
			if family := gateFamily(scope, call); family != "" {
				gates = append(gates, call.Pos())
				for _, arg := range call.Args {
					if value, ok := stringLiteral(arg); ok && !c.keys[value] {
						c.problemList = append(c.problemList, fmt.Sprintf("%s %s: %s call passes %q, which is not a registry key", c.rel, fn, family, value))
					}
				}
			}
		}
		if sel, ok := n.(*ast.SelectorExpr); ok && isStoreRef(scope, declared, sel) {
			stores = append(stores, sel.Pos())
		}
		key, ok := c.resolve(scope, n, use, parent)
		if !ok {
			return true
		}
		class := c.useClass(scope, use, parent)
		c.stats[astcensus.Key(c.rel, fn, class+":"+key)]++
		switch {
		case class == "use":
			uses = append(uses, key)
		case strings.HasPrefix(class, "gate:"):
			gateArgs = append(gateArgs, class+":"+key)
			gateArgPos = append(gateArgPos, parent.Pos())
		}
		return true
	})
	if len(uses) == 0 && len(gateArgs) == 0 {
		return nil
	}
	c.uses += len(uses)
	firstStore := token.Pos(0)
	for _, pos := range stores {
		if firstStore == 0 || pos < firstStore {
			firstStore = pos
		}
	}
	out := gateArgs
	for i, pos := range gateArgPos {
		if firstStore != 0 && pos > firstStore {
			out = append(out, "order:"+strings.TrimPrefix(gateArgs[i], "gate:"))
		}
	}
	for _, pos := range gates {
		if firstStore == 0 || pos < firstStore {
			if len(uses) > 0 {
				c.gated++
			}
			return out
		}
	}
	return append(out, uses...)
}

// problems scans root and lists every census problem: rows that differ from the sites, registry findings and a
// vacuous walk.
func (c *gateCensus) problems(root string, rows map[string]astcensus.Row) ([]string, error) {
	c.uses, c.gated = 0, 0
	out, err := astcensus.CheckProblems(root, c.rule(), rows)
	if err != nil {
		return nil, err
	}
	out = append(out, c.problemList...)
	if c.uses < c.minUses {
		out = append(out, fmt.Sprintf("found %d feature key uses, want at least %d: the census would pass vacuously", c.uses, c.minUses))
	}
	if c.gated < c.minGated {
		out = append(out, fmt.Sprintf("found %d gated functions, want at least %d: the census would pass vacuously", c.gated, c.minGated))
	}
	sort.Strings(out)
	return out, nil
}

// siteLines is every classified use (gate-arg, label and use) by file, function, class and key, for the verbose log.
func (c *gateCensus) siteLines() []string {
	out := make([]string, 0, len(c.stats))
	for key, n := range c.stats {
		out = append(out, fmt.Sprintf("%s %d", key, n))
	}
	sort.Strings(out)
	return out
}

const licensingImport = modulePath + "/" + licensingDir

func registryKeys() map[string]bool {
	keys := map[string]bool{}
	for _, feature := range standardFeatures {
		keys[feature.key] = true
	}
	for _, key := range EntitlementDecisionKeys() {
		keys[key] = true
	}
	return keys
}

func plantKeys() map[string]bool {
	return map[string]bool{"plant_alpha": true, "plant_beta": true}
}

func plantProblems(t *testing.T, files map[string]string, rows map[string]astcensus.Row) []string {
	t.Helper()
	root := t.TempDir()
	for rel, src := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	census, err := newGateCensus(root, []string{"internal"}, plantKeys())
	if err != nil {
		t.Fatal(err)
	}
	problems, err := census.problems(root, rows)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func wantProblems(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("problems = %q, want %d naming %q", got, len(want), want)
	}
	for _, w := range want {
		found := false
		for _, g := range got {
			found = found || strings.Contains(g, w)
		}
		if !found {
			t.Errorf("problems = %q, none names %q", got, w)
		}
	}
}

const plantHeader = "package x\n\nimport \"" + licensingImport + "\"\n\nconst plantFeature = \"plant_alpha\"\n\n"

func TestGateCensusPlantsAreSeen(t *testing.T) {
	t.Run("a handler with a store call before or without the gate is a finding and a gated twin is not", func(t *testing.T) {
		src := plantHeader +
			"func Ungated(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", plantFeature)\n}\n\n" +
			"func StoreFirst(ctx Ctx, db DB, org string) {\n\tdb.Query(ctx, \"select\", plantFeature)\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n}\n\n" +
			"func GatedTwin(ctx Ctx, db DB, org string) {\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n\tdb.Query(ctx, \"select\", plantFeature)\n}\n"
		gateRow := astcensus.Row{Count: 1, Why: "the gate call"}
		rows := map[string]astcensus.Row{
			astcensus.Key("internal/x/x.go", "StoreFirst", "gate:OrgHasFeature:plant_alpha"): gateRow,
			astcensus.Key("internal/x/x.go", "GatedTwin", "gate:OrgHasFeature:plant_alpha"):  gateRow,
		}
		got := plantProblems(t, map[string]string{"internal/x/x.go": src}, rows)
		wantProblems(t, got,
			astcensus.Key("internal/x/x.go", "Ungated", "plant_alpha")+": found 1, no row",
			astcensus.Key("internal/x/x.go", "StoreFirst", "plant_alpha")+": found 1, no row",
			astcensus.Key("internal/x/x.go", "StoreFirst", "order:OrgHasFeature:plant_alpha")+": found 1, no row")
	})
	t.Run("a const named like a feature key with a non-registry value and a gate literal outside the registry are findings", func(t *testing.T) {
		src := "package x\n\nimport \"" + licensingImport + "\"\n\nconst fooFeature = \"not_a_feature\"\n\n" +
			"func Gate(ctx Ctx, db DB, org string) {\n\tlicensing.OrgHasFeature(ctx, db, org, \"plant_unknown\")\n}\n"
		got := plantProblems(t, map[string]string{"internal/x/x.go": src}, nil)
		wantProblems(t, got, "fooFeature = \"not_a_feature\"", "passes \"plant_unknown\"")
	})
	t.Run("a label-only use is no site and a non-label use in the same function is", func(t *testing.T) {
		src := plantHeader +
			"func LabelOnly(ctx Ctx, db DB, detail D, logger L) {\n\tdb.Exec(ctx, \"update\")\n\tdetail.Set(\"feature\", plantFeature)\n" +
			"\tslog.Info(\"refused\", \"feature\", plantFeature)\n\tslog.String(\"feature\", \"plant_beta\")\n" +
			"\t_ = map[string]any{\"feature\": plantFeature}\n\tlogger.With(\"feature\", plantFeature)\n}\n\n" +
			"func LabelPlusUse(ctx Ctx, db DB, detail D) {\n\tdetail.Set(\"feature\", plantFeature)\n\tdb.Exec(ctx, \"update\", plantFeature)\n}\n\n" +
			"func OtherKey(ctx Ctx, db DB, detail D) {\n\tdb.Exec(ctx, \"update\")\n\tdetail.Set(\"other\", plantFeature)\n}\n"
		got := plantProblems(t, map[string]string{"internal/x/x.go": src}, nil)
		wantProblems(t, got,
			astcensus.Key("internal/x/x.go", "LabelPlusUse", "plant_alpha")+": found 1, no row",
			astcensus.Key("internal/x/x.go", "OtherKey", "plant_alpha")+": found 1, no row")
	})
	t.Run("a row that matches nothing is a finding and a row that covers a site is not", func(t *testing.T) {
		src := plantHeader + "func Ungated(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", plantFeature)\n}\n"
		files := map[string]string{"internal/x/x.go": src}
		covered := astcensus.Key("internal/x/x.go", "Ungated", "plant_alpha")
		nowhere := astcensus.Key("internal/x/x.go", "Nowhere", "plant_alpha")
		got := plantProblems(t, files, map[string]astcensus.Row{covered: {Count: 1, Why: "plant"}})
		wantProblems(t, got)
		got = plantProblems(t, files, map[string]astcensus.Row{covered: {Count: 1, Why: "plant"}, nowhere: {Count: 1, Why: "plant"}})
		wantProblems(t, got, nowhere+": row (plant) matches no site")
	})
	t.Run("a const of another package, a package var table and an aliased import are resolved", func(t *testing.T) {
		files := map[string]string{}
		files["internal/feat/feat.go"] = "package feat\n\nconst Alpha = \"plant_alpha\"\n"
		files["internal/y/y.go"] = "package y\n\nimport \"" + modulePath + "/internal/feat\"\n\nfunc Use(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", feat.Alpha)\n}\n"
		files["internal/z/z.go"] = "package z\n\nimport f \"" + modulePath + "/internal/feat\"\n\nvar table = []string{f.Alpha}\n\nfunc Use(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", f.Alpha)\n}\n"
		got := plantProblems(t, files, nil)
		wantProblems(t, got,
			astcensus.Key("internal/y/y.go", "Use", "plant_alpha")+": found 1, no row",
			astcensus.Key("internal/z/z.go", "Use", "plant_alpha")+": found 1, no row",
			astcensus.Key("internal/z/z.go", "<decl>", "plant_alpha")+": found 1, no row")
	})
	t.Run("a removed gate call fails its own function's row when another function shares the family and key", func(t *testing.T) {
		rel := "internal/x/x.go"
		gated := func(name string) string {
			return "func " + name + "(ctx Ctx, db DB, org string) {\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n}\n"
		}
		bare := func(name string) string {
			return "func " + name + "(ctx Ctx, db DB, org string) {\n}\n"
		}
		rowOf := func(fn string) string {
			return astcensus.Key(rel, fn, "gate:OrgHasFeature:plant_alpha")
		}
		rows := map[string]astcensus.Row{
			rowOf("First"):  {Count: 1, Why: "the gate call"},
			rowOf("Second"): {Count: 1, Why: "the gate call"},
		}
		intact := plantHeader + gated("First") + "\n" + gated("Second")
		wantProblems(t, plantProblems(t, map[string]string{rel: intact}, rows))
		removed := plantHeader + gated("First") + "\n" + bare("Second")
		got := plantProblems(t, map[string]string{rel: removed}, rows)
		wantProblems(t, got, rowOf("Second")+": row (the gate call) matches no site")
		if strings.Contains(strings.Join(got, "\n"), rowOf("First")) {
			t.Errorf("problems = %q, name the intact function's row", got)
		}
	})
	t.Run("a function whose only key occurrence is a gate argument is order-checked", func(t *testing.T) {
		rel := "internal/x/x.go"
		src := plantHeader +
			"func StoreFirst(ctx Ctx, db DB, org string) {\n\tdb.QueryRow(ctx, \"select\")\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n}\n\n" +
			"func GatedFirst(ctx Ctx, db DB, org string) {\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n\tdb.QueryRow(ctx, \"select\")\n}\n"
		gateRow := astcensus.Row{Count: 1, Why: "the gate call"}
		rows := map[string]astcensus.Row{
			astcensus.Key(rel, "StoreFirst", "gate:OrgHasFeature:plant_alpha"): gateRow,
			astcensus.Key(rel, "GatedFirst", "gate:OrgHasFeature:plant_alpha"): gateRow,
		}
		got := plantProblems(t, map[string]string{rel: src}, rows)
		wantProblems(t, got, astcensus.Key(rel, "StoreFirst", "order:OrgHasFeature:plant_alpha")+": found 1, no row")
	})
	t.Run("a package-qualified Query before the gate is no store call and a method Query is", func(t *testing.T) {
		rel := "internal/x/x.go"
		src := "package x\n\nimport (\n\t\"example.test/httpapi\"\n\t\"" + licensingImport + "\"\n)\n\nconst plantFeature = \"plant_alpha\"\n\n" +
			"func PkgQuery(ctx Ctx, db DB, org string, r R) {\n\thttpapi.Query(r)\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n}\n\n" +
			"func MethodQuery(ctx Ctx, db DB, org string, r R) {\n\tdb.Query(r)\n\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n}\n"
		gateRow := astcensus.Row{Count: 1, Why: "the gate call"}
		rows := map[string]astcensus.Row{
			astcensus.Key(rel, "PkgQuery", "gate:OrgHasFeature:plant_alpha"):    gateRow,
			astcensus.Key(rel, "MethodQuery", "gate:OrgHasFeature:plant_alpha"): gateRow,
		}
		got := plantProblems(t, map[string]string{rel: src}, rows)
		wantProblems(t, got, astcensus.Key(rel, "MethodQuery", "order:OrgHasFeature:plant_alpha")+": found 1, no row")
	})
	t.Run("a keyed gate after a store call between two gates is a finding and a twin with both gates first is not", func(t *testing.T) {
		rel := adminDir + "/x.go"
		src := plantHeader +
			"func Between(ctx Ctx, w W, db DB, h H, org string) {\n\tlicensing.ProcessHasFeature(plantFeature)\n\tdb.Query(ctx, \"select\")\n\th.requireFeature(ctx, w, plantFeature, org)\n}\n\n" +
			"func BothFirst(ctx Ctx, w W, db DB, h H, org string) {\n\tlicensing.ProcessHasFeature(plantFeature)\n\th.requireFeature(ctx, w, plantFeature, org)\n\tdb.Query(ctx, \"select\")\n}\n"
		gateRow := astcensus.Row{Count: 1, Why: "the gate call"}
		rows := map[string]astcensus.Row{}
		for _, fn := range []string{"Between", "BothFirst"} {
			rows[astcensus.Key(rel, fn, "gate:ProcessHasFeature:plant_alpha")] = gateRow
			rows[astcensus.Key(rel, fn, "gate:admin requireFeature:plant_alpha")] = gateRow
		}
		got := plantProblems(t, map[string]string{rel: src}, rows)
		wantProblems(t, got, astcensus.Key(rel, "Between", "order:admin requireFeature:plant_alpha")+": found 1, no row")
	})
	t.Run("a local named like an import is a store receiver and the imported package is not", func(t *testing.T) {
		rel := "internal/x/x.go"
		src := "package x\n\nimport (\n\t\"example.test/db\"\n\t\"" + licensingImport + "\"\n)\n\nconst plantFeature = \"plant_alpha\"\n\n" +
			"func LocalDB(ctx Ctx, pool DB, org string) {\n\tdb := pool\n\tdb.Query(ctx, \"select\")\n\tlicensing.OrgHasFeature(ctx, pool, org, plantFeature)\n}\n\n" +
			"func PkgDB(ctx Ctx, pool DB, org string, r R) {\n\tdb.Query(r)\n\tlicensing.OrgHasFeature(ctx, pool, org, plantFeature)\n}\n"
		gateRow := astcensus.Row{Count: 1, Why: "the gate call"}
		rows := map[string]astcensus.Row{
			astcensus.Key(rel, "LocalDB", "gate:OrgHasFeature:plant_alpha"): gateRow,
			astcensus.Key(rel, "PkgDB", "gate:OrgHasFeature:plant_alpha"):   gateRow,
		}
		got := plantProblems(t, map[string]string{rel: src}, rows)
		wantProblems(t, got, astcensus.Key(rel, "LocalDB", "order:OrgHasFeature:plant_alpha")+": found 1, no row")
	})
	t.Run("a walk under its floors is a finding", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "internal", "x"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "internal", "x", "x.go"), []byte("package x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		census, err := newGateCensus(root, []string{"internal"}, plantKeys())
		if err != nil {
			t.Fatal(err)
		}
		census.minFiles, census.minUses, census.minGated = 5, 3, 2
		got, err := census.problems(root, nil)
		if err != nil {
			t.Fatal(err)
		}
		wantProblems(t, got, "scanned 1 files, want at least 5", "found 0 feature key uses, want at least 3", "found 0 gated functions, want at least 2")
	})
}

type plantFamily struct {
	name string
	dir  string
	gate string
	kind string
}

var plantFamilies = []plantFamily{
	{name: "OrgHasFeature", dir: "internal/x", gate: "licensing.OrgHasFeature(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
	{name: "OrgHasFeature unqualified in the licensing package", dir: licensingDir, gate: "OrgHasFeature(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
	{name: "ProcessHasFeature", dir: "internal/x", gate: "licensing.ProcessHasFeature(plantFeature)", kind: "gate:ProcessHasFeature:plant_alpha"},
	{name: "LoadState/Decide: Decide", dir: "internal/x", gate: "licensing.Decide(plantFeature, state)", kind: "gate:LoadState/Decide:plant_alpha"},
	{name: "LoadState/Decide: LoadState", dir: "internal/x", gate: "licensing.LoadState(ctx, db, org, plantFeature, now)", kind: "gate:LoadState/Decide:plant_alpha"},
	{name: "Store.Decide", dir: "internal/x", gate: "store.Decide(ctx, org, plantFeature)", kind: "gate:Store.Decide:plant_alpha"},
	{name: "FeatureFlagState", dir: "internal/x", gate: "licensing.FeatureFlagState(ctx, db, org, plantFeature, tier, now)", kind: "gate:FeatureFlagState:plant_alpha"},
	{name: "admin requireFeature", dir: adminDir, gate: "h.requireFeature(ctx, w, plantFeature, org)", kind: "gate:admin requireFeature:plant_alpha"},
	{name: "admin gatedOrg", dir: adminDir, gate: "h.gatedOrg(ctx, w, plantFeature, errs)", kind: "gate:admin gatedOrg:plant_alpha"},
	{name: "sso gate", dir: ssoDir, gate: "h.gate(validate)", kind: ""},
}

func plantFamilySource(gate string) string {
	return plantHeader + "func Plant(ctx Ctx, db DB, h H) {\n" + gate + "\tdb.Query(ctx, \"select\", plantFeature)\n}\n"
}

func TestGateCensusEveryFamilyCountsAsAGate(t *testing.T) {
	for _, family := range plantFamilies {
		t.Run(family.name, func(t *testing.T) {
			rel := family.dir + "/x.go"
			withGate := plantFamilySource("\t" + family.gate + "\n")
			rows := map[string]astcensus.Row{}
			if family.kind != "" {
				rows[astcensus.Key(rel, "Plant", family.kind)] = astcensus.Row{Count: 1, Why: "the gate call"}
			}
			gated := plantProblems(t, map[string]string{rel: withGate}, rows)
			wantProblems(t, gated)
			ungated := plantProblems(t, map[string]string{rel: plantFamilySource("")}, nil)
			wantProblems(t, ungated, astcensus.Key(rel, "Plant", "plant_alpha")+": found 1, no row")
		})
	}
	for _, family := range plantFamilies {
		if family.dir == "internal/x" || family.dir == licensingDir {
			continue
		}
		t.Run(family.name+" outside its package is no gate", func(t *testing.T) {
			rel := "internal/x/x.go"
			withGate := plantFamilySource("\t" + family.gate + "\n")
			got := plantProblems(t, map[string]string{rel: withGate}, nil)
			wantProblems(t, got, astcensus.Key(rel, "Plant", "plant_alpha")+": found")
		})
	}
}

const gatedHandler = "func Handler(ctx Ctx, w W, h H, org string) {\n\tif !h.requireFeature(ctx, w, plantFeature, org) {\n\t\treturn\n\t}\n}\n"

func TestGateCensusPinsTheGateCalls(t *testing.T) {
	rel := adminDir + "/x.go"
	gateKey := astcensus.Key(rel, "Handler", "gate:admin requireFeature:plant_alpha")
	pinned := map[string]astcensus.Row{gateKey: {Count: 1, Why: "the gate call"}}
	t.Run("a gate call with its row is green", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plantHeader + gatedHandler}, pinned)
		wantProblems(t, got)
	})
	t.Run("a gate call with no row is a finding", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plantHeader + gatedHandler}, nil)
		wantProblems(t, got, gateKey+": found 1, no row")
	})
	t.Run("a removed gate call leaves a stale row", func(t *testing.T) {
		src := plantHeader + "func Handler(ctx Ctx, w W, h H, org string) {\n}\n"
		got := plantProblems(t, map[string]string{rel: src}, pinned)
		wantProblems(t, got, gateKey+": row (the gate call) matches no site")
	})
	t.Run("a gate call moved to another function is a stale row and an unlisted site", func(t *testing.T) {
		src := plantHeader + "func Handler(ctx Ctx, w W, h H, org string) {\n}\n\n" +
			"func Other(ctx Ctx, w W, h H, org string) {\n\tif !h.requireFeature(ctx, w, plantFeature, org) {\n\t\treturn\n\t}\n}\n"
		got := plantProblems(t, map[string]string{rel: src}, pinned)
		wantProblems(t, got,
			gateKey+": row (the gate call) matches no site",
			astcensus.Key(rel, "Other", "gate:admin requireFeature:plant_alpha")+": found 1, no row")
	})
}

func TestGateCensusCountsOnlyConstRefsAndCallArgLiterals(t *testing.T) {
	bare := plantHeader +
		"var table = []string{\"plant_alpha\"}\n\n" +
		"var byName = map[string]bool{\"plant_alpha\": true}\n\n" +
		"const other = \"plant_alpha\"\n\n" +
		"type T struct{ Key string }\n\n" +
		"func Switch(k string) bool {\n\tswitch k {\n\tcase \"plant_alpha\":\n\t\treturn true\n\t}\n\treturn false\n}\n\n" +
		"func Field() T {\n\treturn T{Key: \"plant_alpha\"}\n}\n\n" +
		"func Ret() string {\n\treturn \"plant_alpha\"\n}\n\n" +
		"func Elems() []string {\n\treturn []string{\"plant_beta\"}\n}\n"
	rel := "internal/x/x.go"
	t.Run("a key literal outside a call argument is not counted", func(t *testing.T) {
		wantProblems(t, plantProblems(t, map[string]string{rel: bare}, nil))
	})
	t.Run("the same literal as a call argument is counted", func(t *testing.T) {
		src := bare + "\nfunc Called(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", \"plant_alpha\")\n}\n"
		wantProblems(t, plantProblems(t, map[string]string{rel: src}, nil), astcensus.Key(rel, "Called", "plant_alpha")+": found 1, no row")
	})
	t.Run("a const reference is counted wherever it stands", func(t *testing.T) {
		src := bare + "\nfunc Ref() []string {\n\treturn []string{plantFeature}\n}\n"
		wantProblems(t, plantProblems(t, map[string]string{rel: src}, nil), astcensus.Key(rel, "Ref", "plant_alpha")+": found 1, no row")
	})
}

const whyOrderTokenLookup = "the QueryRow is the token lookup that finds the org the gate needs; bumpLastUsed writes last_used before the gate (CHAOS-15384)"

const whyOrderRowLock = "the FOR UPDATE row lock is taken before the licensing read on purpose: the decision is made under the lock"

const whyOrderOrgLookup = "the QueryRow finds the org that FeatureFlagState needs"

const whyGateCall = "the gate call: a removed or moved gate call leaves this row stale"

const whyScheduledJobsName = "the literal is the scheduled_jobs table name in an error label or a proof case, not the feature key"

const whyAuditLogAccount = "the literal is the audit_log provider budget account, not the feature key"

const whyWorkGraphCompute = "the literal is the work_graph compute type, not the feature key"

const whyEntitlementRead = "it is the entitlement read: it loads the feature row or state of the key that the gate callers decide on"

const whyOverrideRead = "it reads the org override row of the key; its callers decide the entitlement with licensing.LoadState in loadServiceModelState"

const whyGateInCallee = "the gate runs in the callee loadServiceModelState (licensing.LoadState and Decide), and this function names the key for the override write and its audit"

const whyRefusalBody = "it builds the refusal body (FeatureNotLicensedDetail) after the gate in its caller or callee, and reads no organization state"

const whyResponseField = "it names the key as a response or log field of an entitlement the store has already decided"

func addRows(rows map[string]astcensus.Row, rel, fn, why string, keys ...string) {
	counts := map[string]int{}
	for _, key := range keys {
		counts[key]++
	}
	for key, n := range counts {
		rows[astcensus.Key(rel, fn, key)] = astcensus.Row{Count: n, Why: why}
	}
}

// gateRows pins every gate call (a gate-argument key, by gate family) and lists every function that names a feature key
// without a licensing gate before its first store call, one row per file, function and kind with its count and reason.
func gateRows() map[string]astcensus.Row {
	rows := map[string]astcensus.Row{}
	addRows(rows, "internal/api/externalingest/auth.go", "Deps.requireIngestScope", whyOrderTokenLookup, "order:Store.Decide:customer_push_ingest")
	addRows(rows, "internal/apiservice/admin/llmsettings.go", "handlers.byoLLMAccessOrg", whyOrderOrgLookup, "order:FeatureFlagState:byo_llm")
	addRows(rows, "internal/scheduler/sync/materializer.go", "canonicalIncidentDecisionForUpdateViaLicensing", whyOrderRowLock,
		"order:LoadState/Decide:canonical_incident_ingestion", "order:LoadState/Decide:canonical_incident_ingestion")
	addRows(rows, "internal/api/externalingest/auth.go", "Deps.requireIngestScope", whyGateCall,
		"gate:Store.Decide:customer_push_ingest")
	addRows(rows, "internal/api/externalingest/handlers.go", "Deps.handleAcceptBatch", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion")
	addRows(rows, "internal/api/externalingest/handlers.go", "Deps.handleAvailability", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion", "gate:Store.Decide:customer_push_ingest")
	addRows(rows, "internal/api/externalingest/handlers.go", "Deps.handleValidate", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion")
	addRows(rows, "internal/api/sso/gate.go", "handlers.entitled", whyGateCall,
		"gate:ProcessHasFeature:sso_saml")
	addRows(rows, "internal/api/sso/gate.go", "handlers.providerGate", whyRefusalBody,
		"sso_saml")
	addRows(rows, "internal/api/sso/gate.go", "handlers.requireEntitlement", whyRefusalBody,
		"sso_saml")
	addRows(rows, "internal/api/sso/sso.go", "handlers.gate", whyGateCall,
		"gate:ProcessHasFeature:sso_saml")
	addRows(rows, "internal/api/sso/sso.go", "newHandlers", whyGateCall,
		"gate:OrgHasFeature:sso_saml")
	addRows(rows, "internal/api/syncadmin/create_config.go", "handlers.checkSchedule", whyGateCall,
		"gate:OrgHasFeature:scheduled_jobs")
	addRows(rows, "internal/api/syncadmin/repositories_write.go", "handlers.requireCanonicalIncident", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion")
	addRows(rows, "internal/api/syncadmin/runs.go", "handlers.listJobs", whyScheduledJobsName,
		"scheduled_jobs")
	addRows(rows, "internal/api/syncadmin/syncadmin.go", "handlers.canonicalIncidentEnabled", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion")
	addRows(rows, "internal/api/webhookintake/pagerduty.go", "Deps.handlePagerDutyWebhook", whyGateCall,
		"gate:Store.Decide:canonical_incident_ingestion", "gate:Store.Decide:canonical_incident_ingestion")
	addRows(rows, "internal/apiservice/acr/access.go", "principalAccessBody", whyResponseField,
		"agent_context_runtime", "ask_dev")
	addRows(rows, "internal/apiservice/acr/access.go", "principalAccessHandler", whyResponseField,
		"agent_context_runtime", "ask_dev")
	addRows(rows, "internal/apiservice/acr/access_store.go", "AccessStore.postgresFacts", whyGateCall,
		"gate:Store.Decide:agent_context_runtime", "gate:Store.Decide:ask_dev")
	addRows(rows, "internal/apiservice/acr/handlers.go", "entitlementHandler", whyResponseField,
		"acr_service_model", "agent_context_runtime", "platform_model_fallback")
	addRows(rows, "internal/apiservice/acr/store.go", "PostgresEntitlementStore.Lookup", whyGateCall,
		"gate:Store.Decide:acr_service_model", "gate:Store.Decide:agent_context_runtime",
		"gate:Store.Decide:platform_model_fallback")
	addRows(rows, "internal/apiservice/acr/store.go", "PostgresEntitlementStore.Ready", whyGateCall,
		"gate:Store.Decide:agent_context_runtime")
	addRows(rows, "internal/apiservice/admin/auditlogs.go", "handlers.getAuditLog", whyGateCall,
		"gate:admin requireFeature:audit_log")
	addRows(rows, "internal/apiservice/admin/auditlogs.go", "handlers.getResourceAuditHistory", whyGateCall,
		"gate:admin requireFeature:audit_log")
	addRows(rows, "internal/apiservice/admin/auditlogs.go", "handlers.getUserAuditActivity", whyGateCall,
		"gate:admin requireFeature:audit_log")
	addRows(rows, "internal/apiservice/admin/auditlogs.go", "handlers.listAuditLogs", whyGateCall,
		"gate:admin requireFeature:audit_log")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.checkIPAllowed", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.createIPAllowlistEntry", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.deleteIPAllowlistEntry", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.getIPAllowlistEntry", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.listIPAllowlist", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/ipallowlist.go", "handlers.updateIPAllowlistEntry", whyGateCall,
		"gate:admin gatedOrg:ip_allowlist")
	addRows(rows, "internal/apiservice/admin/llmsettings.go", "handlers.byoLLMAccessOrg", whyGateCall,
		"gate:FeatureFlagState:byo_llm")
	addRows(rows, "internal/apiservice/admin/pagerduty_authorize.go", "handlers.requireCanonicalIncidentIngestion", whyGateCall,
		"gate:LoadState/Decide:canonical_incident_ingestion", "gate:LoadState/Decide:canonical_incident_ingestion")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.createRetentionPolicy", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.deleteRetentionPolicy", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.executeRetentionPolicy", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.getRetentionPolicy", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.listRetentionPolicies", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.listRetentionResourceTypes", whyGateCall,
		"gate:ProcessHasFeature:custom_retention", "gate:admin requireFeature:custom_retention")
	addRows(rows, "internal/apiservice/admin/retention.go", "handlers.updateRetentionPolicy", whyGateCall,
		"gate:admin gatedOrg:custom_retention")
	addRows(rows, "internal/apiservice/admin/servicemodel.go", "handlers.loadServiceModelState", whyGateCall,
		"gate:LoadState/Decide:acr_service_model", "gate:LoadState/Decide:acr_service_model",
		"gate:LoadState/Decide:agent_context_runtime", "gate:LoadState/Decide:agent_context_runtime")
	addRows(rows, "internal/apiservice/admin/servicemodel.go", "handlers.putServiceModel", whyGateInCallee,
		"acr_service_model", "acr_service_model")
	addRows(rows, "internal/apiservice/admin/servicemodel.go", "loadServiceModelOverride", whyOverrideRead,
		"acr_service_model")
	addRows(rows, "internal/apiservice/customerpush/gate.go", "handlers.requireAccess", whyGateCall,
		"gate:FeatureFlagState:customer_push_ingest")
	addRows(rows, "internal/auth/identity/oidc/entitlement.go", "LicensingEntitlements.DeniedDetail", whyRefusalBody,
		"sso_saml")
	addRows(rows, "internal/auth/identity/oidc/entitlement.go", "LicensingEntitlements.SSOAllowed", whyGateCall,
		"gate:OrgHasFeature:sso_saml", "gate:ProcessHasFeature:sso_saml")
	addRows(rows, "internal/auth/identity/saml/entitlements.go", "LicensingEntitlements.OrgHasSSO", whyGateCall,
		"gate:OrgHasFeature:sso_saml", "gate:ProcessHasFeature:sso_saml")
	addRows(rows, "internal/auth/identity/saml/entitlements.go", "notLicensedBody", whyRefusalBody,
		"sso_saml")
	addRows(rows, "internal/llmorgsettings/featuregate.go", "loadByoLLMFeatureState", whyEntitlementRead,
		"byo_llm", "byo_llm")
	addRows(rows, "internal/llmorgsettings/modelgate.go", "PgSource.Inputs", whyGateCall,
		"gate:Store.Decide:acr_service_model", "gate:Store.Decide:platform_model_fallback")
	addRows(rows, "internal/providersync/incident_entitlement.go", "PostgresIncidentEntitlement.require", whyGateCall,
		"gate:LoadState/Decide:canonical_incident_ingestion", "gate:LoadState/Decide:canonical_incident_ingestion")
	addRows(rows, "internal/providersync/launchdarkly_route.go", "LaunchDarklyRouteHandler.Collect", whyAuditLogAccount,
		"audit_log")
	addRows(rows, "internal/queryapi/reports/writeproofcases/cases.go", "Build", whyScheduledJobsName,
		"scheduled_jobs", "scheduled_jobs")
	addRows(rows, "internal/scheduler/fixed/ask_dev_admission.go", "postgresAskDevRetentionAdmission.State", whyEntitlementRead,
		"ask_dev")
	addRows(rows, "internal/scheduler/sync/materializer.go", "canonicalIncidentDecisionForUpdateViaLicensing", whyEntitlementRead,
		"canonical_incident_ingestion")
	addRows(rows, "internal/scheduler/sync/materializer.go", "canonicalIncidentDecisionForUpdateViaLicensing", whyGateCall,
		"gate:LoadState/Decide:canonical_incident_ingestion", "gate:LoadState/Decide:canonical_incident_ingestion")
	addRows(rows, "internal/scheduler/sync/materializer.go", "canonicalIncidentDecisionViaLicensing", whyGateCall,
		"gate:LoadState/Decide:canonical_incident_ingestion", "gate:LoadState/Decide:canonical_incident_ingestion")
	addRows(rows, "internal/syncbudget/providers.go", "estimateLaunchDarkly", whyAuditLogAccount,
		"audit_log")
	addRows(rows, "internal/syncdispatchruntime/native_finalize_sync_run.go", "NativeFinalizeSyncRunService.insertComputeCheckpoint", whyWorkGraphCompute,
		"work_graph")
	return rows
}

func TestEveryFunctionNamingAFeatureKeyCallsTheGateFirst(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	census, err := newGateCensus(root, []string{"cmd", "internal"}, registryKeys())
	if err != nil {
		t.Fatal(err)
	}
	census.minFiles, census.minUses, census.minGated = 2800, 25, 3
	problems, err := census.problems(root, gateRows())
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range problems {
		t.Error(problem)
	}
	if testing.Verbose() {
		for _, line := range census.siteLines() {
			t.Log(line)
		}
	}
}

func TestGateCensusSeesAGateThroughParentheses(t *testing.T) {
	for _, family := range []plantFamily{
		{name: "OrgHasFeature plain control", dir: "internal/x", gate: "licensing.OrgHasFeature(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "OrgHasFeature callee", dir: "internal/x", gate: "(licensing.OrgHasFeature)(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "OrgHasFeature package", dir: "internal/x", gate: "(licensing).OrgHasFeature(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "OrgHasFeature argument", dir: "internal/x", gate: "licensing.OrgHasFeature(ctx, db, org, (plantFeature))", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "OrgHasFeature doubled argument", dir: "internal/x", gate: "licensing.OrgHasFeature(ctx, db, org, ((plantFeature)))", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "OrgHasFeature unqualified callee", dir: licensingDir, gate: "(OrgHasFeature)(ctx, db, org, plantFeature)", kind: "gate:OrgHasFeature:plant_alpha"},
		{name: "Store.Decide callee", dir: "internal/x", gate: "(store.Decide)(ctx, org, plantFeature)", kind: "gate:Store.Decide:plant_alpha"},
		{name: "admin requireFeature callee", dir: adminDir, gate: "(h.requireFeature)(ctx, w, plantFeature, org)", kind: "gate:admin requireFeature:plant_alpha"},
		{name: "admin gatedOrg callee", dir: adminDir, gate: "(h.gatedOrg)(ctx, w, plantFeature, errs)", kind: "gate:admin gatedOrg:plant_alpha"},
	} {
		t.Run(family.name, func(t *testing.T) {
			rel := family.dir + "/x.go"
			rows := map[string]astcensus.Row{astcensus.Key(rel, "Plant", family.kind): {Count: 1, Why: "the gate call"}}
			wantProblems(t, plantProblems(t, map[string]string{rel: plantFamilySource("\t" + family.gate + "\n")}, rows))
		})
	}
}

func TestGateCensusSeesAParenthesizedKeyUse(t *testing.T) {
	rel := "internal/x/x.go"
	plant := func(body string) string {
		return plantHeader + "func Plant(ctx Ctx, db DB, org string, detail D) {\n\t" + body + "\n}\n"
	}
	t.Run("a parenthesized literal call argument is counted", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plant("db.Query(ctx, \"select\", (\"plant_alpha\"))")}, nil)
		wantProblems(t, got, astcensus.Key(rel, "Plant", "plant_alpha")+": found 1, no row")
	})
	t.Run("a parenthesized label key makes a label use", func(t *testing.T) {
		wantProblems(t, plantProblems(t, map[string]string{rel: plant("db.Exec(ctx, \"update\")\n\tdetail.Set((\"feature\"), plantFeature)")}, nil))
	})
	t.Run("a parenthesized const reference is counted control", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plant("db.Query(ctx, \"select\", (plantFeature))")}, nil)
		wantProblems(t, got, astcensus.Key(rel, "Plant", "plant_alpha")+": found 1, no row")
	})
	t.Run("a parenthesized package of a const of another package is resolved", func(t *testing.T) {
		files := map[string]string{
			"internal/feat/feat.go": "package feat\n\nconst Alpha = \"plant_alpha\"\n",
			"internal/y/y.go":       "package y\n\nimport \"" + modulePath + "/internal/feat\"\n\nfunc Use(ctx Ctx, db DB) {\n\tdb.Query(ctx, \"select\", (feat).Alpha)\n}\n",
		}
		wantProblems(t, plantProblems(t, files, nil), astcensus.Key("internal/y/y.go", "Use", "plant_alpha")+": found 1, no row")
	})
	t.Run("a parenthesized gate literal outside the registry is a finding", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plant("licensing.OrgHasFeature(ctx, db, org, (\"plant_unknown\"))")}, nil)
		wantProblems(t, got, "passes \"plant_unknown\"")
	})
	t.Run("a plain gate literal outside the registry is a finding control", func(t *testing.T) {
		got := plantProblems(t, map[string]string{rel: plant("licensing.OrgHasFeature(ctx, db, org, \"plant_unknown\")")}, nil)
		wantProblems(t, got, "passes \"plant_unknown\"")
	})
}

func TestGateCensusCountsAStoreVerbInAnyPosition(t *testing.T) {
	rel := "internal/x/x.go"
	gate := "\tlicensing.OrgHasFeature(ctx, db, org, plantFeature)\n"
	plant := func(body string) map[string]string {
		return map[string]string{rel: plantHeader + "func Plant(ctx Ctx, db DB, org string) {\n" + body + "}\n"}
	}
	gateRows := map[string]astcensus.Row{astcensus.Key(rel, "Plant", "gate:OrgHasFeature:plant_alpha"): {Count: 1, Why: "the gate call"}}
	storeFirst := []string{
		astcensus.Key(rel, "Plant", "order:OrgHasFeature:plant_alpha") + ": found 1, no row",
		astcensus.Key(rel, "Plant", "plant_alpha") + ": found 1, no row",
	}
	t.Run("a store method value taken before the gate is a store first", func(t *testing.T) {
		wantProblems(t, plantProblems(t, plant("\tq := db.Query\n"+gate+"\tq(ctx, \"select\", plantFeature)\n"), gateRows), storeFirst...)
	})
	t.Run("a store verb passed as a value before the gate is a store first", func(t *testing.T) {
		wantProblems(t, plantProblems(t, plant("\trun(db.Exec)\n"+gate+"\tuse(ctx, plantFeature)\n"), gateRows), storeFirst...)
	})
	t.Run("a store call and a store value before the gate are one store first", func(t *testing.T) {
		wantProblems(t, plantProblems(t, plant("\tdb.Query(ctx, \"select\", plantFeature)\n\trun(db.Query)\n"+gate), gateRows), storeFirst...)
	})
	t.Run("a store method value taken after the gate is gated control", func(t *testing.T) {
		wantProblems(t, plantProblems(t, plant(gate+"\tq := db.Query\n\tq(ctx, \"select\", plantFeature)\n"), gateRows))
	})
	t.Run("a gate held as a value is no gate control", func(t *testing.T) {
		got := plantProblems(t, plant("\tg := licensing.OrgHasFeature\n\tg(ctx, db, org, plantFeature)\n"), nil)
		wantProblems(t, got, astcensus.Key(rel, "Plant", "plant_alpha")+": found 1, no row")
	})
	t.Run("a field named like a store verb outside a function that names a key is no site control", func(t *testing.T) {
		src := plantHeader + "func Plain(req R) {\n\tuse(req.Query)\n}\n"
		wantProblems(t, plantProblems(t, map[string]string{rel: src}, nil))
	})
}
