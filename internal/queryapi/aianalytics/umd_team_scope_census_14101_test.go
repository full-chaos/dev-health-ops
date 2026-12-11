package aianalytics

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// CHAOS-14101: user_metrics_daily.team_id is a person's membership label (acp, CHAOS-4396 option (a)), never a
// team scope: a team is the repositories it owns (CHAOS-4321, team-attribution.md "The AI analytics team scope uses
// repository ownership"). These pins keep the AI analytics and cognitive load readers off that column.

var teamIDPredicate = regexp.MustCompile(`\b(?:\w+\.)?team_id\s*(?:=|IN)\s*\{`)

const umdKind = "user_metrics_daily team_id filter"

var umdDirs = []string{"internal/queryapi/aianalytics", "internal/queryapi/cognitiveload"}

// readsUMDByTeamID reports whether a function's SQL reads user_metrics_daily and filters a team_id by a bound
// parameter. The SQL of a function is its own string literals plus those of the package-level values it names, so a
// statement held in a var and a filter appended in the function are read together.
func readsUMDByTeamID(fn *ast.FuncDecl, values map[string][]string) bool {
	if fn.Body == nil {
		return false
	}
	var lits []string
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.BasicLit:
			if n.Kind == token.STRING {
				if v, err := strconv.Unquote(n.Value); err == nil {
					lits = append(lits, v)
				}
			}
		case *ast.Ident:
			lits = append(lits, values[n.Name]...)
		}
		return true
	})
	readsUMD, filtersTeam := false, false
	for _, l := range lits {
		readsUMD = readsUMD || strings.Contains(l, "user_metrics_daily")
		filtersTeam = filtersTeam || teamIDPredicate.MatchString(l)
	}
	return readsUMD && filtersTeam
}

// packageValues maps each package-level var or const name to its string literals.
func packageValues(files []*ast.File) map[string][]string {
	values := map[string][]string{}
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || (gen.Tok != token.VAR && gen.Tok != token.CONST) {
				continue
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					ast.Inspect(vs.Values[i], func(node ast.Node) bool {
						if lit, ok := node.(*ast.BasicLit); ok && lit.Kind == token.STRING {
							if v, err := strconv.Unquote(lit.Value); err == nil {
								values[name.Name] = append(values[name.Name], v)
							}
						}
						return true
					})
				}
			}
		}
	}
	return values
}

func parseSources(t *testing.T, sources map[string]string) []*ast.File {
	t.Helper()
	names := make([]string, 0, len(sources))
	for name := range sources {
		names = append(names, name)
	}
	sort.Strings(names)
	var files []*ast.File
	for _, name := range names {
		f, err := parser.ParseFile(token.NewFileSet(), name, sources[name], 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	return files
}

// umdPackage is what the census reads of one dir before the scan: its package name, its package-level string values
// and how many string literals name user_metrics_daily.
type umdPackage struct {
	name    string
	values  map[string][]string
	readers int
	files   int
}

func readUMDPackages(root string) (map[string]umdPackage, error) {
	pkgs := map[string]umdPackage{}
	for _, dir := range umdDirs {
		entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(dir)))
		if err != nil {
			return nil, err
		}
		var files []*ast.File
		pkg := umdPackage{}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, filepath.FromSlash(dir), name), nil, 0)
			if err != nil {
				return nil, err
			}
			if pkg.name != "" && pkg.name != f.Name.Name {
				return nil, fmt.Errorf("%s: package %q and package %q (%s) in one dir: package values are keyed by package name",
					dir, pkg.name, f.Name.Name, name)
			}
			files = append(files, f)
			pkg.files++
			pkg.name = f.Name.Name
			ast.Inspect(f, func(node ast.Node) bool {
				if lit, ok := node.(*ast.BasicLit); ok && lit.Kind == token.STRING && strings.Contains(lit.Value, "user_metrics_daily") {
					pkg.readers++
				}
				return true
			})
		}
		pkg.values = packageValues(files)
		pkgs[dir] = pkg
	}
	return pkgs, nil
}

func umdRule(pkgs map[string]umdPackage) astcensus.Rule {
	values := map[string]map[string][]string{}
	for _, pkg := range pkgs {
		if pkg.name != "" {
			values[pkg.name] = pkg.values
		}
	}
	return astcensus.Rule{
		Dirs:     umdDirs,
		SkipDir:  func(rel string) bool { return rel != umdDirs[0] && rel != umdDirs[1] },
		MinFiles: 14,
		Match: func(f *ast.File, stack []ast.Node) []string {
			if fn, ok := stack[len(stack)-1].(*ast.FuncDecl); ok && readsUMDByTeamID(fn, values[f.Name.Name]) {
				return []string{umdKind}
			}
			return nil
		},
	}
}

// umdProblems runs the rule and reports, beside its problems, a dir whose files the scan did not all read.
func umdProblems(root string, pkgs map[string]umdPackage, rule astcensus.Rule) ([]string, error) {
	read := map[string]int{}
	skip := rule.Skip
	rule.Skip = func(rel string) bool {
		if skip != nil && skip(rel) {
			return true
		}
		read[path.Dir(rel)]++
		return false
	}
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		return nil, err
	}
	for _, dir := range umdDirs {
		if read[dir] != pkgs[dir].files {
			problems = append(problems, fmt.Sprintf("%s: the scan read %d of the %d files the pre-pass parsed", dir, read[dir], pkgs[dir].files))
		}
	}
	return problems, nil
}

func writeUMDTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range umdDirs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(dir)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for rel, src := range files {
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(rel)), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestUMDCensusFailsWhenADirIsNotRead(t *testing.T) {
	root := writeUMDTree(t, map[string]string{
		umdDirs[0] + "/a.go": "package aianalytics\n\nconst q = \"SELECT 1 FROM user_metrics_daily\"\n",
		umdDirs[1] + "/c.go": "package cognitiveload\n\nconst q = \"SELECT 1 FROM user_metrics_daily\"\n",
	})
	pkgs, err := readUMDPackages(root)
	if err != nil {
		t.Fatal(err)
	}
	rule := umdRule(pkgs)
	rule.MinFiles = 0
	if problems, err := umdProblems(root, pkgs, rule); err != nil || len(problems) != 0 {
		t.Fatalf("both dirs read: problems = %q, err = %v, want none", problems, err)
	}
	rule.SkipDir = func(rel string) bool { return rel != umdDirs[0] }
	problems, err := umdProblems(root, pkgs, rule)
	if err != nil {
		t.Fatal(err)
	}
	want := umdDirs[1] + ": the scan read 0 of the 1 files the pre-pass parsed"
	if len(problems) != 1 || problems[0] != want {
		t.Fatalf("cognitiveload dropped: problems = %q, want exactly %q", problems, want)
	}
}

func TestReadUMDPackagesRefusesTwoPackageNamesInADir(t *testing.T) {
	root := writeUMDTree(t, map[string]string{
		umdDirs[0] + "/a.go":      "package aianalytics\n",
		umdDirs[0] + "/zz_gen.go": "//go:build ignore\n\npackage main\n",
		umdDirs[1] + "/c.go":      "package cognitiveload\n",
	})
	_, err := readUMDPackages(root)
	if err == nil || !strings.Contains(err.Error(), `"aianalytics"`) || !strings.Contains(err.Error(), `"main"`) {
		t.Fatalf("err = %v, want one naming package \"aianalytics\" and package \"main\"", err)
	}
}

func plantUMD(t *testing.T, files map[string]string) []string {
	t.Helper()
	inDir := map[string]string{}
	for name, src := range files {
		inDir[umdDirs[0]+"/"+name] = src
	}
	root := writeUMDTree(t, inDir)
	pkgs, err := readUMDPackages(root)
	if err != nil {
		t.Fatal(err)
	}
	rule := umdRule(pkgs)
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

// The red pair: the detector finds the shape main had (a statement var over user_metrics_daily and a
// `umd.team_id = {...}` filter appended in the function) and passes the owned-repository shape.
func TestUMDTeamScopeDetectorRedPair(t *testing.T) {
	const statement = "package p\nvar stmt = `SELECT 1 FROM user_metrics_daily AS umd WHERE %s`\n"
	red := plantUMD(t, map[string]string{"red.go": statement + `
func read(team string) string {
	filters := []string{"umd.day >= {start_day:Date}"}
	if team != "" {
		filters = append(filters, "umd.team_id = {team_id:String}")
	}
	return fmt.Sprintf(stmt, strings.Join(filters, " AND "))
}
`})
	redKey := astcensus.Key(umdDirs[0]+"/red.go", "read", umdKind)
	if len(red) != 1 || !strings.Contains(red[0], redKey) {
		t.Fatalf("red source: problems = %q, want exactly one naming %q", red, redKey)
	}
	unaliased := plantUMD(t, map[string]string{"red2.go": "package p\n" + `
func read(team string) string {
	q := "SELECT 1 FROM user_metrics_daily WHERE org_id = {org_id:String}"
	if team != "" {
		q += " AND team_id = {team_id:String}"
	}
	return q
}
`})
	unaliasedKey := astcensus.Key(umdDirs[0]+"/red2.go", "read", umdKind)
	if len(unaliased) != 1 || !strings.Contains(unaliased[0], unaliasedKey) {
		t.Fatalf("unaliased red source: problems = %q, want exactly one naming %q", unaliased, unaliasedKey)
	}
	green := plantUMD(t, map[string]string{"green.go": statement + `
func read(team string, held []string) string {
	filters := []string{"umd.day >= {start_day:Date}"}
	if team != "" {
		filters = append(filters, "toString(umd.repo_id) IN {team_repo_ids:Array(String)}")
	}
	return fmt.Sprintf(stmt, strings.Join(filters, " AND "))
}
func other(team string) string { return "SELECT 1 FROM ai_impact_metrics_daily WHERE team_id = {team_id:String}" }
`})
	if len(green) != 0 {
		t.Fatalf("green source: problems = %q, want none", green)
	}
}

// The census: no function of the AI analytics or cognitive load readers filters user_metrics_daily by team_id.
func TestNoAIAnalyticsOrCognitiveLoadReaderScopesUserMetricsDailyByTeamID(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	pkgs, err := readUMDPackages(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range umdDirs {
		if pkgs[dir].readers == 0 {
			t.Fatalf("%s: no SQL literal names user_metrics_daily: the census measured nothing", dir)
		}
	}
	if pkgs[umdDirs[0]].name == pkgs[umdDirs[1]].name {
		t.Fatalf("%s and %s are both package %q: package values are keyed by package name", umdDirs[0], umdDirs[1], pkgs[umdDirs[0]].name)
	}
	problems, err := umdProblems(root, pkgs, umdRule(pkgs))
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range problems {
		t.Error(problem)
	}
}

// statementClient answers the repository catalogue and the ownership reads from an ownerClient and every other
// statement with no rows, and records each statement with its bindings.
type statementClient struct {
	owner      *ownerClient
	statements []string
	bindings   [][]clickhouse.Binding
}

func (c *statementClient) Query(ctx context.Context, st string, b []clickhouse.Binding) (clickhouse.RowScanner, error) {
	c.statements = append(c.statements, st)
	c.bindings = append(c.bindings, b)
	if strings.Contains(st, "{held_repo_ids:Array(String)}") || strings.Contains(st, "AS full_name") {
		return c.owner.Query(ctx, st, b)
	}
	return &scriptedRows{}, nil
}

func (c *statementClient) umdStatements() (sts []string, bindings [][]clickhouse.Binding) {
	for i, st := range c.statements {
		if strings.Contains(st, "FROM user_metrics_daily") {
			sts = append(sts, st)
			bindings = append(bindings, c.bindings[i])
		}
	}
	return sts, bindings
}

// The runtime pin: aiReviewLoad with a team scope reads user_metrics_daily over the team's owned repositories,
// never by team_id; a team that owns nothing reads no user_metrics_daily row at all.
func TestReviewLoadTeamScopeReadsUserMetricsDailyByOwnedRepositories(t *testing.T) {
	dr := model.AIDateRangeInput{StartDate: day("2026-08-01"), EndDate: day("2026-08-03")}
	client := &statementClient{owner: newOwnerClient()}
	team := scopedTeamID
	if _, err := ReviewLoad(context.Background(), client, "org-1", dr, &model.AIScopeInput{TeamID: &team}); err != nil {
		t.Fatal(err)
	}
	sts, bindings := client.umdStatements()
	if len(sts) != 1 {
		t.Fatalf("user_metrics_daily statements = %d, want 1", len(sts))
	}
	if strings.Contains(sts[0], "team_id") {
		t.Fatalf("the user_metrics_daily statement filters team_id:\n%s", sts[0])
	}
	if !strings.Contains(sts[0], "toString(umd.repo_id) IN {team_repo_ids:Array(String)}") {
		t.Fatalf("the user_metrics_daily statement has no owned-repository filter:\n%s", sts[0])
	}
	var held []string
	for _, b := range bindings[0] {
		if b.Name == "team_id" {
			t.Fatalf("a team_id binding reached the user_metrics_daily statement: %v", bindings[0])
		}
		if b.Name == "team_repo_ids" {
			held, _ = b.Value.([]string)
		}
	}
	sort.Strings(held)
	want := []string{ownedRepo, coOwnedRepo}
	sort.Strings(want)
	if strings.Join(held, ",") != strings.Join(want, ",") {
		t.Fatalf("team_repo_ids = %v, want the repositories %s owns %v", held, scopedTeamID, want)
	}

	none := &statementClient{owner: newOwnerClient()}
	nobody := "team-none"
	got, err := ReviewLoad(context.Background(), none, "org-1", dr, &model.AIScopeInput{TeamID: &nobody})
	if err != nil {
		t.Fatal(err)
	}
	if sts, _ := none.umdStatements(); len(sts) != 0 {
		t.Fatalf("a team that owns nothing read user_metrics_daily %d times", len(sts))
	}
	if got.ReviewerConcentration.DataAvailable || got.ReviewerConcentration.ReviewerCount != 0 {
		t.Fatalf("a team that owns nothing: concentration = %+v, want no data", got.ReviewerConcentration)
	}
}
