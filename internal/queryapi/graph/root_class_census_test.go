package graph

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// The root-class census pins, for every GraphQL root field, which repository
// ceiling a policy decision's allowlist can put on it. A ceiling narrows a read
// only through a repository key, so a root is narrowable (N) only when every
// ClickHouse table its resolver reaches carries one; one table without a key
// makes it mixed (M), and an allowlist decision on it must be refused. Work-item
// tables count as having no key: a work item reaches a repository only through
// its linked pull-request rows (work_graph_issue_pr), never through its own
// repository column. O is a root that reaches no ClickHouse table at all;
// X, P and W are classed by their action (repository_scope none, a platform
// action, a write), whatever they read.
//
// The census follows each resolver through every function of this module it
// names, the methods of the packages it imports included, and reads the table
// names out of the SQL text. A method is matched by name, so the walk reads
// more than a call can reach, never less: an N row can only be wrong toward M.
// A table named at run time (FROM %s) is not seen; a root whose walk holds one
// lists it under dynamicReads. A call of the served team view helpers
// (rowview.ServedTeamSource, rowview.ServedTeamPick, rowview.ServedTeamSetSource, rowview.ServedTeamSetPick) reads the table its first
// argument names, as a FROM does, when that argument is a string literal or a
// same-package string constant; any other argument fails the census.

type rootClass struct {
	class  string
	reason string
}

const (
	classNarrowable = "N"
	classMixed      = "M"
	classOrgOnly    = "O"
	classNoRepoRule = "X"
	classPlatform   = "P"
	classWrite      = "W"
)

// actionClasses are the classes an action decides on its own.
var actionClasses = map[string]string{
	"integrations.read": classNoRepoRule,
	"admin.telemetry":   classPlatform,
	"reports.write":     classWrite,
}

var rootClasses = map[string]rootClass{
	"Mutation.cloneSavedReport":               {classWrite, "reports.write: a write, refused for a delegated session by the operation guard"},
	"Mutation.createSavedReport":              {classWrite, "reports.write: a write, refused for a delegated session by the operation guard"},
	"Mutation.deleteSavedReport":              {classWrite, "reports.write: a write, refused for a delegated session by the operation guard"},
	"Mutation.triggerReport":                  {classWrite, "reports.write: a write, refused for a delegated session by the operation guard"},
	"Mutation.updateSavedReport":              {classWrite, "reports.write: a write, refused for a delegated session by the operation guard"},
	"Query.aiAttributedPrs":                   {classMixed, "the AI scope resolves teams; the attributed rows join work_items"},
	"Query.aiAttributionOverview":             {classMixed, "the AI scope resolves teams"},
	"Query.aiComparison":                      {classMixed, "the AI scope resolves teams"},
	"Query.aiGovernanceSummary":               {classMixed, "the AI scope resolves teams"},
	"Query.aiImpactSummary":                   {classMixed, "the AI scope resolves teams"},
	"Query.aiOpportunities":                   {classMixed, "the AI scope resolves teams; opportunities join work_items"},
	"Query.aiReviewLoad":                      {classMixed, "the AI scope resolves teams"},
	"Query.aiRiskBreakdown":                   {classMixed, "the AI scope resolves teams"},
	"Query.aiWorkflowDrilldown":               {classMixed, "the workflow walk reads operational_incidents"},
	"Query.analytics":                         {classMixed, "flow matrix and timeseries read work-item tables; investment reads unit membership"},
	"Query.busFactor":                         {classMixed, "the scope resolves teams"},
	"Query.capacityForecast":                  {classMixed, "work_item_metrics_daily has no repository key"},
	"Query.capacityForecasts":                 {classMixed, "capacity_forecasts and teams have no repository key"},
	"Query.catalog":                           {classMixed, "dimension values list teams and unit membership"},
	"Query.cognitiveLoad":                     {classMixed, "team_cognitive_load_daily and teams have no repository key"},
	"Query.complexityTimeseries":              {classMixed, "the team filter resolves teams"},
	"Query.compoundingRisk":                   {classMixed, "compounding_risk_daily and teams have no repository key"},
	"Query.coverageBaselines":                 {classMixed, "the team filter resolves teams"},
	"Query.coverageScopeBaseline":             {classMixed, "the team filter resolves teams"},
	"Query.dataHealth":                        {classNoRepoRule, "integrations.read has repository_scope none: the decision carries no repository member"},
	"Query.experiments":                       {classMixed, "opportunities.BuildResponse is the home builder: work-item, recommendation and risk tables"},
	"Query.featureFlagEvents":                 {classNarrowable, "feature_flag_event rows, keyed by repository"},
	"Query.featureFlags":                      {classNarrowable, "feature_flag rows, keyed by repository"},
	"Query.home":                              {classMixed, "home.BuildResponse reads work-item, recommendation and risk tables"},
	"Query.hotspots":                          {classMixed, "the team filter resolves teams"},
	"Query.improveOpportunities":              {classMixed, "work_item_metrics_daily and teams have no repository key"},
	"Query.operatingReview":                   {classMixed, "work-item tables, teams and unit membership have no repository key"},
	"Query.pr":                                {classNarrowable, "pull request, review, commit and linked-issue rows, keyed by repository"},
	"Query.productTelemetryDashboard":         {classMixed, "product_telemetry_events has no repository key"},
	"Query.productTelemetryPlatformDashboard": {classPlatform, "admin.telemetry is a platform action: never decided as an organization row"},
	"Query.recommendations":                   {classMixed, "recommendations_daily has no repository key"},
	"Query.reportRuns":                        {classOrgOnly, "Postgres report runs only; a run's stored output is not proved free of repository data"},
	"Query.reviewEdges":                       {classMixed, "identities and teams have no repository key"},
	"Query.savedReport":                       {classOrgOnly, "Postgres saved-report definition only"},
	"Query.savedReports":                      {classOrgOnly, "Postgres saved-report definitions only"},
	"Query.securityAlerts":                    {classNarrowable, "security_alerts rows, keyed by repository"},
	"Query.securityOverview":                  {classNarrowable, "security_alerts rows, keyed by repository"},
	"Query.sourceHealth":                      {classMixed, "sync and job tables and the identity, team and work-item tables the reader methods reach"},
	"Query.testopsJobFailures":                {classMixed, "the scope resolves teams"},
	"Query.testopsTestWindow":                 {classMixed, "the scope resolves teams"},
	"Query.testopsRisk":                       {classMixed, "the scope resolves teams"},
	"Query.throughputForecast":                {classMixed, "estimate_coverage_metrics_daily and work_item_metrics_daily have no repository key"},
	"Query.workGraphArtifacts":                {classMixed, "operational_incidents and unit membership have no repository key"},
	"Query.workGraphEdges":                    {classMixed, "work_item_dependencies, operational_incidents and unit membership have no repository key"},
	"Query.workGraphFlow":                     {classMixed, "unit membership has no repository key"},
	"Query.workItemTeamAttributions":          {classMixed, "work_item_team_attributions is a work-item table"},
	"Query.workUnitTeamAttributions":          {classMixed, "work_item_team_attributions and unit membership have no repository key"},
}

// dynamicReads are the roots whose walk names a table at run time, with the
// tables that name can be.
var dynamicReads = map[string]string{}

const rootCensusModule = "github.com/full-chaos/dev-health-ops/"

var (
	rootCensusTableRead   = regexp.MustCompile(`(?i)\b(?:FROM|JOIN)\s+` + "`?" + `([a-z_][a-z0-9_]*)`)
	rootCensusDynamicRead = regexp.MustCompile("\\b(?:FROM|JOIN) +(?:%s|%v)")
	rootCensusCreate      = regexp.MustCompile("(?i)CREATE (?:TABLE|(?:MATERIALIZED )?VIEW)(?: IF NOT EXISTS)?\\s+`?([a-z_][a-z0-9_]*)`?")
	rootCensusAddRepo     = regexp.MustCompile("(?i)ALTER TABLE\\s+`?([a-z_][a-z0-9_]*)`?[^;]*ADD COLUMN(?: IF NOT EXISTS)?\\s+`?repo_id`?")
	rootCensusRepoColumn  = regexp.MustCompile("(?i)[(,]\\s*`?repo_id`?\\s")
	rootCensusRepoWord    = regexp.MustCompile(`(?i)\brepo_id\b`)
)

// clickHouseTables is every table and view of the ClickHouse head, true when it
// carries a repository key. A view carries one when its statement names repo_id.
func clickHouseTables(t *testing.T) map[string]bool {
	t.Helper()
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]bool{}
	mark := func(name string, keyed bool) {
		name = strings.ToLower(name)
		tables[name] = tables[name] || keyed
	}
	for _, object := range baseline.Objects {
		keyed := rootCensusRepoColumn.MatchString(object.Create) || (object.IsView() && rootCensusRepoWord.MatchString(object.Create))
		mark(object.Name, keyed)
	}
	for _, file := range chain {
		for _, statement := range chmigrate.SplitStatements(chmigrate.StripLineComments(file.SQL)) {
			if m := rootCensusCreate.FindStringSubmatch(statement); m != nil {
				mark(m[1], rootCensusRepoColumn.MatchString(statement) || (strings.Contains(strings.ToUpper(statement), "VIEW") && rootCensusRepoWord.MatchString(statement)))
			}
			if m := rootCensusAddRepo.FindStringSubmatch(statement); m != nil {
				mark(m[1], true)
			}
		}
	}
	tables["repos"] = true
	for name := range tables {
		if strings.HasPrefix(name, "work_item") {
			tables[name] = false
		}
	}
	return tables
}

type censusFunc struct {
	decl    *ast.FuncDecl
	dir     string
	imports map[string]string
	// file is the parsed file of the declaration (its scope binds the file's top-level names).
	file *ast.File
	// init is the initializer of a package-level variable, walked as a body (decl is nil then); name is the variable.
	init ast.Expr
	name string
}

// body is the node the walk reads: the function body, or the variable's initializer.
func (fn censusFunc) body() ast.Node {
	if fn.decl != nil {
		return fn.decl.Body
	}
	return fn.init
}

// key names the function or the variable for the memo and the refusals.
func (fn censusFunc) key() string {
	if fn.decl != nil {
		return censusFuncKey(fn.decl)
	}
	return "var " + fn.name
}

type censusPackage struct {
	strings map[string]string
	// varInits are the package-level variables with an initializer, walked like a function when a read names them.
	varInits map[string]censusFunc
	// consts are the package-level constants whose value is one string literal.
	consts  map[string]string
	funcs   map[string]censusFunc
	methods map[string][]censusFunc
}

type rootCensusLoader struct {
	t        *testing.T
	root     string
	packages map[string]*censusPackage
	memo     map[string]map[string]bool
	// refused are the served team view calls whose table argument the census cannot name (see servedTeamViewRead).
	refused []string
}

func newRootCensusLoader(t *testing.T, root string) *rootCensusLoader {
	return &rootCensusLoader{t: t, root: root, packages: map[string]*censusPackage{}, memo: map[string]map[string]bool{}}
}

func censusLiterals(node ast.Node) string {
	var text strings.Builder
	ast.Inspect(node, func(n ast.Node) bool {
		if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if value, err := strconv.Unquote(lit.Value); err == nil {
				text.WriteString(value)
				text.WriteString("\n")
			}
		}
		return true
	})
	return text.String()
}

func (loader *rootCensusLoader) pkg(dir string) *censusPackage {
	if pkg, ok := loader.packages[dir]; ok {
		return pkg
	}
	pkg := &censusPackage{strings: map[string]string{}, varInits: map[string]censusFunc{}, consts: map[string]string{}, funcs: map[string]censusFunc{}, methods: map[string][]censusFunc{}}
	loader.packages[dir] = pkg
	entries, err := os.ReadDir(dir)
	if err != nil {
		loader.t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, 0)
		if err != nil {
			loader.t.Fatal(err)
		}
		imports := map[string]string{}
		for _, spec := range file.Imports {
			path, _ := strconv.Unquote(spec.Path.Value)
			if !strings.HasPrefix(path, rootCensusModule) {
				continue
			}
			local := filepath.Base(path)
			if spec.Name != nil {
				local = spec.Name.Name
			}
			imports[local] = filepath.Join(loader.root, filepath.FromSlash(strings.TrimPrefix(path, rootCensusModule)))
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Body == nil {
					continue
				}
				fn := censusFunc{decl: decl, dir: dir, imports: imports, file: file}
				if decl.Recv != nil {
					pkg.methods[decl.Name.Name] = append(pkg.methods[decl.Name.Name], fn)
				} else {
					pkg.funcs[decl.Name.Name] = fn
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					if values, ok := spec.(*ast.ValueSpec); ok {
						for index, ident := range values.Names {
							if index < len(values.Values) {
								pkg.strings[ident.Name] = censusLiterals(values.Values[index])
								if decl.Tok == token.VAR {
									pkg.varInits[ident.Name] = censusFunc{dir: dir, imports: imports, file: file, init: values.Values[index], name: ident.Name}
								}
								if lit, isLit := values.Values[index].(*ast.BasicLit); isLit && decl.Tok == token.CONST && lit.Kind == token.STRING {
									if value, err := strconv.Unquote(lit.Value); err == nil {
										pkg.consts[ident.Name] = value
									}
								}
							}
						}
					}
				}
			}
		}
	}
	return pkg
}

// reads is every word a function's SQL text puts after FROM or JOIN, with the
// text of the package-level strings it names and the reads of every function of
// this module it calls, memoized; a call cycle adds nothing on its second visit.
// A method selected from a value is every method of that name in the
// function's own package and in each package its file imports. The marker
// dynamicMarker stands for a table named at run time.
func (loader *rootCensusLoader) reads(fn censusFunc) map[string]bool {
	key := fn.dir + "." + fn.key()
	if reads, ok := loader.memo[key]; ok {
		return reads
	}
	reads := map[string]bool{}
	loader.memo[key] = reads
	addText := func(text string) {
		for _, m := range rootCensusTableRead.FindAllStringSubmatch(text, -1) {
			reads[strings.ToLower(m[1])] = true
		}
		if rootCensusDynamicRead.MatchString(text) {
			reads[dynamicMarker] = true
		}
	}
	addCall := func(callee censusFunc) {
		for name := range loader.reads(callee) {
			reads[name] = true
		}
	}
	addText(censusLiterals(fn.body()))
	pkg := loader.pkg(fn.dir)
	selected := map[*ast.Ident]bool{}
	called := map[*ast.SelectorExpr]bool{}
	ast.Inspect(fn.body(), func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			if selector, isSelector := ast.Unparen(node.Fun).(*ast.SelectorExpr); isSelector {
				called[selector] = true
			}
			if table, served, ok := loader.servedTeamViewRead(fn, pkg, node); served && ok {
				reads[table] = true
			}
		case *ast.SelectorExpr:
			if loader.servedTeamViewHelper(fn, node) && !called[node] {
				loader.refused = append(loader.refused, fn.dir+"."+fn.key()+": rowview."+node.Sel.Name+": call the helper directly")
			}
			if x, isIdent := node.X.(*ast.Ident); isIdent && x.Obj == nil {
				if dir, imported := fn.imports[x.Name]; imported {
					other := loader.pkg(dir)
					addText(other.strings[node.Sel.Name])
					if callee, ok := other.funcs[node.Sel.Name]; ok {
						addCall(callee)
					}
					if init, ok := other.varInits[node.Sel.Name]; ok {
						addCall(init)
					}
					return false
				}
			}
			selected[node.Sel] = true
			for _, callee := range pkg.methods[node.Sel.Name] {
				addCall(callee)
			}
			for _, dir := range fn.imports {
				for _, callee := range loader.pkg(dir).methods[node.Sel.Name] {
					addCall(callee)
				}
			}
		case *ast.Ident:
			if selected[node] {
				return true
			}
			addText(pkg.strings[node.Name])
			if callee, ok := pkg.funcs[node.Name]; ok {
				addCall(callee)
			}
			if init, ok := pkg.varInits[node.Name]; ok && packageLevel(fn, node) {
				addCall(init)
			}
		}
		return true
	})
	return reads
}

// servedTeamViewHelpers are the rowview helpers whose first argument is the table they read FROM (CHAOS-14376): their
// own SQL names the table at run time, so the census reads the table name from the call.
var servedTeamViewHelpers = map[string]bool{"ServedTeamSource": true, "ServedTeamPick": true, "ServedTeamSetSource": true, "ServedTeamSetPick": true}

const rowviewPackagePath = "internal/queryapi/rowview"

// servedTeamViewHelper reports whether selector is rowview.ServedTeamSource or rowview.ServedTeamPick: a selector whose
// X is an identifier bound to no local or parameter (Obj nil: the file's import name) of the file's import of package
// rowview. A value named like the import (a local, a parameter, a receiver) is not the import.
func (loader *rootCensusLoader) servedTeamViewHelper(fn censusFunc, selector *ast.SelectorExpr) bool {
	if !servedTeamViewHelpers[selector.Sel.Name] {
		return false
	}
	x, isIdent := selector.X.(*ast.Ident)
	return isIdent && x.Obj == nil && fn.imports[x.Name] == filepath.Join(loader.root, filepath.FromSlash(rowviewPackagePath))
}

// packageLevel reports whether ident names a declaration at the top level of its package: unresolved in the file (a
// name of another file of the package), or bound to the file's own top-level object.
func packageLevel(fn censusFunc, ident *ast.Ident) bool {
	if ident.Obj == nil {
		return true
	}
	return fn.file != nil && fn.file.Scope != nil && fn.file.Scope.Lookup(ident.Name) == ident.Obj
}

// servedTeamViewRead reads a call of a served team view helper (the callee unwrapped from its parentheses; see
// servedTeamViewHelper) as a read of its table, the same as a FROM: served is true for such a call, and ok when the
// table argument is a string literal or an identifier bound to a string constant declared at the top level of the
// calling function's own package (resolved through ident.Obj: a local or a parameter of the same name is not the
// constant). Any other argument form fails closed (the census refuses it). A renamed import is read (the import map
// holds the file's name of the package); a dot import is NOT pinned (ticket 14348), and neither is a constant whose
// value is another constant or an expression (it is refused, the safe direction).
func (loader *rootCensusLoader) servedTeamViewRead(fn censusFunc, pkg *censusPackage, call *ast.CallExpr) (table string, served, ok bool) {
	selector, isSelector := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !isSelector || !loader.servedTeamViewHelper(fn, selector) {
		return "", false, false
	}
	if len(call.Args) > 0 {
		switch arg := call.Args[0].(type) {
		case *ast.BasicLit:
			if arg.Kind == token.STRING {
				if value, err := strconv.Unquote(arg.Value); err == nil {
					return strings.ToLower(value), true, true
				}
			}
		case *ast.Ident:
			if value, isConst := pkg.consts[arg.Name]; isConst && packageLevel(fn, arg) {
				return strings.ToLower(value), true, true
			}
		}
	}
	loader.refused = append(loader.refused, fn.dir+"."+fn.key()+": rowview."+selector.Sel.Name+
		": use a literal or same-package const table name")
	return "", true, false
}

// dynamicMarker is not a ClickHouse identifier, so no table can collide with it.
const dynamicMarker = "%dynamic"

func censusFuncKey(decl *ast.FuncDecl) string {
	if decl.Recv != nil && len(decl.Recv.List) > 0 {
		return "(" + censusRecvType(decl.Recv.List[0].Type) + ")." + decl.Name.Name
	}
	return decl.Name.Name
}

func censusRecvType(expr ast.Expr) string {
	switch expr := expr.(type) {
	case *ast.StarExpr:
		return censusRecvType(expr.X)
	case *ast.Ident:
		return expr.Name
	case *ast.IndexExpr:
		return censusRecvType(expr.X)
	}
	return ""
}

// readsOf is the ClickHouse tables among a function's reads, split by
// repository key, and whether it names a table at run time.
func readsOf(reads map[string]bool, tables map[string]bool) (keyed, unkeyed []string, dynamic bool) {
	for name := range reads {
		has, known := tables[name]
		if !known {
			continue
		}
		if has {
			keyed = append(keyed, name)
		} else {
			unkeyed = append(unkeyed, name)
		}
	}
	sort.Strings(keyed)
	sort.Strings(unkeyed)
	return keyed, unkeyed, reads[dynamicMarker]
}

// readClass is the class the reads alone decide.
func readClass(keyed, unkeyed []string) string {
	switch {
	case len(unkeyed) > 0:
		return classMixed
	case len(keyed) > 0:
		return classNarrowable
	}
	return classOrgOnly
}

// resolverOf is the resolver method of a root ("Query.home" -> queryResolver.Home).
func resolverOf(pkg *censusPackage, root string) (censusFunc, bool) {
	kind, name, _ := strings.Cut(root, ".")
	receiver := map[string]string{"Query": "queryResolver", "Mutation": "mutationResolver"}[kind]
	method := strings.ToUpper(name[:1]) + name[1:]
	for _, fn := range pkg.methods[method] {
		if censusRecvType(fn.decl.Recv.List[0].Type) == receiver {
			return fn, true
		}
	}
	return censusFunc{}, false
}

func TestEveryGraphQLRootHasTheClassItsReadsDecide(t *testing.T) {
	tables := clickHouseTables(t)
	// A census over an empty table set would class every root O.
	for name, keyed := range map[string]bool{"git_pull_requests": true, "repo_metrics_daily": true, "teams": false, "work_items": false} {
		if has, known := tables[name]; !known || has != keyed {
			t.Fatalf("the census reads %s as known=%v keyed=%v; want keyed=%v", name, known, has, keyed)
		}
	}
	loader := newRootCensusLoader(t, filepath.Join("..", "..", ".."))
	pkg := loader.pkg(".")
	roots := make([]string, 0, len(fieldActions))
	for root := range fieldActions {
		roots = append(roots, root)
	}
	sort.Strings(roots)
	for _, root := range roots {
		row, listed := rootClasses[root]
		if !listed {
			t.Errorf("%s has no class row", root)
			continue
		}
		if strings.TrimSpace(row.reason) == "" {
			t.Errorf("%s: the class row gives no reason", root)
		}
		fn, ok := resolverOf(pkg, root)
		if !ok {
			t.Errorf("%s: no resolver method", root)
			continue
		}
		keyed, unkeyed, dynamic := readsOf(loader.reads(fn), tables)
		want := actionClasses[fieldActions[root]]
		if want == "" {
			want = readClass(keyed, unkeyed)
		}
		t.Logf("%s %s keyed=%v unkeyed=%v dynamic=%v", root, want, keyed, unkeyed, dynamic)
		if row.class != want {
			t.Errorf("%s is classed %s; its reads decide %s (keyed %v, no repository key %v)", root, row.class, want, keyed, unkeyed)
		}
		if _, noted := dynamicReads[root]; dynamic != noted && want == classNarrowable {
			t.Errorf("%s: names a table at run time = %v, listed in dynamicReads = %v", root, dynamic, noted)
		}
	}
	for _, refused := range loader.refused {
		t.Errorf("%s", refused)
	}
	for root := range rootClasses {
		if _, served := fieldActions[root]; !served {
			t.Errorf("%s has a class row but is not a served root", root)
		}
	}
	for root := range dynamicReads {
		if rootClasses[root].class != classNarrowable {
			t.Errorf("%s is listed in dynamicReads but is not an N root", root)
		}
	}
}

// cutOverRootsIn reads the keys of the rootCutOver map literal out of the source of pdp/operation.go (the variable is
// not exported). A source with no such literal is an error, so a rename cannot leave the cell reading nothing.
func cutOverRootsIn(t *testing.T, path string) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var roots []string
	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.ValueSpec)
		if !ok || len(spec.Names) != 1 || spec.Names[0].Name != "rootCutOver" || len(spec.Values) != 1 {
			return true
		}
		literal, ok := spec.Values[0].(*ast.CompositeLit)
		if !ok {
			t.Fatalf("rootCutOver in %s is not a map literal", path)
		}
		found = true
		for _, element := range literal.Elts {
			pair, ok := element.(*ast.KeyValueExpr)
			if !ok {
				t.Fatalf("rootCutOver in %s holds an element that is not a key: value pair", path)
			}
			key, ok := pair.Key.(*ast.BasicLit)
			if !ok || key.Kind != token.STRING {
				t.Fatalf("rootCutOver in %s holds a key that is not a string literal", path)
			}
			root, err := strconv.Unquote(key.Value)
			if err != nil {
				t.Fatal(err)
			}
			roots = append(roots, root)
		}
		return false
	})
	if !found {
		t.Fatalf("no rootCutOver map literal in %s", path)
	}
	sort.Strings(roots)
	return roots
}

// Every root in the pdp cut-over registry (rootCutOver, the roots whose resolvers narrow every read to a repository
// allowlist) is a served root whose class is N: only a root whose every table carries a repository key can be narrowed.
// The registry is empty today, so the cell holds the tie for the first root put into it.
func TestEveryCutOverRootHasAClassThatAllowsTheCutOver(t *testing.T) {
	for _, root := range cutOverRootsIn(t, filepath.Join("..", "pdp", "operation.go")) {
		row, listed := rootClasses[root]
		switch {
		case !listed:
			t.Errorf("cut-over root %s has no class row", root)
		case row.class != classNarrowable:
			t.Errorf("cut-over root %s is classed %s (%s); only an N root can carry a repository allowlist", root, row.class, row.reason)
		}
	}
}

// The walk itself, over a fixture tree: a package-level string a function
// names, a function of another package, a method selected from a value of
// another package, and a table named at run time all reach the reads.
func TestRootCensusWalkReachesEveryReadShape(t *testing.T) {
	root := t.TempDir()
	write := func(path, text string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("internal/reader/reader.go", "package reader\n\n"+
		"const teamsQuery = `SELECT id FROM teams FINAL`\n\n"+
		"func Teams() string { return teamsQuery }\n\n"+
		"type Store struct{}\n\n"+
		"func (Store) PullRequests() string { return `SELECT id FROM git_pull_requests JOIN repos ON 1`}\n\n"+
		"func (Store) Named(table string) string { return \"SELECT 1 FROM %s\" + table }\n")
	write("internal/resolver/resolver.go", "package resolver\n\n"+
		"import \""+rootCensusModule+"internal/reader\"\n\n"+
		"func OnlyKeyed(s reader.Store) string { return s.PullRequests() }\n\n"+
		"func Mixed(s reader.Store) string { return reader.Teams() + s.PullRequests() }\n\n"+
		"func Dynamic(s reader.Store) string { return s.Named(\"x\") }\n\n"+
		"func Nothing() string { return \"SELECT 1\" }\n")
	tables := map[string]bool{"teams": false, "git_pull_requests": true, "repos": true}
	loader := newRootCensusLoader(t, root)
	pkg := loader.pkg(filepath.Join(root, "internal", "resolver"))
	cases := []struct {
		fn      string
		class   string
		keyed   []string
		unkeyed []string
		dynamic bool
	}{
		{"OnlyKeyed", classNarrowable, []string{"git_pull_requests", "repos"}, nil, false},
		{"Mixed", classMixed, []string{"git_pull_requests", "repos"}, []string{"teams"}, false},
		{"Dynamic", classOrgOnly, nil, nil, true},
		{"Nothing", classOrgOnly, nil, nil, false},
	}
	for _, c := range cases {
		fn, ok := pkg.funcs[c.fn]
		if !ok {
			t.Fatalf("fixture function %s not loaded", c.fn)
		}
		keyed, unkeyed, dynamic := readsOf(loader.reads(fn), tables)
		if strings.Join(keyed, ",") != strings.Join(c.keyed, ",") || strings.Join(unkeyed, ",") != strings.Join(c.unkeyed, ",") || dynamic != c.dynamic {
			t.Errorf("%s: keyed %v unkeyed %v dynamic %v; want %v %v %v", c.fn, keyed, unkeyed, dynamic, c.keyed, c.unkeyed, c.dynamic)
		}
		if got := readClass(keyed, unkeyed); got != c.class {
			t.Errorf("%s: class %s; want %s", c.fn, got, c.class)
		}
	}
}

// The served team view helpers count as a read of the table they name (CHAOS-14376): a literal or a same-package
// constant table argument is read, through a plain or a renamed import of rowview; any other argument fails closed.
func TestRootCensusReadsTheServedTeamViewHelpers(t *testing.T) {
	root := t.TempDir()
	write := func(path, text string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("internal/queryapi/rowview/rowview.go", "package rowview\n\n"+
		"func ServedTeamSource(table, where string) string { return \"(SELECT * FROM %[1]s FINAL)\" + table + where }\n\n"+
		"func ServedTeamPick(table, where string) string { return \"(SELECT * FROM %[1]s FINAL)\" + table + where }\n")
	write("internal/reader/reader.go", "package reader\n\n"+
		"import \""+rootCensusModule+"internal/queryapi/rowview\"\n"+
		"import rv \""+rootCensusModule+"internal/queryapi/rowview\"\n\n"+
		"const metrics = \"work_item_metrics_daily\"\n\n"+
		"var notConst = \"work_item_metrics_daily\"\n\n"+
		"func Literal() string { return \"SELECT 1 FROM \" + rowview.ServedTeamSource(\"work_item_metrics_daily\", \"1\") }\n\n"+
		"func Const() string { return \"SELECT 1 FROM \" + rowview.ServedTeamPick(metrics, \"1\") }\n\n"+
		"func Renamed() string { return \"SELECT 1 FROM \" + rv.ServedTeamSource(\"work_item_metrics_daily\", \"1\") }\n\n"+
		"func Variable() string { return rowview.ServedTeamSource(notConst, \"1\") }\n\n"+
		"func Parameter(table string) string { return rowview.ServedTeamPick(table, \"1\") }\n")
	tables := map[string]bool{"work_item_metrics_daily": false, "git_pull_requests": true}
	loader := newRootCensusLoader(t, root)
	pkg := loader.pkg(filepath.Join(root, "internal", "reader"))
	for _, c := range []struct {
		fn      string
		class   string
		refused bool
	}{
		{"Literal", classMixed, false},
		{"Const", classMixed, false},
		{"Renamed", classMixed, false},
		{"Variable", classOrgOnly, true},
		{"Parameter", classOrgOnly, true},
	} {
		loader.refused = nil
		fn, ok := pkg.funcs[c.fn]
		if !ok {
			t.Fatalf("fixture function %s not loaded", c.fn)
		}
		keyed, unkeyed, _ := readsOf(loader.reads(fn), tables)
		if got := readClass(keyed, unkeyed); got != c.class {
			t.Errorf("%s: class %s (keyed %v unkeyed %v); want %s", c.fn, got, keyed, unkeyed, c.class)
		}
		refused := len(loader.refused) == 1 && strings.HasSuffix(loader.refused[0], "use a literal or same-package const table name")
		if refused != c.refused || (!c.refused && len(loader.refused) != 0) {
			t.Errorf("%s: refused %v; want refused = %v", c.fn, loader.refused, c.refused)
		}
	}
}
