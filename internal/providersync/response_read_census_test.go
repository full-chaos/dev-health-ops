package providersync

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

var responseReadDirs = []string{"internal/providersync", "internal/scheduler/sync", "internal/providerfoundation"}

// A 2xx body read or decode outside the response helpers has no route template:
// its failure prints no route=. Every read goes through providerfoundation.ReadResponseBody
// (or a decodePage walker) so a failure is a ProviderError that names the route.
var responseReadRule = astcensus.Rule{
	Dirs: responseReadDirs,
	Skip: func(rel string) bool {
		return !slicesContains(responseReadDirs, path.Dir(rel))
	},
	MinFiles: 50,
	Match:    matchBodyRead,
}

func slicesContains(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func matchBodyRead(_ *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	selector, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	pkg, ok := ast.Unparen(selector.X).(*ast.Ident)
	if !ok || !((pkg.Name == "io" && selector.Sel.Name == "ReadAll") || (pkg.Name == "json" && selector.Sel.Name == "NewDecoder") || (pkg.Name == "io" && selector.Sel.Name == "Copy")) {
		return nil
	}
	if pkg.Name == "io" && selector.Sel.Name == "Copy" && len(call.Args) > 0 && isIODiscard(ast.Unparen(call.Args[0])) {
		return nil // a drain into io.Discard reads no payload
	}
	reads := false
	ast.Inspect(call, func(inner ast.Node) bool {
		if field, ok := inner.(*ast.SelectorExpr); ok && field.Sel.Name == "Body" {
			reads = true
		}
		return true
	})
	if !reads {
		return nil
	}
	return []string{"read " + pkg.Name + "." + selector.Sel.Name + " of a Body"}
}

func isIODiscard(expr ast.Expr) bool {
	selector, ok := ast.Unparen(expr).(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Discard" {
		return false
	}
	pkg, ok := ast.Unparen(selector.X).(*ast.Ident)
	return ok && pkg.Name == "io"
}

// responseReadSites are the providerfoundation reads of a response body on purpose: the helpers themselves, the page
// decoders, the HTTP client's own error classification, and the credential and OAuth exchanges that carry no route template.
var responseReadSites = map[string]astcensus.Row{
	astcensus.Key("internal/providerfoundation/response_read.go", "ReadResponseBodyWith", "read io.ReadAll of a Body"): {
		Count: 1, Why: "the response helper itself",
	},
	astcensus.Key("internal/providerfoundation/pagination.go", "decodeJSONObject", "read io.ReadAll of a Body"): {
		Count: 1, Why: "page decoder: reads through the size cap the helpers set",
	},
	astcensus.Key("internal/providerfoundation/pagination.go", "decodePageTotal", "read io.ReadAll of a Body"): {
		Count: 1, Why: "page decoder: reads through the size cap the helpers set",
	},
	astcensus.Key("internal/providerfoundation/http.go", "HTTPClient.doRequest", "read io.ReadAll of a Body"): {
		Count: 1, Why: "the HTTP client's own error classification",
	},
	astcensus.Key("internal/providerfoundation/clients.go", "GitHubAppAuth.installationToken", "read json.NewDecoder of a Body"): {
		Count: 1, Why: "credential exchange (GitHub App installation token) with no route template",
	},
	astcensus.Key("internal/providerfoundation/clients.go", "PagerDutyClientCredentialsAuth.accessToken", "read json.NewDecoder of a Body"): {
		Count: 1, Why: "credential exchange (PagerDuty OAuth client-credentials token) with no route template",
	},
	astcensus.Key("internal/providerfoundation/pagerduty_oauth.go", "PagerDutyOAuthHydrator.refreshTokens", "read json.NewDecoder of a Body"): {
		Count: 1, Why: "OAuth exchange with no route template",
	},
	astcensus.Key("internal/providerfoundation/pagerduty_oauth_callback.go", "postPagerDutyTokenForm", "read io.ReadAll of a Body"): {
		Count: 1, Why: "OAuth exchange with no route template",
	},
	astcensus.Key("internal/providerfoundation/pagerduty_credential_validation.go", "pagerDutyDo", "read io.ReadAll of a Body"): {
		Count: 1, Why: "credential validation read of a connection test, no route template",
	},
}

func TestNoProviderResponseBodyReadBypassesTheRouteHelpers(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, responseReadRule, responseReadSites)
}

func responseBodyReadCount(t *testing.T, source string) int {
	t.Helper()
	root := t.TempDir()
	for _, rel := range responseReadDirs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(rel)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "internal", "providersync", "fixture.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := responseReadRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return len(problems)
}

func TestResponseBodyReadDetectorFlagsRawReads(t *testing.T) {
	for source, want := range map[string]int{
		"io.ReadAll(io.LimitReader(response.Body, 10))":     1,
		"json.NewDecoder(response.Body).Decode(&v)":         1,
		"json.NewDecoder(io.LimitReader(resp.Body, 9))":     1,
		"io.Copy(io.Discard, response.Body)":                0,
		"io.Copy(&buffer, response.Body)":                   1,
		"io.Copy(file, resp.Body)":                          1,
		"io.Copy(io.Discard, reader)":                       0,
		"io.ReadAll(reader)":                                0,
		"json.NewDecoder(bytes.NewReader(raw)).Decode(&v)":  0,
		"providerfoundation.ReadResponseBody(response, 10)": 0,
	} {
		file := "package p\n\nfunc f() {\n\t_, _ = " + source + "\n}\n"
		if got := responseBodyReadCount(t, file); got != want {
			t.Errorf("%s: detector counts %d, want %d", source, got, want)
		}
	}
}

func TestResponseBodyReadDetectorSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   int
	}{
		{"(io.ReadAll)(resp.Body)", 1},
		{"(io).ReadAll(resp.Body)", 1},
		{"(json.NewDecoder)(resp.Body).Decode(&v)", 1},
		{"io.Copy((io.Discard), resp.Body)", 0},
		{"io.Copy(io.Discard, (resp).Body)", 0},
		{"io.Copy(file, (resp).Body)", 1},
		{"io.ReadAll((resp).Body)", 1},
	} {
		file := "package p\n\nfunc f() {\n\t_, _ = " + tc.source + "\n}\n"
		if got := responseBodyReadCount(t, file); got != tc.want {
			t.Errorf("%s: detector counts %d, want %d", tc.source, got, tc.want)
		}
	}
}

var responseReadDirFloors = map[string]int{
	"internal/providersync":       200,
	"internal/scheduler/sync":     20,
	"internal/providerfoundation": 20,
}

func pinProblems(root string, rule astcensus.Rule) []string {
	dirs := make([]string, 0, len(responseReadDirFloors))
	for dir := range responseReadDirFloors {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	var out []string
	for _, dir := range rule.Dirs {
		if _, ok := responseReadDirFloors[dir]; !ok {
			out = append(out, dir+": no floor")
		}
	}
	for _, dir := range dirs {
		if !slicesContains(rule.Dirs, dir) {
			out = append(out, dir+": not a dir of the census rule")
			continue
		}
		one := rule
		one.Dirs = []string{dir}
		_, files, err := astcensus.Scan(root, one)
		if err != nil {
			out = append(out, dir+": "+err.Error())
			continue
		}
		if files < responseReadDirFloors[dir] {
			out = append(out, fmt.Sprintf("%s: scanned %d files, want at least %d", dir, files, responseReadDirFloors[dir]))
		}
	}
	return out
}

func TestResponseReadDirPinFailsOnARuleDirWithoutAFloor(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	rule := responseReadRule
	rule.Dirs = append(append([]string{}, responseReadDirs...), "internal/unpinned")
	problems := pinProblems(root, rule)
	if len(problems) != 1 || !strings.Contains(problems[0], "internal/unpinned") {
		t.Errorf("problems = %q, want one naming internal/unpinned", problems)
	}
}

func TestResponseReadCensusReadsEachListedDir(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range pinProblems(root, responseReadRule) {
		t.Error(problem)
	}
}

func TestResponseReadDirPinFailsWhenADirIsDropped(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	for dir := range responseReadDirFloors {
		rule := responseReadRule
		rule.Dirs = nil
		for _, kept := range responseReadDirs {
			if kept != dir {
				rule.Dirs = append(rule.Dirs, kept)
			}
		}
		problems := pinProblems(root, rule)
		if len(problems) != 1 || !strings.Contains(problems[0], dir) {
			t.Errorf("dropping %s: problems = %q, want one naming it", dir, problems)
		}
	}
}

// graphQLErrorsAllowedFiles hold GraphQL `errors` reads that return a verdict
// or a bool, never an error, or that define the helpers.
var graphQLErrorsAllowedFiles = map[string]string{
	"response_read.go":    "defines the response helpers",
	"response_graphql.go": "defines the GraphQL helpers",
	"linear_absence.go":   "classifiers return a SnapshotAbsence verdict, not an error",
}

var graphQLHelperNames = map[string]bool{
	"ResponseGraphQL": true, "GraphQLShapeFailure": true,
	"ResponseFailure": true, "ResponseShape": true, "ResponseInvalid": true,
}

func isGraphQLSentinel(expr ast.Expr) bool {
	switch value := expr.(type) {
	case *ast.Ident:
		return value.Name == "ErrGraphQLResponse" || value.Name == "ErrGraphQLComplexity"
	case *ast.SelectorExpr:
		return value.Sel.Name == "ErrGraphQLResponse" || value.Sel.Name == "ErrGraphQLComplexity"
	}
	return false
}

func calleeName(call *ast.CallExpr) string {
	switch fun := ast.Unparen(call.Fun).(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		return fun.Sel.Name
	}
	return ""
}

func mentionsGraphQLErrors(expr ast.Expr) bool {
	found := false
	ast.Inspect(expr, func(node ast.Node) bool {
		switch value := node.(type) {
		case *ast.SelectorExpr:
			found = found || value.Sel.Name == "Errors"
		case *ast.CallExpr:
			found = found || calleeName(value) == "graphQLErrors"
		case *ast.BasicLit:
			found = found || value.Value == `"errors"`
		}
		return true
	})
	return found
}

func callsGraphQLHelper(node ast.Node) bool {
	found := false
	ast.Inspect(node, func(inner ast.Node) bool {
		if call, ok := inner.(*ast.CallExpr); ok {
			name := calleeName(call)
			found = found || name == "ResponseGraphQL" || name == "GraphQLShapeFailure"
		}
		return true
	})
	return found
}

func returnsNonLiteralError(block *ast.BlockStmt) bool {
	found := false
	ast.Inspect(block, func(node ast.Node) bool {
		if ret, ok := node.(*ast.ReturnStmt); ok && len(ret.Results) > 0 {
			switch last := ast.Unparen(ret.Results[len(ret.Results)-1]).(type) {
			case *ast.Ident:
				found = found || (last.Name != "nil" && last.Name != "true" && last.Name != "false")
			case *ast.SelectorExpr, *ast.CallExpr:
				found = true
			}
		}
		return true
	})
	return found
}

func graphQLErrorReturnSites(t *testing.T, name string, source []byte) []string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, source, 0)
	if err != nil {
		t.Fatal(err)
	}
	var sites []string
	var walk func(node ast.Node, allowed bool)
	walk = func(node ast.Node, allowed bool) {
		ast.Inspect(node, func(inner ast.Node) bool {
			if inner == node {
				return true
			}
			switch value := inner.(type) {
			case *ast.GenDecl:
				return false // a var declaration of the sentinel itself
			case *ast.FuncLit:
				// a cause func (func(error) error) returns the sentinel as a cause
				if value.Type.Results != nil && len(value.Type.Params.List) == 1 && len(value.Type.Results.List) == 1 {
					walk(value.Body, true)
					return false
				}
			case *ast.CallExpr:
				if name := calleeName(value); graphQLHelperNames[name] || name == "Is" { // errors.Is reads a sentinel, it does not return one
					return false
				}
			case *ast.IfStmt:
				if mentionsGraphQLErrors(value.Cond) && returnsNonLiteralError(value.Body) && !callsGraphQLHelper(value.Body) {
					sites = append(sites, fmt.Sprintf("errors-branch@%d", fset.Position(value.Pos()).Line))
				}
			case *ast.Ident, *ast.SelectorExpr:
				if !allowed && isGraphQLSentinel(value.(ast.Expr)) {
					sites = append(sites, fmt.Sprintf("bare-sentinel@%d", fset.Position(value.Pos()).Line))
					return false
				}
			}
			return true
		})
	}
	walk(file, false)
	return sites
}

// A GraphQL `errors` array in a 2xx fails with a route. Every such return goes
// through providerfoundation.ResponseGraphQL (response in scope) or
// GraphQLShapeFailure (no response), so the error names route= and keeps its sentinel.
var graphQLErrorsDirs = []string{"internal/providersync", "internal/scheduler/sync", "internal/providerfoundation"}

// graphQLScan lists the GraphQL errors return sites of the production files of dirs, and how many files each dir gave.
func graphQLScan(t *testing.T, root string, dirs []string) ([]string, map[string]int) {
	t.Helper()
	var offenders []string
	counts := map[string]int{}
	for _, dir := range dirs {
		names, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(dir), "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			if strings.HasSuffix(name, "_test.go") || graphQLErrorsAllowedFiles[filepath.Base(name)] != "" {
				continue
			}
			source, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			counts[dir]++
			for _, site := range graphQLErrorReturnSites(t, name, source) {
				offenders = append(offenders, path.Join(dir, filepath.Base(name))+": "+site)
			}
		}
	}
	return offenders, counts
}

func graphQLErrorsPinProblems(dirs []string, counts map[string]int) []string {
	var out []string
	for _, dir := range dirs {
		if _, ok := responseReadDirFloors[dir]; !ok {
			out = append(out, dir+": no floor")
		}
	}
	floorDirs := make([]string, 0, len(responseReadDirFloors))
	for dir := range responseReadDirFloors {
		floorDirs = append(floorDirs, dir)
	}
	sort.Strings(floorDirs)
	for _, dir := range floorDirs {
		if !slicesContains(dirs, dir) {
			out = append(out, dir+": not a dir of the GraphQL errors census")
			continue
		}
		if counts[dir] < responseReadDirFloors[dir] {
			out = append(out, fmt.Sprintf("%s: scanned %d files, want at least %d", dir, counts[dir], responseReadDirFloors[dir]))
		}
	}
	return out
}

// A GraphQL `errors` array in a 2xx fails with a route. Every such return goes
// through providerfoundation.ResponseGraphQL (response in scope) or
// GraphQLShapeFailure (no response), so the error names route= and keeps its sentinel.
func TestNoGraphQLErrorsReturnBypassesTheRouteHelpers(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	offenders, counts := graphQLScan(t, root, graphQLErrorsDirs)
	files := 0
	for _, n := range counts {
		files += n
	}
	if files < 50 {
		t.Fatalf("scanned %d files; the census must see providersync, scheduler/sync and providerfoundation", files)
	}
	sort.Strings(offenders)
	if len(offenders) > 0 {
		t.Fatalf("GraphQL errors return outside the route helpers:\n%s", strings.Join(offenders, "\n"))
	}
}

func TestGraphQLErrorsCensusReadsEachListedDir(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	_, counts := graphQLScan(t, root, graphQLErrorsDirs)
	for _, problem := range graphQLErrorsPinProblems(graphQLErrorsDirs, counts) {
		t.Error(problem)
	}
}

func TestGraphQLErrorsDirPinFailsWhenADirIsDropped(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	_, counts := graphQLScan(t, root, graphQLErrorsDirs)
	for dir, floor := range responseReadDirFloors {
		var kept []string
		for _, listed := range graphQLErrorsDirs {
			if listed != dir {
				kept = append(kept, listed)
			}
		}
		if problems := graphQLErrorsPinProblems(kept, counts); len(problems) != 1 || !strings.Contains(problems[0], dir) {
			t.Errorf("dropping %s: problems = %q, want one naming it", dir, problems)
		}
		thin := map[string]int{}
		for listed, n := range counts {
			thin[listed] = n
		}
		thin[dir] = floor - 1
		if problems := graphQLErrorsPinProblems(graphQLErrorsDirs, thin); len(problems) != 1 || !strings.Contains(problems[0], dir) {
			t.Errorf("%s under its floor: problems = %q, want one naming it", dir, problems)
		}
	}
}

func TestGraphQLErrorsDirPinFailsOnADirWithoutAFloor(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	_, counts := graphQLScan(t, root, graphQLErrorsDirs)
	dirs := append(append([]string{}, graphQLErrorsDirs...), "internal/unpinned")
	if problems := graphQLErrorsPinProblems(dirs, counts); len(problems) != 1 || !strings.Contains(problems[0], "internal/unpinned") {
		t.Errorf("problems = %q, want one naming internal/unpinned", problems)
	}
}

func TestGraphQLErrorsReturnDetectorFlagsBareReturns(t *testing.T) {
	for body, want := range map[string]int{
		"return providerfoundation.ErrGraphQLResponse":                                               1,
		"return nil, ErrGraphQLComplexity":                                                           1,
		"return finish(result, providerfoundation.ErrGraphQLResponse)":                               1,
		"return providerfoundation.ResponseGraphQL(r, providerfoundation.ErrGraphQLResponse)":        0,
		"return providerfoundation.GraphQLShapeFailure(\"/graphql\", ErrGraphQLResponse)":            0,
		"return providerfoundation.ResponseShape(r, providerfoundation.ErrGraphQLResponse)":          0,
		"cause := func(error) error { return providerfoundation.ErrGraphQLResponse }; _ = cause":     0,
		"if len(envelope.Errors) > 0 { return nil, errBoom }":                                        1,
		"if len(envelope.Errors) > 0 { return nil, providerfoundation.ResponseGraphQL(r, errBoom) }": 0,
		"_ = errors.Is(err, providerfoundation.ErrGraphQLResponse)":                                  0,
		"if len(envelope.Errors) > 0 { return false }":                                               0,
	} {
		file := "package p\n\nfunc f() error {\n\t" + body + "\n\treturn nil\n}\n"
		if got := len(graphQLErrorReturnSites(t, "fixture.go", []byte(file))); got != want {
			t.Errorf("%s: detector counts %d, want %d", body, got, want)
		}
	}
}

func TestGraphQLErrorsReturnDetectorSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		body string
		want int
	}{
		{"if len(envelope.Errors) > 0 { return (errBoom) }", 1},
		{"if len(envelope.Errors) > 0 { return nil, (errBoom) }", 1},
		{"if len(envelope.Errors) > 0 { return nil, ((providerfoundation.ErrBoom)) }", 1},
		{"if len((envelope).Errors) > 0 { return nil, errBoom }", 1},
		{"if (graphQLErrors)(body) { return errBoom }", 1},
		{"if len(envelope.Errors) > 0 { return nil, (providerfoundation.ResponseGraphQL)(r, errBoom) }", 0},
		{"return (providerfoundation.ResponseGraphQL)(r, providerfoundation.ErrGraphQLResponse)", 0},
		{"return nil, (providerfoundation.ErrGraphQLResponse)", 1},
		{"if len(envelope.Errors) > 0 { return (false) }", 0},
		{"if len(envelope.Errors) > 0 { return (nil) }", 0},
	} {
		file := "package p\n\nfunc f() error {\n\t" + tc.body + "\n\treturn nil\n}\n"
		if got := len(graphQLErrorReturnSites(t, "fixture.go", []byte(file))); got != tc.want {
			t.Errorf("%s: detector counts %d, want %d", tc.body, got, tc.want)
		}
	}
}
