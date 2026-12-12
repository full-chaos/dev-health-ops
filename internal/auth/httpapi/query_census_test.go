package httpapi

import (
	"go/ast"
	"slices"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// queryReadRule reads every non-test file of the route trees, testdata too.
var queryReadRule = astcensus.Rule{
	Dirs:         []string{"internal/api", "internal/apiservice", "internal/auth", "internal/queryapi"},
	MinFiles:     500,
	Match:        matchQueryRead,
	KeepTestdata: true,
}

func matchQueryRead(_ *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	if kind := queryReadKind(call); kind != "" {
		return []string{kind}
	}
	return nil
}

// queryReadSites are the route reads that keep a net/url query parse, each
// with its reason. Every other route reads its query through Query.
var queryReadSites = map[string]astcensus.Row{
	astcensus.Key("internal/apiservice/acr/access.go", "principalAccessHandler", "ParseQuery(RawQuery)"): {
		Count: 1, Why: "Go-native acr route: an undecodable query or a ';' is refused 400 by design (access_test.go pins it)",
	},
	astcensus.Key("internal/auth/authapi/oauth.go", "oauthHandlers.authorize", "ParseQuery(RawQuery)"): {
		Count: 1, Why: "Go-native OAuth authorize: a query it cannot parse is refused invalid_request by design",
	},
	astcensus.Key("internal/auth/identity/saml/handlers.go", "decodeACS", "ParseForm"): {
		Count: 1, Why: "ACS binding body parse on a clone whose RawQuery is cleared: the URL query is never read",
	},
}

// Every non-test file of the route trees is scanned: a r.URL.Query(), a
// url.ParseQuery(r.URL.RawQuery), or a form parse (which reads the URL query
// too) outside queryReadSites fails, since net/url drops a pair holding an
// unescaped ';' or a bad escape that Starlette keeps.
func TestRouteQueryReadsGoThroughQuery(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, queryReadRule, queryReadSites)
}

func TestQueryReadCensusNamesAPlantedRead(t *testing.T) {
	const reads = "\t_ = r.URL.Query()\n\t_, _ = url.ParseQuery(r.URL.RawQuery)\n\t_ = r.ParseForm()\n\t_ = r.ParseMultipartForm(1)\n" +
		"\t_ = r.FormValue(\"a\")\n\t_ = r.PostFormValue(\"a\")\n"
	const notReads = "\t_ = r.URL.Query(1)\n\t_ = u.Query()\n\t_, _ = url.ParseQuery(raw)\n\t_, _ = other.ParseQuery(r.URL.RawQuery)\n" +
		"\t_, _ = url.ParseQuery(r.URL.RawQuery, x)\n\t_ = Query(r)\n\t_ = ParseForm()\n"
	root := plantCensusTree(t, map[string]string{
		"internal/api/a.go":                   "package a\n\nfunc (h handler) planted() {\n" + reads + notReads + "}\n",
		"internal/apiservice/s/testdata/t.go": "package t\n\nvar plantedData = func() { _ = r.URL.Query() }\n",
		"internal/auth/x/x_test.go":           "package x\n\nfunc plantedTest() {\n" + reads + "}\n",
		"internal/queryapi/q/q.go":            "package q\n\nfunc plantedForm() {\n\t_ = r.ParseForm()\n}\n",
		"internal/other/o.go":                 "package other\n\nfunc outside() {\n" + reads + "}\n",
	})
	rule := queryReadRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/api/a.go", "handler.planted", "FormValue") + ": found 1, no row",
		astcensus.Key("internal/api/a.go", "handler.planted", "ParseForm") + ": found 1, no row",
		astcensus.Key("internal/api/a.go", "handler.planted", "ParseMultipartForm") + ": found 1, no row",
		astcensus.Key("internal/api/a.go", "handler.planted", "ParseQuery(RawQuery)") + ": found 1, no row",
		astcensus.Key("internal/api/a.go", "handler.planted", "PostFormValue") + ": found 1, no row",
		astcensus.Key("internal/api/a.go", "handler.planted", "URL.Query()") + ": found 1, no row",
		astcensus.Key("internal/apiservice/s/testdata/t.go", "<decl>", "URL.Query()") + ": found 1, no row",
		astcensus.Key("internal/queryapi/q/q.go", "plantedForm", "ParseForm") + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func queryReadKind(call *ast.CallExpr) string {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	switch sel.Sel.Name {
	case "Query":
		if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "URL" && len(call.Args) == 0 {
			return "URL.Query()"
		}
	case "ParseQuery":
		if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "url" && len(call.Args) == 1 {
			if arg, ok := call.Args[0].(*ast.SelectorExpr); ok && arg.Sel.Name == "RawQuery" {
				return "ParseQuery(RawQuery)"
			}
		}
	case "ParseForm", "ParseMultipartForm", "FormValue", "PostFormValue":
		return sel.Sel.Name
	}
	return ""
}
