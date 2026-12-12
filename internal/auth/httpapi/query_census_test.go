package httpapi

import (
	"go/ast"
	"slices"
	"strconv"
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
	sel, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	if kind := queryReadKind(sel, calleeOf(stack)); kind != "" {
		return []string{kind}
	}
	return nil
}

// calleeOf is the call whose callee is the node on top of stack, through the parentheses around it; nil when the node is
// held as a value.
func calleeOf(stack []ast.Node) *ast.CallExpr {
	top := len(stack) - 1
	for top > 0 {
		if _, ok := stack[top-1].(*ast.ParenExpr); !ok {
			break
		}
		top--
	}
	if top == 0 {
		return nil
	}
	if call, ok := stack[top-1].(*ast.CallExpr); ok && call.Fun == stack[top] {
		return call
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

// queryReadKind is the kind of a selector, called (call is its call) or held as a value (call is nil). A value carries
// no arguments, so it counts: a method value of URL.Query or url.ParseQuery is a read the census cannot clear.
func queryReadKind(sel *ast.SelectorExpr, call *ast.CallExpr) string {
	switch sel.Sel.Name {
	case "Query":
		recv, star := receiverOf(sel.X)
		if inner, ok := recv.(*ast.SelectorExpr); ok && inner.Sel.Name == "URL" && (call == nil || len(call.Args) == 0 || star) {
			return "URL.Query()"
		}
	case "ParseQuery":
		if pkg, ok := ast.Unparen(sel.X).(*ast.Ident); ok && pkg.Name == "url" {
			if call == nil {
				return "ParseQuery(RawQuery)"
			}
			if len(call.Args) == 1 {
				if arg, ok := ast.Unparen(call.Args[0]).(*ast.SelectorExpr); ok && arg.Sel.Name == "RawQuery" {
					return "ParseQuery(RawQuery)"
				}
			}
		}
	case "ParseForm", "ParseMultipartForm", "FormValue", "PostFormValue":
		return sel.Sel.Name
	}
	return ""
}

// receiverOf is x without its parentheses and dereferences; star is true when it had a dereference: (*url.URL).Query is a
// method expression, whose first argument is the receiver, so its arguments are not the method's.
func receiverOf(x ast.Expr) (recv ast.Expr, star bool) {
	for {
		switch n := x.(type) {
		case *ast.ParenExpr:
			x = n.X
		case *ast.StarExpr:
			x, star = n.X, true
		default:
			return x, star
		}
	}
}

func TestQueryReadCensusNamesEveryReferenceForm(t *testing.T) {
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"URL.Query method value", "q := r.URL.Query\n\t_ = q()", "URL.Query()", 1},
		{"URL.Query passed value", "use(r.URL.Query)", "URL.Query()", 1},
		{"URL.Query call and value", "_ = r.URL.Query()\n\tuse(r.URL.Query)", "URL.Query()", 2},
		{"ParseQuery method value", "f := url.ParseQuery\n\t_, _ = f(raw)", "ParseQuery(RawQuery)", 1},
		{"ParseQuery passed value", "use(url.ParseQuery)", "ParseQuery(RawQuery)", 1},
		{"ParseQuery call and value", "_, _ = url.ParseQuery(r.URL.RawQuery)\n\tuse(url.ParseQuery)", "ParseQuery(RawQuery)", 2},
		{"ParseForm method value", "f := r.ParseForm\n\t_ = f()", "ParseForm", 1},
		{"ParseForm call and value", "_ = r.ParseForm()\n\tuse(r.ParseForm)", "ParseForm", 2},
		{"FormValue passed value", "use(r.FormValue)", "FormValue", 1},
		{"ParseMultipartForm passed value", "use(r.ParseMultipartForm)", "ParseMultipartForm", 1},
		{"PostFormValue passed value", "use(r.PostFormValue)", "PostFormValue", 1},
		{"other Query value control", "use(u.Query)", "", 0},
		{"other package ParseQuery value control", "use(other.ParseQuery)", "", 0},
		{"ParseQuery of a variable control", "_, _ = url.ParseQuery(raw)", "", 0},
		{"unqualified Query control", "_ = Query(r)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				"internal/api/a.go": "package a\n\nfunc (h handler) planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := queryReadRule
			rule.Dirs = []string{"internal/api"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/api/a.go", "handler.planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}

func TestQueryReadCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized URL.Query callee", "_ = (r.URL.Query)()", "URL.Query()", 1},
		{"parenthesized URL base", "_ = (r.URL).Query()", "URL.Query()", 1},
		{"parenthesized callee of a parenthesized base", "_ = ((r.URL).Query)()", "URL.Query()", 1},
		{"URL.Query method expression called", "_ = (*url.URL).Query(u)", "URL.Query()", 1},
		{"URL.Query method expression value", "use((*url.URL).Query)", "URL.Query()", 1},
		{"dereferenced URL base", "_ = (*r.URL).Query()", "URL.Query()", 1},
		{"parenthesized url package", "_, _ = (url).ParseQuery(r.URL.RawQuery)", "ParseQuery(RawQuery)", 1},
		{"parenthesized ParseQuery callee", "_, _ = (url.ParseQuery)(r.URL.RawQuery)", "ParseQuery(RawQuery)", 1},
		{"parenthesized RawQuery argument", "_, _ = url.ParseQuery((r.URL.RawQuery))", "ParseQuery(RawQuery)", 1},
		{"parenthesized ParseQuery callee of a variable control", "_, _ = (url.ParseQuery)(raw)", "", 0},
		{"parenthesized url package of a variable control", "_, _ = (url).ParseQuery(raw)", "", 0},
		{"parenthesized other package control", "_, _ = (other).ParseQuery(r.URL.RawQuery)", "", 0},
		{"parenthesized other Query control", "_ = (u.Query)()", "", 0},
		{"other method expression control", "_ = (*other.T).Query(u)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				"internal/api/a.go": "package a\n\nfunc (h handler) planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := queryReadRule
			rule.Dirs = []string{"internal/api"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.found == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			want := astcensus.Key("internal/api/a.go", "handler.planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"
			if len(problems) != 1 || problems[0] != want {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
