package server

import (
	"fmt"
	"go/ast"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// C1 (CHAOS-10864 PR-1): a REST handler must read its organization from claims.Scope, the scope the enforced PDP
// decision allowed, never from claims.OrgID. This census walks the REST route files and lists every use of
// claims.OrgID that is not an error, response or log sink, by file and the call (or statement) it feeds. Every
// handler is cut over (CHAOS-13089), so the list of allowed uses is empty.

var restScopeCensusFiles = []string{
	"quadrant_route.go", "heatmap_route.go", "sankey_route.go", "home_route.go", "opportunities_route.go",
	"filter_options_route.go", "investment_route.go", "investment_explain_route.go", "drilldown_prs_route.go",
	"drilldown_issues_route.go", "workunits_route.go", "workunit_explain_route.go", "people_route.go",
	"people_summary_route.go", "people_metric_route.go", "people_drilldown_prs_route.go",
	"people_drilldown_issues_route.go", "explain_route.go", "flame_route.go", "flame_aggregated_route.go",
}

// restScopeNotCutOver is every non-sink use of claims.OrgID, keyed by astcensus.Key. Every handler is cut over, so it is
// empty; a new non-sink use fails the census.
var restScopeNotCutOver = map[string]astcensus.Row{}

// restScopeSink reports a callee that only answers, logs or admits: it serves no data of the organization.
func restScopeSink(callee string) bool {
	switch {
	case strings.HasPrefix(callee, "write"), callee == "admitModel",
		strings.HasPrefix(callee, "log."), strings.HasPrefix(callee, "slog."):
		return true
	}
	return false
}

const restScopeDir = "internal/queryapi/server"

func restScopeRule(read map[string]bool) astcensus.Rule {
	listed := map[string]bool{}
	for _, name := range restScopeCensusFiles {
		listed[name] = true
	}
	skip := func(rel string) bool {
		name := path.Base(rel)
		if !listed[name] {
			return true
		}
		read[name] = true
		return false
	}
	return astcensus.Rule{
		Dirs:     []string{restScopeDir},
		SkipDir:  func(rel string) bool { return rel != restScopeDir },
		Skip:     skip,
		MinFiles: len(restScopeCensusFiles),
		Match:    matchRESTScopeOrgID,
	}
}

func matchRESTScopeOrgID(_ *ast.File, stack []ast.Node) []string {
	sel, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "OrgID" {
		return nil
	}
	if x, ok := ast.Unparen(sel.X).(*ast.Ident); !ok || x.Name != "claims" {
		return nil
	}
	if target := restScopeTarget(stack); target != "" {
		return []string{"claims.OrgID feeds " + target}
	}
	return nil
}

func TestRESTHandlersReadTheOrganizationFromTheScope(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	read := map[string]bool{}
	astcensus.Check(t, root, restScopeRule(read), restScopeNotCutOver)
	for _, name := range restScopeCensusFiles {
		if !read[name] {
			t.Fatalf("the census did not read %s (read %v)", name, read)
		}
	}
}

func TestRESTScopeCensusNamesAPlantedNonSinkUse(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, filepath.FromSlash(restScopeDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	listed := "package server\n\nfunc PlantedRead(h *handler, claims auth.Claims) {\n\t_, _ = h.store.Read(ctx, claims.OrgID)\n}\n\n" +
		"func PlantedSink(w http.ResponseWriter, claims auth.Claims) {\n\twriteJSON(w, claims.OrgID)\n}\n"
	unlisted := "package server\n\nfunc OtherRead(h *handler, claims auth.Claims) {\n\t_, _ = h.store.Read(ctx, claims.OrgID)\n}\n"
	for name, src := range map[string]string{"quadrant_route.go": listed, "other_route.go": unlisted} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := restScopeRule(map[string]bool{})
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, map[string]astcensus.Row{})
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key(restScopeDir+"/quadrant_route.go", "PlantedRead", "claims.OrgID feeds h.store.Read")
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}

// restScopeTarget names what a claims.OrgID use feeds: the nearest enclosing call, or the statement that holds it.
// "" is a sink.
func restScopeTarget(stack []ast.Node) string {
	for i := len(stack) - 2; i >= 0; i-- {
		switch node := stack[i].(type) {
		case *ast.CallExpr:
			callee := restScopeCallee(node.Fun)
			if restScopeSink(callee) {
				return ""
			}
			return callee
		case *ast.AssignStmt:
			return "assign"
		case *ast.ValueSpec:
			return "var"
		case *ast.ReturnStmt:
			return "return"
		case *ast.BinaryExpr:
			return "compare"
		case ast.Stmt:
			return fmt.Sprintf("%T", node)
		}
	}
	return "file"
}

func restScopeCallee(fun ast.Expr) string {
	fun = ast.Unparen(fun)
	switch f := fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return restScopeCallee(f.X) + "." + f.Sel.Name
	case *ast.CallExpr:
		return restScopeCallee(f.Fun) + "()"
	case *ast.IndexExpr:
		return restScopeCallee(f.X)
	case *ast.FuncLit:
		return "func"
	}
	return fmt.Sprintf("%T", fun)
}

func TestRESTScopeCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"plain control", "_, _ = h.store.Read(ctx, claims.OrgID)", "claims.OrgID feeds h.store.Read"},
		{"parenthesized base", "_, _ = h.store.Read(ctx, (claims).OrgID)", "claims.OrgID feeds h.store.Read"},
		{"parenthesized callee", "_, _ = (h.store.Read)(ctx, claims.OrgID)", "claims.OrgID feeds h.store.Read"},
		{"parenthesized callee receiver", "_, _ = (h.store).Read(ctx, claims.OrgID)", "claims.OrgID feeds h.store.Read"},
		{"plain type assertion callee control", "_ = h.(func(string) string)(claims.OrgID)", "claims.OrgID feeds *ast.TypeAssertExpr"},
		{"parenthesized type assertion callee", "_ = (h.(func(string) string))(claims.OrgID)", "claims.OrgID feeds *ast.TypeAssertExpr"},
		{"parenthesized sink callee", "(writeJSON)(w, claims.OrgID)", ""},
		{"other base control", "_, _ = h.store.Read(ctx, (other).OrgID)", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, filepath.FromSlash(restScopeDir))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package server\n\nfunc Planted(h *handler, claims auth.Claims) {\n\t" + tc.body + "\n}\n"
			if err := os.WriteFile(filepath.Join(dir, "quadrant_route.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := restScopeRule(map[string]bool{})
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, map[string]astcensus.Row{})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			key := astcensus.Key(restScopeDir+"/quadrant_route.go", "Planted", tc.want)
			if len(problems) != 1 || !strings.Contains(problems[0], key) {
				t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
			}
		})
	}
}
