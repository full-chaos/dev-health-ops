package httpguard

import (
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// Every Go client that sends a credential and may be sent to another origin uses the ONE origin rule of origin.go.
// Two guards, both over production code:
//
//  1. No package compares the scheme, host or port of two URLs by itself (an `a.Host != b.Host` beside the shared rule is a
//     second definition that drifts: case, default port, IP spelling). Only this package may.
//  2. Every row of redirect_sites.tsv whose class says the client lets a credential-bearing request follow or refuse
//     by origin (guarded, drops-credential, custom-policy) names a file that reaches the shared rule: it calls httpguard
//     or providerfoundation.DropCredentialsOnHostChange (which strips through httpguard). A new such client with a
//     private rule has no such reference and FAILS here; a never-follows row needs no origin rule and is not asked for one.

// refusesEveryRedirect are rows of the origin classes whose policy refuses every redirect, so no origin rule is needed.
var refusesEveryRedirect = map[string]string{
	"internal/goapiproof/legclient.go": "CheckRedirect returns errRedirectRefused for every hop",
}

var originFields = map[string]bool{"Host": true, "Scheme": true, "Hostname": true, "Port": true}

func originSelector(e ast.Expr) bool {
	e = ast.Unparen(e)
	if call, ok := e.(*ast.CallExpr); ok {
		e = call.Fun
	}
	sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
	return ok && originFields[sel.Sel.Name]
}

// originRule counts the production URL origin comparisons outside httpguard and testsupport (use httpguard.SameOrigin),
// and every import of net/http/cookiejar (a client with a Jar adds cookies after CheckRedirect has stripped them, which
// the origin rule cannot undo).
var originRule = astcensus.Rule{
	Dirs: []string{"internal"},
	Skip: func(rel string) bool {
		return strings.HasPrefix(rel, "internal/httpguard/") || strings.HasPrefix(rel, "internal/testsupport/")
	},
	MinFiles: 500,
	Match:    matchOriginSite,
}

func matchOriginSite(_ *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.BinaryExpr:
		if (n.Op == token.EQL || n.Op == token.NEQ) && originSelector(n.X) && originSelector(n.Y) {
			return []string{"compare URL origin"}
		}
	case *ast.ImportSpec:
		if path, err := strconv.Unquote(n.Path.Value); err == nil && path == "net/http/cookiejar" {
			return []string{"import net/http/cookiejar"}
		}
	}
	return nil
}

// notAnOriginRule are the production sites that compare a Host, Port or Scheme field and are not a credential origin rule.
var notAnOriginRule = map[string]astcensus.Row{
	astcensus.Key("internal/platform/config/config_dsn.go", "parseWithDriver", "compare URL origin"): {
		Count: 2, Why: "database endpoint count (host and port of a DSN fallback), not a URL",
	},
	astcensus.Key("internal/storage/postgres/runtime.go", "sameEndpoint", "compare URL origin"): {
		Count: 2, Why: "database endpoint equality (pgx config), not a URL",
	},
}

func TestNoPackageComparesURLOriginsByItself(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, originRule, notAnOriginRule)
}

func TestOriginCensusNamesAPlantedSite(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "x")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	compare := "package x\n\nimport \"net/url\"\n\nfunc Planted(a, b *url.URL) bool { return a.Host == b.Host }\n"
	jar := "package x\n\nimport _ \"net/http/cookiejar\"\n"
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(compare), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "jar.go"), []byte(jar), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := originRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key("internal/x/x.go", "Planted", "compare URL origin"),
		astcensus.Key("internal/x/jar.go", "<decl>", "import net/http/cookiejar"),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}

func TestOriginCensusNamesARawStringCookiejarImport(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "x")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package x\n\nimport _ `net/http/cookiejar`\n"
	if err := os.WriteFile(filepath.Join(dir, "jar.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := originRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := astcensus.Key("internal/x/jar.go", "<decl>", "import net/http/cookiejar")
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}

func TestEveryOriginRuleClientReachesTheSharedRule(t *testing.T) {
	rows, err := os.ReadFile("redirect_sites.tsv")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, line := range strings.Split(string(rows), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cols := strings.Split(line, "\t")
		if len(cols) < 5 {
			continue
		}
		switch cols[4] {
		case "guarded", "drops-credential", "custom-policy":
		default:
			continue
		}
		source, err := os.ReadFile(filepath.Join(moduleRootRel, cols[0]))
		if err != nil {
			t.Errorf("%s: %v", cols[0], err)
			continue
		}
		if _, exempt := refusesEveryRedirect[cols[0]]; exempt {
			continue
		}
		text := string(source)
		if !strings.Contains(text, "httpguard.") && !strings.Contains(text, "DropCredentialsOnHostChange") {
			t.Errorf("%s (%s, %s): class %s but the file never reaches the shared origin rule", cols[0], cols[1], cols[2], cols[4])
		}
		checked++
	}
	if checked < 8 {
		t.Fatalf("checked only %d rows: the guard measured nothing", checked)
	}
}

func TestOriginCensusSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name string
		expr string
		want int
	}{
		{"plain control", "a.Host == b.Host", 1},
		{"left operand", "(a.Host) == b.Host", 1},
		{"right operand", "a.Host != (b.Host)", 1},
		{"both operands doubled", "((a.Host)) != ((b.Host))", 1},
		{"parenthesized call", "(a.Hostname()) == b.Hostname()", 1},
		{"parenthesized callee", "(a.Hostname)() == (b.Hostname)()", 1},
		{"one side is no origin control", "(a.Host) == \"example.test\"", 0},
		{"other field control", "(a.Path) == (b.Path)", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "internal", "x")
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			src := "package x\n\nimport \"net/url\"\n\nfunc Planted(a, b *url.URL) bool { return " + tc.expr + " }\n"
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
				t.Fatal(err)
			}
			rule := originRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := astcensus.Key("internal/x/x.go", "Planted", "compare URL origin")
			if len(problems) != tc.want || (tc.want == 1 && !strings.Contains(problems[0], key)) {
				t.Fatalf("problems = %q, want %d naming %q", problems, tc.want, key)
			}
		})
	}
}
