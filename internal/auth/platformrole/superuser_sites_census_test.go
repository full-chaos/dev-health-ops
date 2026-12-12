package platformrole

import (
	"bufio"
	"go/ast"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const readsSuperuser = "reads IsSuperuser or names policy.Superuser"

// superuserCensusRule reads every non-test Go file under cmd and internal, testdata too.
func superuserCensusRule(match func(*ast.File, []ast.Node) []string) astcensus.Rule {
	return astcensus.Rule{Dirs: []string{"cmd", "internal"}, MinFiles: 2500, Match: match, KeepTestdata: true}
}

// checkSuperuserCensus fails t for every problem of rule against rows, with fix: what to do about it.
func checkSuperuserCensus(t *testing.T, rule astcensus.Rule, rows map[string]astcensus.Row, fix string) {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatalf("ast census: %v", err)
	}
	for _, p := range problems {
		t.Errorf("%s (%s)", p, fix)
	}
}

// TestEverySuperuserDecisionSiteIsListed is the census of the decision sites:
// every non-test function that reads IsSuperuser or names policy.Superuser is
// listed in testdata/superuser_sites.tsv with its count of reads, so a new or
// moved site fails here. The places where platform power stood in for
// organization power decide by an explicit platform action now
// (TestEveryPlatformActionSiteIsListed).
func TestEverySuperuserDecisionSiteIsListed(t *testing.T) {
	checkSuperuserCensus(t, superuserCensusRule(matchSuperuserRead), readCensusRows(t, "superuser_sites.tsv", readsSuperuser),
		"update testdata/superuser_sites.tsv; a site that decides must name an explicit platform action and be listed in "+
			"platform_action_sites.tsv")
}

// matchSuperuserRead finds a read of an IsSuperuser field and a use of
// policy.Superuser. An assignment to IsSuperuser is a write, not a decision,
// and is not counted.
func matchSuperuserRead(_ *ast.File, stack []ast.Node) []string {
	sel, ok := stack[len(stack)-1].(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	top, parent := parentThroughParens(stack)
	if assign, ok := parent.(*ast.AssignStmt); ok && slices.Contains(assign.Lhs, top) {
		return nil
	}
	x, _ := ast.Unparen(sel.X).(*ast.Ident)
	if sel.Sel.Name == "IsSuperuser" || (x != nil && x.Name == "policy" && sel.Sel.Name == "Superuser") {
		return []string{readsSuperuser}
	}
	return nil
}

// parentThroughParens is the node on top of stack lifted through the parentheses around it, and the node above those.
func parentThroughParens(stack []ast.Node) (top ast.Expr, parent ast.Node) {
	i := len(stack) - 1
	top, _ = stack[i].(ast.Expr)
	for i > 0 {
		paren, ok := stack[i-1].(*ast.ParenExpr)
		if !ok {
			break
		}
		top, i = paren, i-1
	}
	if i == 0 {
		return top, nil
	}
	return top, stack[i-1]
}

func TestSuperuserSiteCensusNamesAPlantedRead(t *testing.T) {
	const reads = "\t_ = u.IsSuperuser\n\t_ = policy.Superuser\n"
	const planted = "package x\n\nfunc (s *svc[K, V]) planted() {\n" + reads + "\tu.IsSuperuser = true\n\tu.IsSuperuser, n = ok, 1\n" +
		"\tok := a.b.IsSuperuser\n\tgo func() { _ = c.IsSuperuser }()\n\t_ = other.Superuser\n\t_ = policy.SuperuserX\n" +
		"\t_ = IsSuperuser\n\t_ = T{IsSuperuser: ok}\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/decl.go":       "package x\n\nvar flag = u.IsSuperuser\n",
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + reads + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + reads + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + reads + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + reads + "}\n",
	})
	rule := superuserCensusRule(matchSuperuserRead)
	rule.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", readsSuperuser): {
			Count: 2, Why: "planted and listed",
		},
		astcensus.Key("internal/x/decl.go", "<decl>", readsSuperuser): {
			Count: 2, Why: "planted, listed with another count",
		},
		astcensus.Key("internal/x/gone.go", "gone", readsSuperuser): {
			Count: 1, Why: "a site that went away",
		},
	}
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/decl.go", "<decl>", readsSuperuser) + ": found 1, row says 2",
		astcensus.Key("internal/x/gone.go", "gone", readsSuperuser) + ": row (a site that went away) matches no site",
		astcensus.Key("internal/x/testdata/t.go", "plantedData", readsSuperuser) + ": found 2, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", readsSuperuser) + ": found 4, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// readCensusRows reads testdata/name, rows of file, function (<decl> for a
// package-level declaration), count and reason, as census rows of kind.
func readCensusRows(t *testing.T, name, kind string) map[string]astcensus.Row {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	rows := map[string]astcensus.Row{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 4 || fields[3] == "" {
			t.Fatalf("%s: %q is not file, function, count, reason", name, line)
		}
		n, err := strconv.Atoi(fields[2])
		if err != nil || n < 1 {
			t.Fatalf("%s: %q: count must be a positive number", name, line)
		}
		key := astcensus.Key(fields[0], fields[1], kind)
		if _, dup := rows[key]; dup {
			t.Fatalf("%s: %s %s listed twice", name, fields[0], fields[1])
		}
		rows[key] = astcensus.Row{Count: n, Why: fields[3]}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}

// readSuperuserSites is the set of the listed superuser decision sites, by
// file and function.
func readSuperuserSites(t *testing.T) map[string]bool {
	t.Helper()
	return siteSet(readCensusRows(t, "superuser_sites.tsv", readsSuperuser))
}

// siteSet is the set of the file and function of census keys, as file\tfunction.
func siteSet[V any](keyed map[string]V) map[string]bool {
	sites := map[string]bool{}
	for key := range keyed {
		file, function, _ := splitCensusKey(key)
		sites[file+"\t"+function] = true
	}
	return sites
}

// splitCensusKey is the file, function and kind of an astcensus.Key.
func splitCensusKey(key string) (file, function, kind string) {
	file, rest, _ := strings.Cut(key, " ")
	function, kind, _ = strings.Cut(rest, "|")
	return file, function, kind
}

func plantSuperuserTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, source := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestSuperuserSiteCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		found      int
	}{
		{"parenthesized policy base", "_ = (policy).Superuser", 1},
		{"parenthesized read", "_ = (u.IsSuperuser)", 1},
		{"parenthesized receiver read", "_ = (u).IsSuperuser", 1},
		{"parenthesized write", "(u.IsSuperuser) = true", 0},
		{"doubly parenthesized write", "((u.IsSuperuser)) = true", 0},
		{"parenthesized write in a tuple", "(u.IsSuperuser), n = ok, 1", 0},
		{"parenthesized receiver write", "(u).IsSuperuser = true", 0},
		{"plain write control", "u.IsSuperuser = true", 0},
		{"parenthesized other base control", "_ = (other).Superuser", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantSuperuserTree(t, map[string]string{
				"internal/x/x.go": "package x\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := superuserCensusRule(matchSuperuserRead)
			rule.Dirs = []string{"internal"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key("internal/x/x.go", "planted", readsSuperuser) + ": found 1, no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
