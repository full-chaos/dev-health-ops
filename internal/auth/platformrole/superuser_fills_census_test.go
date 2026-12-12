package platformrole

import (
	"go/ast"
	"go/token"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const (
	fillsSuperuser  = "fills a superuser value"
	wideReadOfUsers = "wide read of users: "
)

// wideUsersRead is a statement shape that carries every column of users,
// is_superuser included, into Go without naming it.
var wideUsersRead = regexp.MustCompile(`(?i)\b(?:users|u)\.\*|select\s+\*\s+from\s+(?:public\.)?users\b|returning\s+\*|returning[^;]*\bis_superuser\b`)

// superuserName is the name of a superuser value: a field or variable named *superuser*.
var superuserName = regexp.MustCompile(`(?i)superuser`)

// TestNoWideReadOfUsers: no non-test string literal reads users wide
// (users.*, u.*, SELECT * FROM users, RETURNING * or RETURNING is_superuser).
// A wide read would carry is_superuser into Go outside the switched reads.
// SQL assembled from pieces names its columns in some literal, which
// TestEveryPublicSuperuserLiteralIsListed sees; a read into a superuser field,
// however its SQL is built, is TestEverySuperuserFillIsListed's.
func TestNoWideReadOfUsers(t *testing.T) {
	checkSuperuserCensus(t, superuserCensusRule(matchWideUsersRead), nil,
		"name the columns, and read is_superuser through policy.PlatformRoleRead")
}

// matchWideUsersRead finds a string literal that reads users wide; its kind
// carries the literal's first line.
func matchWideUsersRead(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING || !wideUsersRead.MatchString(lit.Value) {
		return nil
	}
	return []string{wideReadOfUsers + firstLine(lit.Value)}
}

// TestEverySuperuserFillIsListed is the census of the Go values filled from
// the column: every non-test call that takes the address of an IsSuperuser
// field (any field named *superuser*) or of a variable named *superuser* (a Scan destination, or a helper
// that scans), by file and function, with its kind (testdata/superuser_fills.tsv).
// A fill of is_superuser outside the switched reads fails here until it is
// classified.
func TestEverySuperuserFillIsListed(t *testing.T) {
	checkSuperuserCensus(t, superuserCensusRule(matchSuperuserFill), readCensusRows(t, "superuser_fills.tsv", fillsSuperuser),
		"classify it in testdata/superuser_fills.tsv; a read of the column goes through policy.PlatformRoleRead")
}

// matchSuperuserFill finds, inside a function, a call argument that takes the
// address of a superuser value.
func matchSuperuserFill(_ *ast.File, stack []ast.Node) []string {
	unary, ok := stack[len(stack)-1].(*ast.UnaryExpr)
	if !ok || unary.Op != token.AND {
		return nil
	}
	top, parent := parentThroughParens(stack)
	call, ok := parent.(*ast.CallExpr)
	if !ok || !slices.Contains(call.Args, top) {
		return nil
	}
	if !slices.ContainsFunc(stack, func(n ast.Node) bool { _, ok := n.(*ast.FuncDecl); return ok }) {
		return nil
	}
	name := ""
	switch x := ast.Unparen(unary.X).(type) {
	case *ast.SelectorExpr:
		name = x.Sel.Name
	case *ast.Ident:
		name = x.Name
	}
	if !superuserName.MatchString(name) {
		return nil
	}
	return []string{fillsSuperuser}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func TestSuperuserFillCensusNamesAPlantedFill(t *testing.T) {
	const fills = "\trow.Scan(&u.IsSuperuser, &isSuperuser)\n"
	const planted = "package x\n\nvar early = scan(&isSuperuser)\n\nfunc (s *svc) planted() {\n" + fills +
		"\trow.Scan(&rolsuper, &superuserCount, &u.SuperUser)\n\tgo func() { _ = f(&u.Superuser) }()\n\tp := &u.IsSuperuser\n" +
		"\tf(*p, u.IsSuperuser, isSuperuser)\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + fills + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + fills + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + fills + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + fills + "}\n",
	})
	rule := superuserCensusRule(matchSuperuserFill)
	rule.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", fillsSuperuser): {
			Count: 2, Why: "planted and listed",
		},
	}
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/testdata/t.go", "plantedData", fillsSuperuser) + ": found 2, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", fillsSuperuser) + ": found 5, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestWideUsersReadCensusNamesAPlantedRead(t *testing.T) {
	const wide = "\t_ = \"SELECT * FROM users WHERE id = $1\"\n"
	const planted = "package x\n\ntype T struct {\n\tA bool `sql:\"u.*\"`\n}\n\nvar q = \"SELECT * FROM users\"\n\n" +
		"func planted() {\n" + wide + "\t_ = `SELECT u.*\nFROM users u`\n\t_ = \"SELECT id, email FROM users\"\n" +
		"\t_ = \"RETURNING id\"\n\t_ = \"SELECT * FROM organizations\"\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + wide + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + wide + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + wide + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + wide + "}\n",
	})
	rule := superuserCensusRule(matchWideUsersRead)
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	selectAll := wideReadOfUsers + `"SELECT * FROM users WHERE id = $1"`
	want := []string{
		astcensus.Key("cmd/c/main.go", "main", selectAll) + ": found 1, no row",
		astcensus.Key("internal/x/testdata/t.go", "plantedData", selectAll) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", wideReadOfUsers+`"SELECT * FROM users"`) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", wideReadOfUsers+"`sql:\"u.*\"`") + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "planted", selectAll) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "planted", wideReadOfUsers+"`SELECT u.*") + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// The census probes see the shapes they name, and only those.
func TestTheSuperuserCensusProbesSeeTheirShapes(t *testing.T) {
	for _, wide := range []string{"SELECT * FROM users WHERE id = $1", "select u.* from users u", "SELECT users.* FROM users",
		"INSERT INTO users (id) VALUES ($1) RETURNING *", "UPDATE users SET x = 1 RETURNING id, is_superuser"} {
		if !wideUsersRead.MatchString(wide) {
			t.Errorf("a wide read is not seen: %q", wide)
		}
	}
	for _, narrow := range []string{"SELECT id, email FROM users WHERE id = $1", "SELECT * FROM organizations", "RETURNING id"} {
		if wideUsersRead.MatchString(narrow) {
			t.Errorf("a narrow read is taken for wide: %q", narrow)
		}
	}
	src := `package p
func f(row Row, u *User) {
	var isSuperuser, active bool
	row.Scan(&active, &isSuperuser)
	row.Scan(&u.IsSuperuser, &u.Superuser, &u.Email)
}`
	root := plantSuperuserTree(t, map[string]string{"internal/p/p.go": src, "cmd/c/main.go": "package main\n"})
	rule := superuserCensusRule(matchSuperuserFill)
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{astcensus.Key("internal/p/p.go", "f", fillsSuperuser) + ": found 3, no row"}; !slices.Equal(problems, want) {
		t.Errorf("problems %q, want exactly %q", problems, want)
	}
}

func TestSuperuserFillCensusLooksThroughParentheses(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		found      int
	}{
		{"parenthesized address argument", "row.Scan((&u.IsSuperuser))", 1},
		{"parenthesized address operand", "row.Scan(&(u.IsSuperuser))", 1},
		{"parenthesized variable operand", "row.Scan(&(isSuperuser))", 1},
		{"two parenthesized fills", "row.Scan((&isSuperuser), (&u.Superuser))", 2},
		{"doubly parenthesized address argument", "row.Scan(((&u.IsSuperuser)))", 1},
		{"plain address control", "row.Scan(&u.IsSuperuser)", 1},
		{"parenthesized other address control", "row.Scan((&u.Email))", 0},
		{"parenthesized other operand control", "row.Scan(&(u.Email))", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantSuperuserTree(t, map[string]string{
				"internal/x/x.go": "package x\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := superuserCensusRule(matchSuperuserFill)
			rule.Dirs = []string{"internal"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key("internal/x/x.go", "planted", fillsSuperuser) + ": found " + strconv.Itoa(tc.found) + ", no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
