package platformrole

import (
	"go/ast"
	"go/token"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const namesSuperuserColumn = "names is_superuser"

// TestEveryPublicSuperuserLiteralIsListed is the census of the code that
// names the public column: every non-test string literal containing
// is_superuser, by file and function, with its count and its kind
// (testdata/superuser_literals.tsv). A read of the column that decides
// platform power must go through policy.PlatformRoleRead (or authapi's,
// policy's or the minter's switched statements); a new literal fails here
// until it is classified.
func TestEveryPublicSuperuserLiteralIsListed(t *testing.T) {
	checkSuperuserCensus(t, superuserCensusRule(matchSuperuserLiteral),
		readCensusRows(t, "superuser_literals.tsv", namesSuperuserColumn),
		"classify it in testdata/superuser_literals.tsv; a read that decides platform power goes through policy.PlatformRoleRead")
}

// matchSuperuserLiteral finds a string literal that contains is_superuser.
// Struct tags and import paths are not counted.
func matchSuperuserLiteral(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING || !strings.Contains(lit.Value, "is_superuser") {
		return nil
	}
	switch parent := stack[len(stack)-2].(type) {
	case *ast.Field:
		if parent.Tag == lit {
			return nil
		}
	case *ast.ImportSpec:
		return nil
	}
	return []string{namesSuperuserColumn}
}

func TestSuperuserLiteralCensusNamesAPlantedLiteral(t *testing.T) {
	const literals = "\t_ = \"SELECT is_superuser FROM users\"\n\t_ = `u.is_superuser`\n"
	const planted = "package x\n\nimport _ \"example.com/is_superuser\"\n\ntype T struct {\n\tA bool `json:\"is_superuser\"`\n}\n\n" +
		"var columns = \"id, is_superuser\"\n\nfunc (t T) planted() {\n" + literals + "\t_ = \"IS_SUPERUSER\"\n\t// is_superuser\n" +
		"\t_ = struct {\n\t\tB bool `db:\"is_superuser\"`\n\t}{}\n\t_ = is_superuser\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + literals + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + literals + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + literals + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + literals + "}\n",
	})
	rule := superuserCensusRule(matchSuperuserLiteral)
	rule.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", namesSuperuserColumn): {
			Count: 2, Why: "planted and listed",
		},
	}
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/testdata/t.go", "plantedData", namesSuperuserColumn) + ": found 2, no row",
		astcensus.Key("internal/x/x.go", "<decl>", namesSuperuserColumn) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "T.planted", namesSuperuserColumn) + ": found 2, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}
