package teamsidentity

import (
	"fmt"
	"go/ast"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	teamProviderImport = "github.com/full-chaos/dev-health-ops/internal/teamprovider"
	kindTeamsInsert    = "teams insert"
	kindDeletedAtWrite = "writes teams.deleted_at"
	kindDeletedAtCopy  = "copies teams.deleted_at"
)

// A statement ends at the first ; ` or " of its string literal, so one that is built from pieces is not seen whole.
var teamsInsertStatement = regexp.MustCompile("(?s)INSERT INTO teams\\b[^;`\"]*")

var deletedAtRule = astcensus.Rule{
	Dirs: []string{"internal", "cmd"},
	Skip: func(rel string) bool {
		return strings.Contains(rel, "testsupport")
	},
	MinFiles: 1000,
	Match:    matchDeletedAt,
}

// deletedAtSites is every production site that names or copies teams.deleted_at.
var deletedAtSites = map[string]astcensus.Row{
	"internal/api/teamsidentity/store.go <decl>|writes teams.deleted_at": {
		Count: 1,
		Why:   "the admin store's teams column list: the one writer of deleted_at",
	},
	"internal/providersync/team_id_carry.go teamIDCarryRun.writeTeams|copies teams.deleted_at": {
		Count: 2,
		Why:   "the team id carry: copies a stored admin delete inside the insert, never sets one of its own",
	},
}

// deleted_at is set by the admin delete only. Every other writer of a team
// row names its columns and does not name this one, so its version of the row
// holds NULL there: a provider sync or a push after a delete is the team
// again, as it was when the delete removed the row. A writer that copied the
// column (or named it) would keep a team deleted for ever, or delete one, with
// no admin action. This reads every production string literal that holds an
// INSERT INTO teams of the module, up to the end of the statement, and every
// teams column list a writer gives teamprovider.Insert ([]string{"id",
// "team_uuid", ...}); a statement that is built from pieces is not seen whole.
//
// One writer copies the admin's value and never sets one of its own: the
// team id carry (internal/providersync/team_id_carry.go) writes deleted_at
// only through teamprovider.DeletedKept / DeletedSource, which copy a stored
// admin delete inside the insert and refuse a row that states a deleted_at
// (teamprovider TestACopiedDeletedAtIsNeverTheWritersOwn). deletedAtSites pins
// the copies to that one file.
func TestOnlyTheAdminStoreWritesDeletedAt(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	problems, err := deletedAtProblems(root, deletedAtRule, deletedAtSites, 8)
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range problems {
		t.Error(problem)
	}
}

func TestDeletedAtCensusFlagsAPlantedWriterAndCopier(t *testing.T) {
	root := writeCensusTree(t, map[string]string{
		"internal/providersync/x.go": "package p\n\nfunc f() {\n\t_ = \"INSERT INTO teams (id, deleted_at) VALUES ($1, $2)\"\n\t_ = \"INSERT INTO teams (id, name) VALUES ($1, $2)\"\n}\n",
		"internal/x/x.go":            "package x\n\nimport \"" + teamProviderImport + "\"\n\nfunc g() {\n\t_ = teamprovider.DeletedKept(1)\n}\n",
		"internal/z/z.go":            "package z\n\nvar a = []string{\"id\", \"team_uuid\", \"deleted_at\"}\nvar b = []string{\"id\", \"name\"}\n",
		"internal/w/w.go":            "package w\n\nimport tp \"" + teamProviderImport + "\"\n\n// teamprovider.DeletedSource is not a call\nfunc h() { _ = other.DeletedKept }\n",
	})
	rule := deletedAtRule
	rule.MinFiles = 0
	problems, err := deletedAtProblems(root, rule, nil, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		"internal/providersync/x.go f|writes teams.deleted_at: found 1, no row",
		"internal/x/x.go g|copies teams.deleted_at: found 1, no row",
		"internal/z/z.go <decl>|writes teams.deleted_at: found 1, no row",
	}, "\n")
	if got := strings.Join(problems, "\n"); got != want {
		t.Errorf("problems:\n%s\nwant:\n%s", got, want)
	}
	short, err := deletedAtProblems(root, rule, nil, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(short) != 4 || !strings.HasPrefix(short[0], "the census read 3 teams insert statements") {
		t.Errorf("a floor above the statements read gave %q, want the floor problem first", short)
	}
}

func deletedAtProblems(root string, rule astcensus.Rule, rows map[string]astcensus.Row, floor int) ([]string, error) {
	found, files, err := astcensus.Scan(root, rule)
	if err != nil {
		return nil, err
	}
	var out []string
	if files < rule.MinFiles {
		out = append(out, fmt.Sprintf("scanned %d files, want at least %d: the census would pass vacuously", files, rule.MinFiles))
	}
	statements := 0
	for key, n := range found {
		if strings.HasSuffix(key, "|"+kindTeamsInsert) {
			statements += n
			delete(found, key)
		}
	}
	if statements < floor {
		out = append(out, fmt.Sprintf("the census read %d teams insert statements and column lists, want at least %d: it measured nothing", statements, floor))
	}
	return append(out, astcensus.Problems(found, rows)...), nil
}

func writeCensusTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cmd"), 0o755); err != nil {
		t.Fatal(err)
	}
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

func matchDeletedAt(f *ast.File, stack []ast.Node) []string {
	switch node := stack[len(stack)-1].(type) {
	case *ast.BasicLit:
		text, ok := stringValue(node)
		if !ok {
			return nil
		}
		var kinds []string
		for _, statement := range teamsInsertStatement.FindAllString(text, -1) {
			kinds = append(kinds, kindTeamsInsert)
			if strings.Contains(statement, "deleted_at") {
				kinds = append(kinds, kindDeletedAtWrite)
			}
		}
		return kinds
	case *ast.CompositeLit:
		return teamsColumnListKinds(node)
	case *ast.SelectorExpr:
		if !isDeletedCopyName(node.Sel.Name) {
			return nil
		}
		pkg, ok := ast.Unparen(node.X).(*ast.Ident)
		if !ok {
			return nil
		}
		names, _ := teamProviderLocalNames(f)
		if !slices.Contains(names, pkg.Name) {
			return nil
		}
		return []string{kindDeletedAtCopy}
	case *ast.Ident:
		if !isDeletedCopyName(node.Name) {
			return nil
		}
		if len(stack) > 1 {
			if parent, ok := stack[len(stack)-2].(*ast.SelectorExpr); ok && parent.Sel == node {
				return nil
			}
		}
		if _, dot := teamProviderLocalNames(f); !dot {
			return nil
		}
		return []string{kindDeletedAtCopy}
	}
	return nil
}

func isDeletedCopyName(name string) bool {
	return name == "DeletedKept" || name == "DeletedSource"
}

// teamProviderLocalNames is every name f calls teamprovider by (one per import spec of the path), and whether a dot import brings its names in bare.
func teamProviderLocalNames(f *ast.File) (names []string, dot bool) {
	for _, spec := range f.Imports {
		got, err := strconv.Unquote(spec.Path.Value)
		if err != nil || got != teamProviderImport {
			continue
		}
		switch {
		case spec.Name == nil:
			names = append(names, path.Base(got))
		case spec.Name.Name == ".":
			dot = true
		case spec.Name.Name != "_":
			names = append(names, spec.Name.Name)
		}
	}
	return names, dot
}

func teamsColumnListKinds(list *ast.CompositeLit) []string {
	array, ok := list.Type.(*ast.ArrayType)
	if !ok || array.Len != nil || len(list.Elts) < 2 {
		return nil
	}
	if elem, ok := ast.Unparen(array.Elt).(*ast.Ident); !ok || elem.Name != "string" {
		return nil
	}
	columns := make([]string, len(list.Elts))
	for i, elt := range list.Elts {
		lit, ok := ast.Unparen(elt).(*ast.BasicLit)
		if !ok {
			continue
		}
		columns[i], _ = stringValue(lit)
	}
	if columns[0] != "id" || columns[1] != "team_uuid" {
		return nil
	}
	kinds := []string{kindTeamsInsert}
	for _, column := range columns {
		if strings.Contains(column, "deleted_at") {
			return append(kinds, kindDeletedAtWrite)
		}
	}
	return kinds
}

func stringValue(lit *ast.BasicLit) (string, bool) {
	if lit.Kind != token.STRING {
		return "", false
	}
	text, err := strconv.Unquote(lit.Value)
	return text, err == nil
}

func plantedCopyProblems(t *testing.T, files map[string]string) string {
	t.Helper()
	root := writeCensusTree(t, files)
	rule := deletedAtRule
	rule.MinFiles = 0
	problems, err := deletedAtProblems(root, rule, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(problems, "\n")
}

func TestDeletedAtCensusSeesADotImportCopy(t *testing.T) {
	got := plantedCopyProblems(t, map[string]string{
		"internal/d/d.go": "package d\n\nimport . \"" + teamProviderImport + "\"\n\nfunc g() {\n\t_ = DeletedKept(1)\n\t_ = DeletedSource\n}\n",
	})
	want := "internal/d/d.go g|copies teams.deleted_at: found 2, no row"
	if got != want {
		t.Errorf("problems %q, want %q", got, want)
	}
}

func TestDeletedAtCensusSeesASecondImportName(t *testing.T) {
	got := plantedCopyProblems(t, map[string]string{
		"internal/s/s.go": "package s\n\nimport (\n\t\"" + teamProviderImport + "\"\n\ttp2 \"" + teamProviderImport + "\"\n)\n\nfunc g() {\n\t_ = teamprovider.DeletedKept(1)\n\t_ = tp2.DeletedSource\n}\n",
	})
	want := "internal/s/s.go g|copies teams.deleted_at: found 2, no row"
	if got != want {
		t.Errorf("problems %q, want %q", got, want)
	}
}

func TestDeletedAtCensusSeesAnAliasSite(t *testing.T) {
	got := plantedCopyProblems(t, map[string]string{
		"internal/a/a.go": "package a\n\nimport tp \"" + teamProviderImport + "\"\n\nfunc g() {\n\t_ = tp.DeletedKept(1)\n}\n",
	})
	want := "internal/a/a.go g|copies teams.deleted_at: found 1, no row"
	if got != want {
		t.Errorf("problems %q, want %q", got, want)
	}
}

func TestDeletedAtCensusIgnoresLookalikeNames(t *testing.T) {
	got := plantedCopyProblems(t, map[string]string{
		"internal/n/bare.go":   "package n\n\nfunc g() {\n\t_ = DeletedKept(1)\n}\n",
		"internal/n/other.go":  "package n\n\nfunc h() {\n\t_ = other.DeletedKept\n}\n",
		"internal/n/dot.go":    "package n\n\nimport . \"example.com/other\"\n\nfunc k() {\n\t_ = DeletedKept(1)\n}\n",
		"internal/n/dotsel.go": "package n\n\nimport . \"" + teamProviderImport + "\"\n\nfunc m() {\n\t_ = other.DeletedKept\n}\n",
		"internal/n/blank.go":  "package n\n\nimport _ \"" + teamProviderImport + "\"\n\nfunc b() {\n\t_ = _x.DeletedKept\n}\n",
	})
	if got != "" {
		t.Errorf("problems %q, want none", got)
	}
}

func TestDeletedAtCensusSeesThroughParentheses(t *testing.T) {
	head := "package x\n\nimport \"" + teamProviderImport + "\"\n\n"
	dotHead := "package x\n\nimport . \"" + teamProviderImport + "\"\n\n"
	for _, tc := range []struct {
		name string
		src  string
		want string
	}{
		{"plain base control", head + "func g() {\n\t_ = teamprovider.DeletedKept(1)\n}\n", "internal/x/x.go g|copies teams.deleted_at: found 1, no row"},
		{"parenthesized base", head + "func g() {\n\t_ = (teamprovider).DeletedKept(1)\n}\n", "internal/x/x.go g|copies teams.deleted_at: found 1, no row"},
		{"doubly parenthesized base", head + "func g() {\n\t_ = ((teamprovider)).DeletedSource\n}\n", "internal/x/x.go g|copies teams.deleted_at: found 1, no row"},
		{"parenthesized dot import name control", dotHead + "func g() {\n\t_ = (DeletedKept)(1)\n}\n", "internal/x/x.go g|copies teams.deleted_at: found 1, no row"},
		{"parenthesized other base control", head + "func g() {\n\t_ = (other).DeletedKept(1)\n}\n", ""},
		{"plain column list control", "package x\n\nvar a = []string{\"id\", \"team_uuid\", \"deleted_at\"}\n", "internal/x/x.go <decl>|writes teams.deleted_at: found 1, no row"},
		{"parenthesized column element type", "package x\n\nvar a = [](string){\"id\", \"team_uuid\", \"deleted_at\"}\n", "internal/x/x.go <decl>|writes teams.deleted_at: found 1, no row"},
		{"parenthesized last column", "package x\n\nvar a = []string{\"id\", \"team_uuid\", (\"deleted_at\")}\n", "internal/x/x.go <decl>|writes teams.deleted_at: found 1, no row"},
		{"parenthesized first column", "package x\n\nvar a = []string{(\"id\"), \"team_uuid\", \"deleted_at\"}\n", "internal/x/x.go <decl>|writes teams.deleted_at: found 1, no row"},
		{"parenthesized other element type control", "package x\n\nvar a = [](int){1, 2, 3}\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := plantedCopyProblems(t, map[string]string{"internal/x/x.go": tc.src})
			if got != tc.want {
				t.Errorf("problems %q, want %q", got, tc.want)
			}
		})
	}
}
