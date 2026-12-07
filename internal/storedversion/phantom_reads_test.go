package storedversion

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// argMax, anyLast and any (and their -If and -State forms) skip NULL, so one such call per column over the versions
// of an in-scope key can build a row that never existed (providersync scanWinningPullRequestVersion). Rule: a SQL text
// that reads an in-scope table (FROM or JOIN <table>) and passes a bare column that is Nullable in that table as the
// first argument of such a call fails, unless the text reads the table FINAL; a tuple(...) or any other expression as
// the first argument passes.
//
// The SQL texts are the string literals (a + chain of literals is one text) of non-test .go files under internal/ and
// the statements of the migration chain (chmigrate.LoadChain). The Nullable columns are parsed from the baseline CREATE
// statements (chmigrate.LoadBaseline) and the chain's ALTER TABLE statements; a chain statement that changes an in-scope
// table in a way the parser does not read fails the test. NOT pinned: a table name or a call
// built at run time (a fmt.Sprintf argument, a variable, a constant of another package); which table an alias names (a
// qualified column is matched by its column part against every in-scope table the text reads); a FINAL on one read of
// a table the text reads twice; SQL outside internal/, in _test.go files and in testdata.
type phantomSchema map[string]map[string]bool

type phantomText struct{ site, text string }

var (
	phantomCall      = regexp.MustCompile(`(?i)\b(?:argMax|anyLast|any)(?:If)?(?:State)?\s*\(`)
	phantomBareCol   = regexp.MustCompile(`^(?:\w+\.)?(\w+)$`)
	phantomAlter     = regexp.MustCompile(`(?is)^ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:\w+\.)?(\w+)\s+(.*)$`)
	phantomAddCol    = regexp.MustCompile(`(?is)^ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)\s+(.*)$`)
	phantomModifyCol = regexp.MustCompile(`(?is)^MODIFY\s+COLUMN\s+(?:IF\s+EXISTS\s+)?(\w+)\s+(.*)$`)
	phantomDropCol   = regexp.MustCompile(`(?is)^DROP\s+COLUMN\s+(?:IF\s+EXISTS\s+)?(\w+)$`)
	phantomRenameCol = regexp.MustCompile(`(?is)^RENAME\s+COLUMN\s+(?:IF\s+EXISTS\s+)?(\w+)\s+TO\s+(\w+)$`)
	phantomKeepCols  = regexp.MustCompile(`(?is)^(?:(?:ADD|DROP|MATERIALIZE|CLEAR)\s+(?:INDEX|PROJECTION|CONSTRAINT|STATISTICS)|COMMENT\s+COLUMN|MODIFY\s+(?:SETTING|TTL|COMMENT|ORDER\s+BY)|UPDATE|DELETE)\b`)
	phantomKeepType  = regexp.MustCompile(`(?is)^(?:DEFAULT|MATERIALIZED|ALIAS|EPHEMERAL|COMMENT|CODEC|TTL|REMOVE|SETTINGS)\b`)
	phantomTableDDL  = regexp.MustCompile(`(?is)^(?:CREATE(?:\s+OR\s+REPLACE)?|DROP|ATTACH|DETACH)\s+TABLE\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(?:\w+\.)?(\w+)\b`)
	phantomRenameDDL = regexp.MustCompile(`(?is)^(?:RENAME|EXCHANGE)\s+TABLES?\b`)
	phantomTableRead = phantomTableRegexps(`\b`)
	phantomFinalRead = phantomTableRegexps(`\b(?:\s+(?:AS\s+)?\w+)?\s+FINAL\b`)
)

func phantomTableRegexps(tail string) map[string]*regexp.Regexp {
	out := map[string]*regexp.Regexp{}
	for table := range inScopeTables {
		out[table] = regexp.MustCompile(`(?i)\b(?:FROM|JOIN)\s+(?:\w+\.)?` + table + tail)
	}
	return out
}

// phantomSplit splits s at sep outside quotes and parentheses, up to a ")" that closes no "(" of s; it returns the
// parts and the index where it stopped.
func phantomSplit(s string, sep byte) ([]string, int) {
	var parts []string
	depth, start := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '(':
			depth++
		case c == ')' && depth == 0:
			return append(parts, s[start:i]), i
		case c == ')':
			depth--
		case c == sep && depth == 0:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:]), len(s)
}

func phantomNullable(columnType string) bool {
	columnType = strings.TrimSpace(columnType)
	return strings.HasPrefix(columnType, "Nullable(") || strings.HasPrefix(columnType, "LowCardinality(Nullable(")
}

func phantomCreateColumns(create string) (map[string]bool, error) {
	create = strings.ReplaceAll(create, "`", "")
	open := strings.Index(create, "(")
	if open < 0 {
		return nil, fmt.Errorf("no column list")
	}
	defs, _ := phantomSplit(create[open+1:], ',')
	cols := map[string]bool{}
	for _, def := range defs {
		fields := strings.Fields(def)
		if len(fields) < 2 {
			return nil, fmt.Errorf("column definition %q is not parsed", def)
		}
		switch strings.ToUpper(fields[0]) {
		case "INDEX", "PROJECTION", "CONSTRAINT":
			continue
		}
		cols[fields[0]] = phantomNullable(strings.TrimSpace(def)[len(fields[0]):])
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no columns")
	}
	return cols, nil
}

func (s phantomSchema) apply(stmt string) error {
	stmt = strings.TrimSpace(strings.ReplaceAll(stmt, "`", ""))
	if m := phantomAlter.FindStringSubmatch(stmt); m != nil {
		cols, ok := s[m[1]]
		if !ok {
			return nil
		}
		clauses, _ := phantomSplit(m[2], ',')
		for _, clause := range clauses {
			clause = strings.TrimSpace(clause)
			if c := phantomAddCol.FindStringSubmatch(clause); c != nil {
				cols[c[1]] = phantomNullable(c[2])
			} else if c := phantomModifyCol.FindStringSubmatch(clause); c != nil {
				if !phantomKeepType.MatchString(c[2]) {
					cols[c[1]] = phantomNullable(c[2])
				}
			} else if c := phantomDropCol.FindStringSubmatch(clause); c != nil {
				delete(cols, c[1])
			} else if c := phantomRenameCol.FindStringSubmatch(clause); c != nil {
				cols[c[2]] = cols[c[1]]
				delete(cols, c[1])
			} else if !phantomKeepCols.MatchString(clause) {
				return fmt.Errorf("ALTER TABLE %s: clause %q is not parsed", m[1], clause)
			}
		}
		return nil
	}
	if m := phantomTableDDL.FindStringSubmatch(stmt); m != nil {
		if _, ok := s[m[1]]; ok {
			return fmt.Errorf("a %s TABLE of %s is not parsed", strings.ToUpper(strings.Fields(stmt)[0]), m[1])
		}
	}
	if phantomRenameDDL.MatchString(stmt) {
		for _, tok := range strings.FieldsFunc(stmt, phantomNotIdent) {
			if _, ok := s[tok]; ok {
				return fmt.Errorf("a RENAME or EXCHANGE names %s and is not parsed", tok)
			}
		}
	}
	return nil
}

func phantomNotIdent(r rune) bool {
	return !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9')
}

func loadPhantomSchema(t *testing.T) phantomSchema {
	t.Helper()
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	schema := phantomSchema{}
	for _, object := range baseline.Objects {
		if !inScopeTables[object.Name] {
			continue
		}
		cols, err := phantomCreateColumns(object.Create)
		if err != nil {
			t.Fatalf("baseline %s: %v", object.Name, err)
		}
		schema[object.Name] = cols
	}
	for _, stmt := range phantomChain(t) {
		if err := schema.apply(stmt.text); err != nil {
			t.Fatalf("%s: %v", stmt.site, err)
		}
	}
	return schema
}

func phantomChain(t *testing.T) []phantomText {
	t.Helper()
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var out []phantomText
	for _, file := range chain {
		for i, stmt := range chmigrate.SplitStatements(file.SQL) {
			out = append(out, phantomText{fmt.Sprintf("internal/chmigrate/sql/%s statement %d", file.Version, i+1), stmt})
		}
	}
	return out
}

func phantomLiteral(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return "", false
		}
		value, err := strconv.Unquote(x.Value)
		return value, err == nil
	case *ast.ParenExpr:
		return phantomLiteral(x.X)
	case *ast.BinaryExpr:
		if x.Op != token.ADD {
			return "", false
		}
		left, ok := phantomLiteral(x.X)
		if !ok {
			return "", false
		}
		right, ok := phantomLiteral(x.Y)
		return left + right, ok
	}
	return "", false
}

func phantomTexts(t *testing.T, root string) []phantomText {
	t.Helper()
	out := phantomChain(t)
	err := filepath.WalkDir(filepath.Join(root, "internal"), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			expr, ok := n.(ast.Expr)
			if !ok {
				return true
			}
			text, ok := phantomLiteral(expr)
			if !ok {
				return true
			}
			out = append(out, phantomText{fmt.Sprintf("%s:%d", rel, fset.Position(expr.Pos()).Line), text})
			return false
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// phantomReads returns the in-scope tables the text reads, sorted.
func phantomReads(text string) []string {
	text = strings.ReplaceAll(text, "`", "")
	var out []string
	for table, read := range phantomTableRead {
		if read.MatchString(text) {
			out = append(out, table)
		}
	}
	sort.Strings(out)
	return out
}

// phantomCalls returns the calls of text that break the rule.
func phantomCalls(text string, schema phantomSchema) []string {
	text = strings.ReplaceAll(text, "`", "")
	var out []string
	for _, loc := range phantomCall.FindAllStringIndex(text, -1) {
		args, _ := phantomSplit(text[loc[1]:], ',')
		bare := phantomBareCol.FindStringSubmatch(strings.TrimSpace(args[0]))
		if bare == nil {
			continue
		}
		for _, table := range phantomReads(text) {
			if schema[table][bare[1]] && !phantomFinalRead[table].MatchString(text) {
				out = append(out, fmt.Sprintf("%s%s) reads %s without FINAL; %s is Nullable in %s", text[loc[0]:loc[1]], bare[1], table, bare[1], table))
			}
		}
	}
	return out
}

// phantomKnownReads are the reads at main that break the rule, keyed by file and finding. They are live findings, not
// safe sites: a fix of one removes its row (a row with no finding fails as stale).
var phantomKnownReads = map[string]string{
	"internal/jobs/metrics/daily/testops_native_clickhouse.go: argMax(settings) reads repos without FINAL; settings is Nullable in repos":          "loadNativeTestopsDefaultBranch reads one column: a newer repos version with settings NULL yields an older version's default branch (CHAOS-15130, code-argued, not reproduced)",
	"internal/providersync/github_repository_effects_clickhouse.go: argMax(deleted_at) reads repos without FINAL; deleted_at is Nullable in repos": "inspectRepository readback: after an un-tombstone version (deleted_at NULL, migration 180) argMax keeps the tombstone's deleted_at beside is_deleted 0, a row never written (CHAOS-15131, code-argued, not reproduced)",
}

func phantomFixture(t *testing.T, table, column, sql string) []string {
	t.Helper()
	schema := loadPhantomSchema(t)
	if !schema[table][column] {
		t.Fatalf("fixture column %s.%s is not Nullable in the parsed schema", table, column)
	}
	return phantomCalls(sql, schema)
}

func TestPhantomReadR1BareArgMaxWithoutFinalFails(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT work_item_id, argMax(description, last_synced) AS description FROM work_items GROUP BY org_id, repo_id, work_item_id")
	if len(got) != 1 {
		t.Errorf("R1 bare argMax of a Nullable column, no FINAL: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadR2TupleArgMaxPasses(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT work_item_id, (argMax(tuple(description), last_synced)).1 AS description FROM work_items GROUP BY org_id, repo_id, work_item_id")
	if len(got) != 0 {
		t.Errorf("R2 argMax(tuple(..)) of a Nullable column, no FINAL: %d finding(s) %q, want 0", len(got), got)
	}
}

func TestPhantomReadR3BareArgMaxFromFinalPasses(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT work_item_id, argMax(description, last_synced) AS description FROM work_items FINAL GROUP BY org_id, repo_id, work_item_id")
	if len(got) != 0 {
		t.Errorf("R3 bare argMax of a Nullable column FROM the table FINAL: %d finding(s) %q, want 0", len(got), got)
	}
}

func TestPhantomReadR4BareAnyLastWithoutFinalFails(t *testing.T) {
	got := phantomFixture(t, "git_pull_requests", "title",
		"SELECT repo_id, number, anyLast(title) AS title FROM git_pull_requests GROUP BY org_id, repo_id, number")
	if len(got) != 1 {
		t.Errorf("R4 bare anyLast of a Nullable column, no FINAL: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestNoInScopeReadBuildsAPhantomRow(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	schema := loadPhantomSchema(t)
	reads := map[string]int{}
	seen := map[string]bool{}
	var problems []string
	for _, text := range phantomTexts(t, root) {
		for _, table := range phantomReads(text.text) {
			reads[table]++
		}
		file, _, _ := strings.Cut(text.site, ":")
		for _, p := range phantomCalls(text.text, schema) {
			if _, known := phantomKnownReads[file+": "+p]; known {
				seen[file+": "+p] = true
				continue
			}
			problems = append(problems, text.site+": "+p)
		}
	}
	for table := range inScopeTables {
		nullable := 0
		for _, isNullable := range schema[table] {
			if isNullable {
				nullable++
			}
		}
		t.Logf("%s: %d Nullable column(s), %d SQL text(s) read it", table, nullable, reads[table])
		if nullable == 0 {
			problems = append(problems, table+": 0 Nullable columns parsed from the schema; the measurement did not run")
		}
		if reads[table] == 0 {
			problems = append(problems, table+": 0 SQL texts read it; the measurement did not run")
		}
	}
	for key, why := range phantomKnownReads {
		if !seen[key] {
			problems = append(problems, key+": listed in phantomKnownReads, no such finding any more (stale row)")
		}
		if strings.TrimSpace(why) == "" {
			problems = append(problems, key+": a reason is required")
		}
	}
	sort.Strings(problems)
	for _, p := range problems {
		t.Error(p)
	}
}
