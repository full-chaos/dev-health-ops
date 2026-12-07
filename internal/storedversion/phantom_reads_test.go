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
// the first argument passes. Comments and string bodies are blanked before any match; a read is FROM or JOIN in
// capitals, or in any case when the text holds a SELECT.
//
// The SQL texts are the string literals (a + chain of literals is one text) of non-test .go files under internal/ and
// the statements of the migration chain (chmigrate.LoadChain). The Nullable columns are parsed from the baseline CREATE
// statements (chmigrate.LoadBaseline) and the chain's ALTER TABLE statements; a chain statement that changes an in-scope
// table in a way the parser does not read fails the test. NOT pinned: a table name or a call
// built at run time (a fmt.Sprintf argument, a variable, a constant of another package); which table an alias names (a
// qualified column is matched by its column part against every in-scope table the text reads); a FINAL on one read of
// a table the text reads twice; a lower-case from or join in a text with no SELECT; SQL outside internal/, in _test.go
// files and in testdata.
type phantomSchema map[string]map[string]bool

type phantomText struct{ site, decl, text string }

type phantomFinding struct{ site, decl, text string }

var (
	phantomCall      = regexp.MustCompile(`(?i)\b(?:argMax|anyLast|any)(?:If)?(?:State)?\s*\(`)
	phantomBareCol   = regexp.MustCompile(`^(?:\w+\.)?(\w+)$`)
	phantomAlter     = regexp.MustCompile(`(?is)^ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:\w+\.)?(\w+)\s+(.*)$`)
	phantomAddCol    = regexp.MustCompile(`(?is)^ADD\s+COLUMN\s+(IF\s+NOT\s+EXISTS\s+)?(\w+)\s+(.*)$`)
	phantomModifyCol = regexp.MustCompile(`(?is)^MODIFY\s+COLUMN\s+(IF\s+EXISTS\s+)?(\w+)\s+(.*)$`)
	phantomDropCol   = regexp.MustCompile(`(?is)^DROP\s+COLUMN\s+(?:IF\s+EXISTS\s+)?(\w+)$`)
	phantomRenameCol = regexp.MustCompile(`(?is)^RENAME\s+COLUMN\s+(IF\s+EXISTS\s+)?(\w+)\s+TO\s+(\w+)$`)
	phantomKeepCols  = regexp.MustCompile(`(?is)^(?:(?:ADD|DROP|MATERIALIZE|CLEAR)\s+(?:INDEX|PROJECTION|CONSTRAINT|STATISTICS)|COMMENT\s+COLUMN|MODIFY\s+(?:SETTING|TTL|COMMENT|ORDER\s+BY)|UPDATE|DELETE)\b`)
	phantomKeepType  = regexp.MustCompile(`(?is)^(?:DEFAULT|MATERIALIZED|ALIAS|EPHEMERAL|COMMENT|CODEC|TTL|REMOVE|SETTINGS)\b`)
	phantomTableDDL  = regexp.MustCompile(`(?is)^(?:CREATE(?:\s+OR\s+REPLACE)?|DROP|ATTACH|DETACH)\s+TABLE\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(?:\w+\.)?(\w+)\b`)
	phantomRenameDDL = regexp.MustCompile(`(?is)^(?:RENAME|EXCHANGE)\s+TABLES?\b`)
	phantomSelect    = regexp.MustCompile(`(?i)\bSELECT\b`)
	phantomUpperRead = phantomTableRegexps(``, `\b`)
	phantomTableRead = phantomTableRegexps(`(?i)`, `\b`)
	phantomFinalRead = phantomTableRegexps(`(?i)`, `\b(?:\s+(?:AS\s+)?\w+)?\s+FINAL\b`)
)

func phantomTableRegexps(flags, tail string) map[string]*regexp.Regexp {
	out := map[string]*regexp.Regexp{}
	for table := range inScopeTables {
		out[table] = regexp.MustCompile(flags + `\b(?:FROM|JOIN)\s+(?:\w+\.)?` + table + tail)
	}
	return out
}

// phantomSQL blanks the comments and the string bodies of text and drops its backquotes, so only SQL syntax is matched.
func phantomSQL(text string) string {
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		switch {
		case strings.HasPrefix(text[i:], "--"):
			end := strings.IndexByte(text[i:], '\n')
			if end < 0 {
				return b.String()
			}
			b.WriteByte(' ')
			i += end - 1
		case strings.HasPrefix(text[i:], "/*"):
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return b.String()
			}
			b.WriteByte(' ')
			i += end + 3
		case text[i] == '\'':
			j := i + 1
			for ; j < len(text) && text[j] != '\''; j++ {
				if text[j] == '\\' {
					j++
				}
			}
			b.WriteString("''")
			i = j
		case text[i] != '`':
			b.WriteByte(text[i])
		}
	}
	return b.String()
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
	columnType = strings.Join(strings.Fields(columnType), "")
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
	stmt = strings.Join(strings.Fields(phantomSQL(stmt)), " ")
	if m := phantomAlter.FindStringSubmatch(stmt); m != nil {
		cols, ok := s[m[1]]
		if !ok {
			return nil
		}
		clauses, _ := phantomSplit(m[2], ',')
		for _, clause := range clauses {
			clause = strings.TrimSpace(clause)
			if c := phantomAddCol.FindStringSubmatch(clause); c != nil {
				if _, exists := cols[c[2]]; c[1] == "" || !exists {
					cols[c[2]] = phantomNullable(c[3])
				}
			} else if c := phantomModifyCol.FindStringSubmatch(clause); c != nil {
				if _, exists := cols[c[2]]; (c[1] == "" || exists) && !phantomKeepType.MatchString(c[3]) {
					cols[c[2]] = phantomNullable(c[3])
				}
			} else if c := phantomDropCol.FindStringSubmatch(clause); c != nil {
				delete(cols, c[1])
			} else if c := phantomRenameCol.FindStringSubmatch(clause); c != nil {
				if nullable, exists := cols[c[2]]; c[1] == "" || exists {
					cols[c[3]] = nullable
					delete(cols, c[2])
				}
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
			out = append(out, phantomText{fmt.Sprintf("internal/chmigrate/sql/%s statement %d", file.Version, i+1), "", stmt})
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

func phantomDeclName(decl ast.Decl) string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Recv != nil && len(d.Recv.List) == 1 {
			typ := d.Recv.List[0].Type
			if star, ok := typ.(*ast.StarExpr); ok {
				typ = star.X
			}
			if index, ok := typ.(*ast.IndexExpr); ok {
				typ = index.X
			}
			if ident, ok := typ.(*ast.Ident); ok {
				return ident.Name + "." + d.Name.Name
			}
		}
		return d.Name.Name
	case *ast.GenDecl:
		var names []string
		for _, spec := range d.Specs {
			switch sp := spec.(type) {
			case *ast.ValueSpec:
				for _, n := range sp.Names {
					names = append(names, n.Name)
				}
			case *ast.TypeSpec:
				names = append(names, sp.Name.Name)
			}
		}
		return strings.Join(names, ",")
	}
	return "?"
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
		for _, decl := range file.Decls {
			name := phantomDeclName(decl)
			ast.Inspect(decl, func(n ast.Node) bool {
				expr, ok := n.(ast.Expr)
				if !ok {
					return true
				}
				text, ok := phantomLiteral(expr)
				if !ok {
					return true
				}
				out = append(out, phantomText{fmt.Sprintf("%s:%d", rel, fset.Position(expr.Pos()).Line), name, text})
				return false
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// phantomReads returns the in-scope tables the text reads, sorted.
func phantomReads(text string) []string {
	sql := phantomSQL(text)
	anyCase := phantomSelect.MatchString(sql)
	var out []string
	for table, read := range phantomTableRead {
		if phantomUpperRead[table].MatchString(sql) || anyCase && read.MatchString(sql) {
			out = append(out, table)
		}
	}
	sort.Strings(out)
	return out
}

// phantomCalls returns the calls of text that break the rule.
func phantomCalls(text string, schema phantomSchema) []string {
	sql := phantomSQL(text)
	var out []string
	for _, loc := range phantomCall.FindAllStringIndex(sql, -1) {
		args, _ := phantomSplit(sql[loc[1]:], ',')
		bare := phantomBareCol.FindStringSubmatch(strings.TrimSpace(args[0]))
		if bare == nil {
			continue
		}
		for _, table := range phantomReads(sql) {
			if schema[table][bare[1]] && !phantomFinalRead[table].MatchString(sql) {
				out = append(out, fmt.Sprintf("%s%s) reads %s without FINAL; %s is Nullable in %s", sql[loc[0]:loc[1]], bare[1], table, bare[1], table))
			}
		}
	}
	return out
}

// phantomKnownReads are the reads at main that break the rule, keyed by file, function and finding; each row matches
// exactly one call. They are live findings, not safe sites: a fix of one removes its row (a row with no finding fails).
var phantomKnownReads = map[string]string{
	"internal/jobs/metrics/daily/testops_native_clickhouse.go:loadNativeTestopsDefaultBranch: argMax(settings) reads repos without FINAL; settings is Nullable in repos":                         "loadNativeTestopsDefaultBranch reads one column: a newer repos version with settings NULL yields an older version's default branch (CHAOS-15130, code-argued, not reproduced)",
	"internal/providersync/github_repository_effects_clickhouse.go:repositoryClickHouseEffects.inspectRepository: argMax(deleted_at) reads repos without FINAL; deleted_at is Nullable in repos": "inspectRepository readback: after an un-tombstone version (deleted_at NULL, migration 180) argMax keeps the tombstone's deleted_at beside is_deleted 0, a row never written (CHAOS-15131, code-argued, not reproduced)",
}

func phantomKnownKey(site, decl, finding string) string {
	file, _, _ := strings.Cut(site, ":")
	return file + ":" + decl + ": " + finding
}

// phantomCheckKnown returns the findings no phantomKnownReads row covers and the rows that are stale or carry no reason.
func phantomCheckKnown(findings []phantomFinding, known map[string]string) []string {
	matches := map[string]int{}
	var problems []string
	for _, f := range findings {
		key := phantomKnownKey(f.site, f.decl, f.text)
		if _, ok := known[key]; ok {
			matches[key]++
			continue
		}
		problems = append(problems, f.site+": "+f.text)
	}
	for key, why := range known {
		if matches[key] != 1 {
			problems = append(problems, fmt.Sprintf("%s: listed in phantomKnownReads, %d matching finding(s), want 1", key, matches[key]))
		}
		if strings.TrimSpace(why) == "" {
			problems = append(problems, key+": a reason is required")
		}
	}
	return problems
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

func TestPhantomReadO1aACommentedFinalDoesNotExemptARead(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT argMax(description, last_synced) FROM work_items\n-- read FROM work_items FINAL for a merged row\n")
	if len(got) != 1 {
		t.Errorf("O1a a FINAL in a -- comment: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadO1bACommentBeforeTheTableIsStillARead(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT anyLast(description) FROM /* synthetic note */ work_items")
	if len(got) != 1 {
		t.Errorf("O1b FROM /* .. */ <table>: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadO1cACallInsideAStringIsNoCall(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT 'anyLast(description)' AS label FROM work_items")
	if len(got) != 0 {
		t.Errorf("O1c a call inside a quoted string: %d finding(s) %q, want 0", len(got), got)
	}
}

func TestPhantomReadO1dProseNamingTheTableIsNoRead(t *testing.T) {
	if got := phantomReads("Deleted %d stale duplicate row(s) from repos.\n"); len(got) != 0 {
		t.Errorf("O1d prose that names the table: reads %q, want none", got)
	}
	if got := phantomReads("FROM repos FINAL WHERE org_id = ?"); len(got) != 1 || got[0] != "repos" {
		t.Errorf("O1d control, an SQL fragment: reads %q, want [repos]", got)
	}
}

func TestPhantomSchemaO1eACommentedAlterIsReplayed(t *testing.T) {
	schema := loadPhantomSchema(t)
	if err := schema.apply("/* synthetic note */ ALTER TABLE git_pull_requests ADD COLUMN synthetic_label Nullable(String)"); err != nil {
		t.Fatal(err)
	}
	if !schema["git_pull_requests"]["synthetic_label"] {
		t.Errorf("O1e an ALTER after a /* .. */ comment: synthetic_label is not a Nullable column, want Nullable")
	}
}

func TestPhantomSchemaO1fASpacedLowCardinalityNullableIsNullable(t *testing.T) {
	schema := loadPhantomSchema(t)
	if err := schema.apply("ALTER TABLE git_pull_requests ADD COLUMN synthetic_label LowCardinality( Nullable(String))"); err != nil {
		t.Fatal(err)
	}
	if !schema["git_pull_requests"]["synthetic_label"] {
		t.Errorf("O1f LowCardinality( Nullable(String)): synthetic_label is not a Nullable column, want Nullable")
	}
}

func TestPhantomSchemaO3AddColumnIfNotExistsKeepsTheExistingType(t *testing.T) {
	schema := loadPhantomSchema(t)
	if !schema["git_pull_requests"]["body"] {
		t.Fatal("git_pull_requests.body is not Nullable in the parsed schema")
	}
	if err := schema.apply("ALTER TABLE git_pull_requests ADD COLUMN IF NOT EXISTS body String DEFAULT ''"); err != nil {
		t.Fatal(err)
	}
	if !schema["git_pull_requests"]["body"] {
		t.Errorf("O3 ADD COLUMN IF NOT EXISTS of an existing column: body is not Nullable any more, want the existing Nullable type")
	}
}

func TestPhantomKnownReadsO2BindEachRowToOneCallInItsFunction(t *testing.T) {
	const finding = "argMax(deleted_at) reads repos without FINAL; deleted_at is Nullable in repos"
	known := map[string]string{phantomKnownKey("x/synthetic.go:10", "listed", finding): "a synthetic row"}
	for name, c := range map[string]struct {
		findings []phantomFinding
		want     string
	}{
		"a call in another function":    {[]phantomFinding{{"x/synthetic.go:10", "listed", finding}, {"x/synthetic.go:20", "other", finding}}, "x/synthetic.go:20: " + finding},
		"a second call in the function": {[]phantomFinding{{"x/synthetic.go:10", "listed", finding}, {"x/synthetic.go:12", "listed", finding}}, "2 matching finding(s), want 1"},
	} {
		got := strings.Join(phantomCheckKnown(c.findings, known), "\n")
		if !strings.Contains(got, c.want) {
			t.Errorf("O2 %s: problems %q, want one holding %q", name, got, c.want)
		}
	}
}

func TestNoInScopeReadBuildsAPhantomRow(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	schema := loadPhantomSchema(t)
	reads := map[string]int{}
	var findings []phantomFinding
	for _, text := range phantomTexts(t, root) {
		for _, table := range phantomReads(text.text) {
			reads[table]++
		}
		for _, p := range phantomCalls(text.text, schema) {
			findings = append(findings, phantomFinding{text.site, text.decl, p})
		}
	}
	problems := phantomCheckKnown(findings, phantomKnownReads)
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
	sort.Strings(problems)
	for _, p := range problems {
		t.Error(p)
	}
}
