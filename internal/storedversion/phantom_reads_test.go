package storedversion

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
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
// the first argument passes. Comments are skipped, strings are opaque, and quoted identifiers match by decoded
// name. A read is FROM or JOIN in capitals, or in any case when the text holds a SELECT keyword.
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

type phantomTokenKind byte

const (
	phantomWord phantomTokenKind = iota
	phantomQuotedName
	phantomString
	phantomSymbol
)

type phantomToken struct {
	value      string
	start, end int
	kind       phantomTokenKind
}

type phantomTokens []phantomToken

func (t phantomToken) isName() bool {
	return t.kind == phantomWord || t.kind == phantomQuotedName
}

func (t phantomToken) keyword() string {
	if t.kind == phantomWord {
		return strings.ToUpper(t.value)
	}
	return ""
}

func (t phantomToken) isSymbol(value string) bool {
	return t.kind == phantomSymbol && t.value == value
}

func (ts phantomTokens) starts(words ...string) bool {
	if len(ts) < len(words) {
		return false
	}
	for i, word := range words {
		if ts[i].kind != phantomWord || !strings.EqualFold(ts[i].value, word) {
			return false
		}
	}
	return true
}

func (ts phantomTokens) skip(words ...string) phantomTokens {
	if ts.starts(words...) {
		return ts[len(words):]
	}
	return ts
}

// name consumes a possibly qualified name and returns its last component.
func (ts phantomTokens) name() (string, phantomTokens, bool) {
	if len(ts) == 0 || !ts[0].isName() {
		return "", ts, false
	}
	for len(ts) >= 3 && ts[1].isSymbol(".") && ts[2].isName() {
		ts = ts[2:]
	}
	return ts[0].value, ts[1:], true
}

// phantomQuoted reads one quoted token. Doubled delimiters and backslash
// escapes are decoded inside identifiers, while single-quoted bodies are opaque.
func phantomQuoted(text string) (string, int, phantomTokenKind) {
	quote := text[0]
	var name strings.Builder
	for i := 1; i < len(text); i++ {
		c := text[i]
		switch {
		case c == quote:
			if i+1 == len(text) || text[i+1] != quote {
				if quote == '\'' {
					return "", i + 1, phantomString
				}
				return name.String(), i + 1, phantomQuotedName
			}
			i++
		case c == '\\' && i+1 < len(text):
			i++
			c = text[i]
			if c == 'x' && i+2 < len(text) {
				if hex, err := strconv.ParseUint(text[i+1:i+3], 16, 8); err == nil {
					c = byte(hex)
					i += 2
					break
				}
			}
			if escape := strings.IndexByte("abefnrtv0", c); escape >= 0 {
				c = "\a\b\x1b\f\n\r\t\v\x00"[escape]
			}
		}
		if quote != '\'' {
			name.WriteByte(c)
		}
	}
	return "", len(text), phantomString
}

// phantomHeredocSize returns the size of a complete heredoc starting at '$'.
func phantomHeredocSize(text string) int {
	end := 1
	for end < len(text) && phantomWordByte(text[end]) {
		end++
	}
	if end == len(text) || text[end] != '$' {
		return 0
	}
	delimiter := text[:end+1]
	close := strings.Index(text[len(delimiter):], delimiter)
	if close < 0 {
		return 0
	}
	return len(delimiter) + close + len(delimiter)
}

func phantomLex(text string) phantomTokens {
	var tokens phantomTokens
	for i := 0; i < len(text); {
		start, c := i, text[i]
		var value string
		var kind phantomTokenKind
		switch {
		case strings.ContainsRune(" \t\r\n\v\f", rune(c)):
			i++
			continue
		case c == '#' || strings.HasPrefix(text[i:], "--"):
			end := strings.IndexByte(text[i:], '\n')
			if end < 0 {
				return tokens
			}
			i += end + 1
			continue
		case strings.HasPrefix(text[i:], "/*"):
			end := strings.Index(text[i+2:], "*/")
			if end < 0 {
				return tokens
			}
			i += end + 4
			continue
		case c == '\'' || c == '"' || c == '`':
			var size int
			value, size, kind = phantomQuoted(text[i:])
			i += size
		case c == '$':
			if size := phantomHeredocSize(text[i:]); size > 0 {
				i += size
				kind = phantomString
			} else {
				i++
				value, kind = text[start:i], phantomSymbol
			}
		case phantomWordByte(c):
			i++
			for i < len(text) && phantomWordByte(text[i]) {
				i++
			}
			value, kind = text[start:i], phantomWord
		default:
			i++
			value, kind = text[start:i], phantomSymbol
		}
		tokens = append(tokens, phantomToken{value: value, start: start, end: i, kind: kind})
	}
	return tokens
}

func phantomWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// splitClauses splits a column list or ALTER body at top-level commas.
func (ts phantomTokens) splitClauses() []phantomTokens {
	var clauses []phantomTokens
	depth, start := 0, 0
	for i, tok := range ts {
		switch {
		case tok.isSymbol("("):
			depth++
		case tok.isSymbol(")") && depth == 0:
			return append(clauses, ts[start:i])
		case tok.isSymbol(")"):
			depth--
		case tok.isSymbol(",") && depth == 0:
			clauses = append(clauses, ts[start:i])
			start = i + 1
		}
	}
	return append(clauses, ts[start:])
}

func (ts phantomTokens) nullable() bool {
	if len(ts) >= 2 && ts[0].isName() && ts[0].value == "LowCardinality" && ts[1].isSymbol("(") {
		ts = ts[2:]
	}
	return len(ts) >= 2 && ts[0].isName() && ts[0].value == "Nullable" && ts[1].isSymbol("(")
}

func phantomCreateColumns(create string) (map[string]bool, error) {
	sql := phantomLex(create)
	for i, tok := range sql {
		if !tok.isSymbol("(") {
			continue
		}
		cols := map[string]bool{}
		for _, def := range sql[i+1:].splitClauses() {
			if len(def) < 2 || !def[0].isName() {
				return nil, fmt.Errorf("column definition %q is not parsed", def.source(create))
			}
			switch def[0].keyword() {
			case "INDEX", "PROJECTION", "CONSTRAINT":
				continue
			}
			cols[def[0].value] = def[1:].nullable()
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("no columns")
		}
		return cols, nil
	}
	return nil, fmt.Errorf("no column list")
}

func (ts phantomTokens) source(text string) string {
	if len(ts) == 0 {
		return ""
	}
	return text[ts[0].start:ts[len(ts)-1].end]
}

func (ts phantomTokens) keepsColumns() bool {
	if len(ts) == 0 {
		return false
	}
	switch ts[0].keyword() {
	case "ADD", "DROP", "MATERIALIZE", "CLEAR":
		if len(ts) >= 2 {
			switch ts[1].keyword() {
			case "INDEX", "PROJECTION", "CONSTRAINT", "STATISTICS":
				return true
			}
		}
	case "COMMENT":
		return ts[1:].starts("COLUMN")
	case "MODIFY":
		return ts[1:].starts("SETTING") || ts[1:].starts("TTL") || ts[1:].starts("COMMENT") || ts[1:].starts("ORDER", "BY")
	case "UPDATE", "DELETE":
		return true
	}
	return false
}

func (ts phantomTokens) alterColumn(cols map[string]bool) bool {
	if ts.keepsColumns() {
		return true
	}
	if len(ts) < 2 || !ts[1:].starts("COLUMN") {
		return false
	}

	action, args := ts[0].keyword(), ts[2:]
	guard := []string{"IF", "EXISTS"}
	if action == "ADD" {
		guard = []string{"IF", "NOT", "EXISTS"}
	}
	conditional := args.starts(guard...)
	if conditional {
		args = args[len(guard):]
	}
	if len(args) == 0 || !args[0].isName() {
		return false
	}
	column, rest := args[0].value, args[1:]
	nullable, exists := cols[column]
	switch action {
	case "ADD":
		if len(rest) == 0 {
			return false
		}
		if !conditional || !exists {
			cols[column] = rest.nullable()
		}
	case "MODIFY":
		if len(rest) == 0 {
			return false
		}
		switch rest[0].keyword() {
		case "DEFAULT", "MATERIALIZED", "ALIAS", "EPHEMERAL", "COMMENT", "CODEC", "TTL", "REMOVE", "SETTINGS":
			return true
		}
		if !conditional || exists {
			cols[column] = rest.nullable()
		}
	case "DROP":
		if len(rest) != 0 {
			return false
		}
		delete(cols, column)
	case "RENAME":
		if len(rest) != 2 || !rest.starts("TO") || !rest[1].isName() {
			return false
		}
		if !conditional || exists {
			cols[rest[1].value] = nullable
			delete(cols, column)
		}
	default:
		return false
	}
	return true
}

func (s phantomSchema) apply(stmt string) error {
	sql := phantomLex(stmt)
	if len(sql) == 0 {
		return nil
	}
	action, rest := sql[0].keyword(), sql[1:]
	switch action {
	case "ALTER":
		if !rest.starts("TABLE") {
			return nil
		}
		table, body, _ := rest[1:].skip("IF", "EXISTS").name()
		if cols, ok := s[table]; ok {
			for _, clause := range body.splitClauses() {
				if !clause.alterColumn(cols) {
					return fmt.Errorf("ALTER TABLE %s: clause %q is not parsed", table, clause.source(stmt))
				}
			}
		}
	case "CREATE", "DROP", "ATTACH", "DETACH":
		if action == "CREATE" {
			rest = rest.skip("OR", "REPLACE")
		}
		if rest.starts("TABLE") {
			names := rest[1:].skip("IF", "NOT", "EXISTS").skip("IF", "EXISTS")
			table, _, _ := names.name()
			if _, ok := s[table]; ok {
				return fmt.Errorf("a %s TABLE of %s is not parsed", action, table)
			}
		}
	case "RENAME", "EXCHANGE":
		if rest.starts("TABLE") || rest.starts("TABLES") {
			for _, tok := range rest[1:] {
				if _, ok := s[tok.value]; ok && tok.isName() {
					return fmt.Errorf("a RENAME or EXCHANGE names %s and is not parsed", tok.value)
				}
			}
		}
	}
	return nil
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

// readTables records whether each in-scope table has a FINAL read.
func (ts phantomTokens) readTables() map[string]bool {
	anyCase := false
	for i := range ts {
		if ts[i:].starts("SELECT") {
			anyCase = true
			break
		}
	}
	tables := map[string]bool{}
	for i, tok := range ts {
		if tok.kind != phantomWord {
			continue
		}
		word := tok.value
		if anyCase {
			word = tok.keyword()
		}
		if word != "FROM" && word != "JOIN" {
			continue
		}
		table, tail, ok := ts[i+1:].name()
		if !ok {
			continue
		}
		if anyCase {
			table = strings.ToLower(table)
		}
		if inScopeTables[table] {
			tables[table] = tables[table] || tail.hasFinal()
		}
	}
	return tables
}

func (ts phantomTokens) hasFinal() bool {
	if ts.starts("FINAL") {
		return true
	}
	if len(ts) < 2 {
		return false
	}
	switch ts[0].keyword() {
	case "AS":
		ts = ts[1:]
	case "SAMPLE", "PREWHERE", "WHERE", "GROUP", "HAVING", "WINDOW", "QUALIFY", "ORDER", "LIMIT", "OFFSET", "FETCH",
		"SETTINGS", "UNION", "INTERSECT", "EXCEPT", "INTO", "FORMAT", "ARRAY", "JOIN", "ON", "USING",
		"LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "ANY", "ALL", "ASOF", "SEMI", "ANTI", "PASTE", "GLOBAL", "LOCAL":
		return false
	}
	return ts[0].isName() && ts[1:].starts("FINAL")
}

func phantomReadNames(tables map[string]bool) []string {
	var names []string
	for table := range tables {
		names = append(names, table)
	}
	sort.Strings(names)
	return names
}

// phantomReads returns the in-scope tables the text reads, sorted.
func phantomReads(text string) []string {
	return phantomReadNames(phantomLex(text).readTables())
}

// calls returns the calls that pass a bare Nullable column across versions.
func (ts phantomTokens) calls(text string, schema phantomSchema, tables map[string]bool) []string {
	if len(tables) == 0 {
		return nil
	}
	names := phantomReadNames(tables)
	var out []string
	for i, tok := range ts {
		if tok.kind != phantomWord || i+1 == len(ts) || !ts[i+1].isSymbol("(") {
			continue
		}
		call := strings.TrimSuffix(strings.ToLower(tok.value), "state")
		switch strings.TrimSuffix(call, "if") {
		case "argmax", "anylast", "any":
		default:
			continue
		}
		column, tail, ok := ts[i+2:].name()
		if !ok || len(tail) != 0 && !tail[0].isSymbol(",") && !tail[0].isSymbol(")") {
			continue
		}
		for _, table := range names {
			if schema[table][column] && !tables[table] {
				open := tok.value + text[tok.end:ts[i+1].end]
				out = append(out, fmt.Sprintf("%s%s) reads %s without FINAL; %s is Nullable in %s", open, column, table, column, table))
			}
		}
	}
	return out
}

// phantomKnownReads are the reads at main that break the rule, keyed by file, function and finding; each row matches
// exactly one call. They are live findings, not safe sites: a fix of one removes its row (a row with no finding fails).
var phantomKnownReads = map[string]string{}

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
	tokens := phantomLex(sql)
	return tokens.calls(sql, schema, tokens.readTables())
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

func TestPhantomReadQuotedIdentifiers(t *testing.T) {
	got := phantomFixture(t, "work_items", "description", `SELECT anyLast("description") FROM "work_items"`)
	if len(got) != 1 {
		t.Errorf("quoted table and column: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadQuotedFinalAlias(t *testing.T) {
	got := phantomFixture(t, "work_items", "description", "SELECT anyLast(description) FROM work_items AS `FINAL`")
	if len(got) != 1 {
		t.Errorf("backtick-quoted FINAL alias: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadSettingsFinalBare(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT anyLast(description) FROM work_items SETTINGS final = 0")
	if len(got) != 1 {
		t.Errorf("bare SETTINGS final: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadSettingsFinalQuoted(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		`SELECT anyLast(description) FROM work_items SETTINGS "final" = 0`)
	if len(got) != 1 {
		t.Errorf("quoted SETTINGS final: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadQualifiedColumnBare(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT anyLast(default.work_items.description) FROM default.work_items")
	if len(got) != 1 {
		t.Errorf("bare qualified column: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadQualifiedColumnQuoted(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		`SELECT anyLast("default"."work_items"."description") FROM "default"."work_items"`)
	if len(got) != 1 {
		t.Errorf("double-quoted qualified column: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadQualifiedColumnBacktick(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		"SELECT anyLast(`default`.`work_items`.`description`) FROM `default`.`work_items`")
	if len(got) != 1 {
		t.Errorf("backtick-quoted qualified column: %d finding(s) %q, want 1", len(got), got)
	}
}

func TestPhantomReadQuotedFromAlias(t *testing.T) {
	if got := phantomReads(`SELECT 1 AS "FROM work_items"`); len(got) != 0 {
		t.Errorf("quoted alias containing FROM: reads %q, want none", got)
	}
}

func TestPhantomSchemaQuotedAlter(t *testing.T) {
	schema := loadPhantomSchema(t)
	if err := schema.apply(`ALTER TABLE "work_items" ADD COLUMN "synthetic_label" Nullable(String)`); err != nil {
		t.Fatal(err)
	}
	if !schema["work_items"]["synthetic_label"] {
		t.Error("quoted ALTER TABLE ADD COLUMN: synthetic_label is not a Nullable column, want Nullable")
	}
}

func TestPhantomReadHashComment(t *testing.T) {
	for _, sql := range []string{
		"SELECT anyLast(description) FROM work_items\n# Consider changing this to FROM \"work_items\" FINAL.",
		"#! Consider changing this to FROM \"work_items\" FINAL.\nSELECT anyLast(description) FROM work_items",
	} {
		got := phantomFixture(t, "work_items", "description", sql)
		if len(got) != 1 {
			t.Errorf("hash comment in %q: %d finding(s) %q, want 1", sql, len(got), got)
		}
	}
}

func TestPhantomReadHeredoc(t *testing.T) {
	for _, sql := range []string{
		`SELECT anyLast(description), $$A literal " character$$ FROM work_items`,
		`SELECT anyLast(description), $tag_2$A literal $other$ FROM "work_items" FINAL and a " character$tag_2$ FROM work_items`,
	} {
		got := phantomFixture(t, "work_items", "description", sql)
		if len(got) != 1 {
			t.Errorf("heredoc in %q: %d finding(s) %q, want 1", sql, len(got), got)
		}
	}
}

func TestPhantomReadQuotedInsertTargetIsNotACall(t *testing.T) {
	got := phantomFixture(t, "work_items", "description",
		`INSERT INTO "anyLast" (description) SELECT description FROM work_items`)
	if len(got) != 0 {
		t.Errorf("quoted INSERT target: %d finding(s) %q, want 0", len(got), got)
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
		tokens := phantomLex(text.text)
		tables := tokens.readTables()
		for table := range tables {
			reads[table]++
		}
		for _, p := range tokens.calls(text.text, schema, tables) {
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
