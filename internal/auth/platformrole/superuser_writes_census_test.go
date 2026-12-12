package platformrole

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

var (
	usersWrite = regexp.MustCompile(`(?is)\b(?:insert\s+into|update)\s+(?:only\s+)?(?:"?public"?\s*\.\s*)?"?users"?\b`)
	insertHead = regexp.MustCompile(`(?is)\binsert\s+into\s+(?:public\s*\.\s*)?users(?:\s+as\s+\w+)?\s*`)
	updateHead = regexp.MustCompile(`(?is)\bupdate\s+(?:only\s+)?(?:public\s*\.\s*)?users\b`)
	setKeyword = regexp.MustCompile(`(?is)\bset\b`)
	valuesHead = regexp.MustCompile(`(?is)^\s*values\s*\(`)
	clauseEnd  = regexp.MustCompile(`(?is)^(?:where|from|returning)\b`)
)

const writesSuperuser = "writes is_superuser = "

// unparsedWrite is the value of a static users write whose targets the probe
// cannot parse: the census lists it as a finding, never accepts it.
const unparsedWrite = "unparsed"

// superuserWriteValue is the value a users INSERT or UPDATE statement gives
// is_superuser, lowered, or "" when the statement does not write it. Quoted
// and schema-qualified names, tuple SET targets and an ON CONFLICT DO UPDATE
// SET are read; a users write it cannot parse gives unparsedWrite.
func superuserWriteValue(sql string) string {
	sql = strings.ReplaceAll(sql, `"`, "")
	var values []string
	rest := sql
	if loc := insertHead.FindStringIndex(sql); loc != nil {
		rest = sql[loc[1]:]
		if !strings.HasPrefix(rest, "(") {
			return unparsedWrite
		}
		end := matchParen(rest, 0)
		if end < 0 {
			return unparsedWrite
		}
		columns := splitTopLevel(rest[1:end])
		rest = rest[end+1:]
		if head := strings.ToLower(columns[0]); strings.HasPrefix(head, "select") || strings.HasPrefix(head, "with") {
			return unparsedWrite
		}
		for i, column := range columns {
			if !strings.EqualFold(column, "is_superuser") {
				continue
			}
			vm := valuesHead.FindStringIndex(rest)
			if vm == nil {
				return unparsedWrite
			}
			open := vm[1] - 1
			close := matchParen(rest, open)
			if close < 0 {
				return unparsedWrite
			}
			row := splitTopLevel(rest[open+1 : close])
			if i >= len(row) {
				return unparsedWrite
			}
			values = append(values, strings.ToLower(row[i]))
		}
	} else if loc := updateHead.FindStringIndex(sql); loc != nil {
		rest = sql[loc[1]:]
		if !setKeyword.MatchString(rest) {
			return unparsedWrite
		}
	} else {
		return ""
	}
	if loc := setKeyword.FindStringIndex(rest); loc != nil {
		set, ok := setAssignments(rest[loc[1]:])
		if !ok {
			return unparsedWrite
		}
		values = append(values, set...)
	}
	return strings.Join(values, ",")
}

// matchParen is the index of the parenthesis closing the one at s[open], or -1.
func matchParen(s string, open int) int {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// setAssignments returns the values a SET clause gives is_superuser, and false
// when an assignment's target or value shape is not one it parses.
func setAssignments(clause string) ([]string, bool) {
	depth, end := 0, len(clause)
scan:
	for i := 0; i < len(clause); i++ {
		switch clause[i] {
		case '(':
			depth++
		case ')':
			depth--
		default:
			if depth == 0 && (i == 0 || !isWordByte(clause[i-1])) && clauseEnd.MatchString(clause[i:]) {
				end = i
				break scan
			}
		}
	}
	var values []string
	for _, assignment := range splitTopLevel(clause[:end]) {
		eq := topLevelEquals(assignment)
		if eq < 0 {
			return nil, false
		}
		lhs, rhs := strings.TrimSpace(assignment[:eq]), strings.TrimSpace(assignment[eq+1:])
		if !strings.HasPrefix(lhs, "(") {
			if columnName(lhs) == "is_superuser" {
				values = append(values, strings.ToLower(strings.Fields(rhs + " ")[0]))
			}
			continue
		}
		columns := splitTopLevel(lhs[1 : len(lhs)-1])
		if lower := strings.ToLower(rhs); strings.HasPrefix(lower, "row") {
			rhs = strings.TrimSpace(rhs[3:])
		}
		var row []string
		if strings.HasPrefix(rhs, "(") && matchParen(rhs, 0) == len(rhs)-1 {
			row = splitTopLevel(rhs[1 : len(rhs)-1])
		}
		for i, column := range columns {
			if columnName(column) != "is_superuser" {
				continue
			}
			if len(row) != len(columns) {
				return nil, false
			}
			values = append(values, strings.ToLower(row[i]))
		}
	}
	return values, true
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// columnName is the lowered column of a possibly qualified target.
func columnName(target string) string {
	target = strings.TrimSpace(target)
	return strings.ToLower(target[strings.LastIndex(target, ".")+1:])
}

// topLevelEquals is the index of the first = outside parentheses, or -1.
func topLevelEquals(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		case '=':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// splitTopLevel splits on the commas outside parentheses and trims each part.
func splitTopLevel(list string) []string {
	var parts []string
	depth, start := 0, 0
	for i, r := range list {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(list[start:i]))
				start = i + 1
			}
		}
	}
	return append(parts, strings.TrimSpace(list[start:]))
}

// matchSuperuserWrite finds a string literal that is a users INSERT or UPDATE
// statement writing is_superuser; its kind carries the value the statement
// gives the column (two values joined by ",").
func matchSuperuserWrite(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return nil
	}
	sql, err := strconv.Unquote(lit.Value)
	if err != nil || !usersWrite.MatchString(sql) {
		return nil
	}
	value := superuserWriteValue(sql)
	if value == "" {
		return nil
	}
	return []string{writesSuperuser + value}
}

// TestEverySuperuserWriteIsProvenWhileOwned is the census of the writes of
// public users.is_superuser: every non-test users INSERT or UPDATE statement
// that names the column (a constant false included: the column defaults to false, so an INSERT omits it) is listed in
// testdata/superuser_writes.tsv with the value it writes, its count and the test that proves what it does while
// the platform roles are owned (refused, or the column left out), so no write
// carries a switched read back into the public column. A fixture under
// internal/testsupport is listed with the proof "fixture".
func TestEverySuperuserWriteIsProvenWhileOwned(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	writes := readWriteRows(t)
	rows := map[string]astcensus.Row{}
	for _, row := range writes {
		rows[row.key()] = astcensus.Row{Count: row.count, Why: row.proof}
	}
	checkSuperuserCensus(t, superuserCensusRule(matchSuperuserWrite), rows,
		"omit the column, or list the write in testdata/superuser_writes.tsv with the test of its owned behaviour")
	for _, problem := range writeRowProblems(writes) {
		t.Error(problem)
	}
	for _, row := range writes {
		if row.proof == "fixture" {
			continue
		}
		for _, test := range strings.Split(row.proof, ",") {
			if !testExists(t, filepath.Join(root, filepath.Dir(row.file)), test) {
				t.Errorf("%s: proof %s is not a test in %s", row.key(), test, filepath.Dir(row.file))
			}
		}
	}
}

// writeRowProblems lists the rows of superuser_writes.tsv that no tree can make right, sorted.
func writeRowProblems(rows []writeRow) []string {
	var problems []string
	for _, row := range rows {
		if row.proof == "fixture" && !strings.HasPrefix(row.file, "internal/testsupport/") {
			problems = append(problems, row.key()+": only internal/testsupport may be proven by \"fixture\"")
		}
		if row.value == unparsedWrite {
			problems = append(problems, row.key()+": a row cannot accept a write the probe cannot parse")
		}
	}
	slices.Sort(problems)
	return problems
}

// testExists reports whether a _test.go file in dir declares func name.
func testExists(t *testing.T, dir, name string) bool {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, path := range matches {
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == name {
				return true
			}
		}
	}
	return false
}

type writeRow struct {
	file, function, value, proof string
	count                        int
}

func (w writeRow) key() string { return astcensus.Key(w.file, w.function, writesSuperuser+w.value) }

// readWriteRows reads testdata/superuser_writes.tsv, rows of file, function
// (<decl> for a package-level declaration), value, count and proof.
func readWriteRows(t *testing.T) []writeRow {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "superuser_writes.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var rows []writeRow
	seen := map[string]bool{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 5 || fields[2] == "" || fields[4] == "" {
			t.Fatalf("superuser_writes.tsv: %q is not file, function, value, count, proof", line)
		}
		n, err := strconv.Atoi(fields[3])
		if err != nil || n < 1 {
			t.Fatalf("superuser_writes.tsv: %q: count must be a positive number", line)
		}
		row := writeRow{file: fields[0], function: fields[1], value: fields[2], proof: fields[4], count: n}
		if seen[row.key()] {
			t.Fatalf("superuser_writes.tsv: %s listed twice", row.key())
		}
		seen[row.key()] = true
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestSuperuserWriteCensusNamesAPlantedWrite(t *testing.T) {
	const write = "\t_ = \"UPDATE users SET is_superuser = $2 WHERE id = $1\"\n"
	const planted = "package x\n\nvar seed = `INSERT INTO users (id, is_superuser) VALUES ($1, true)`\n\nfunc (s *svc[K, V]) planted() {\n" +
		write + write + "\t_ = `INSERT INTO users (id, is_superuser) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET is_superuser = 1`\n" +
		"\t_ = \"UPDATE users /* is_superuser */ WHERE id = $1\"\n\t_ = \"UPDATE users SET email = $2 WHERE id = $1\"\n" +
		"\t_ = \"SELECT is_superuser FROM users\"\n\t_ = \"UPDATE organizations SET is_superuser = true\"\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + write + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + write + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + write + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + write + "}\n",
	})
	census := superuserCensusRule(matchSuperuserWrite)
	census.MinFiles = 0
	set := writesSuperuser + "$2"
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", set): {
			Count: 1, Why: "TestMainIsRefusedWhileOwned",
		},
		astcensus.Key("internal/x/gone.go", "gone", set): {
			Count: 1, Why: "fixture",
		},
	}
	problems, err := astcensus.CheckProblems(root, census, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/gone.go", "gone", set) + ": row (fixture) matches no site",
		astcensus.Key("internal/x/testdata/t.go", "plantedData", set) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", writesSuperuser+"true") + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", writesSuperuser+"$2,1") + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", set) + ": found 2, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", writesSuperuser+unparsedWrite) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// The census alone accepts a row listing an unparsed write, so the row check must refuse it.
func TestASuperuserWriteRowCannotAcceptAnUnparsedWrite(t *testing.T) {
	const seed = "package x\n\nfunc seed() {\n\t_ = `INSERT INTO users (id, is_superuser) SELECT id, true FROM staging`\n}\n"
	root := plantSuperuserTree(t, map[string]string{"internal/testsupport/x/x.go": seed, "cmd/c/main.go": "package main\n"})
	census := superuserCensusRule(matchSuperuserWrite)
	census.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("internal/testsupport/x/x.go", "seed", writesSuperuser+unparsedWrite): {Count: 1, Why: "fixture"},
	}
	problems, err := astcensus.CheckProblems(root, census, rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("census problems %q, want none", problems)
	}
	unparsed := writeRow{file: "internal/testsupport/x/x.go", function: "seed", value: unparsedWrite, proof: "fixture", count: 1}
	outside := writeRow{file: "cmd/c/main.go", function: "main", value: "$2", proof: "fixture", count: 1}
	fixture := writeRow{file: "internal/testsupport/y/y.go", function: "f", value: "$3", proof: "fixture", count: 1}
	want := []string{
		outside.key() + ": only internal/testsupport may be proven by \"fixture\"",
		unparsed.key() + ": a row cannot accept a write the probe cannot parse",
	}
	if got := writeRowProblems([]writeRow{unparsed, outside, fixture}); !slices.Equal(got, want) {
		t.Errorf("row problems %q, want exactly %q", got, want)
	}
}

// The write probe reads the value each statement shape gives is_superuser.
func TestTheSuperuserWriteProbeSeesItsShapes(t *testing.T) {
	for sql, want := range map[string]string{
		"INSERT INTO users\n(id, email, is_active, is_superuser, token_version)\nVALUES ($1, NULLIF($2, ''), true, false, 0)": "false",
		"INSERT INTO public.users (id, is_superuser, created_at) VALUES ($1, $2, now())":                                      "$2",
		"\nUPDATE users SET email = $2, is_superuser = $8, updated_at = $9\nWHERE id = $1":                                    "$8",
		"UPDATE users SET is_superuser=TRUE WHERE id = $1":                                                                    "true",
		"UPDATE users SET email = $2, updated_at = $3 WHERE id = $1":                                                          "",
		"SELECT is_superuser FROM users WHERE id = $1":                                                                        "",
	} {
		if !usersWrite.MatchString(sql) && want != "" {
			t.Errorf("%q: not seen as a users write", sql)
		}
		if got := superuserWriteValue(sql); usersWrite.MatchString(sql) && got != want {
			t.Errorf("%q: value %q, want %q", sql, got, want)
		}
	}
}

// A users INSERT that names is_superuser with a constant false is a census
// finding, as any other value is.
func TestTheCensusFindsAConstantFalseSuperuserInsert(t *testing.T) {
	const source = "package p\n\nfunc f() {\n\t_ = `INSERT INTO users (id, is_superuser, token_version) VALUES ($1, false, 0)`\n}\n"
	root := plantSuperuserTree(t, map[string]string{"internal/p/p.go": source, "cmd/c/main.go": "package main\n"})
	census := superuserCensusRule(matchSuperuserWrite)
	census.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, census, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{astcensus.Key("internal/p/p.go", "f", writesSuperuser+"false") + ": found 1, no row"}; !slices.Equal(problems, want) {
		t.Errorf("problems %q, want exactly %q", problems, want)
	}
}

// The probe sees the quoted, qualified, tuple and conflict-update column
// target forms, each with the value it gives is_superuser.
func TestTheSuperuserWriteProbeSeesQuotedAndTupleTargets(t *testing.T) {
	for name, tc := range map[string]struct{ sql, want string }{
		"tuple_set":            {`UPDATE users SET (is_superuser) = (false) WHERE id = $1`, "false"},
		"tuple_set_two":        {`UPDATE users SET (email, is_superuser) = ($2, $3) WHERE id = $1`, "$3"},
		"tuple_set_quoted":     {`UPDATE users SET ("email", "is_superuser") = ($2, true) WHERE id = $1`, "true"},
		"quoted_set":           {`UPDATE users SET "is_superuser" = $2 WHERE id = $1`, "$2"},
		"quoted_insert":        {`INSERT INTO users (id, "is_superuser") VALUES ($1, false)`, "false"},
		"quoted_table_insert":  {`INSERT INTO "users" (id, is_superuser) VALUES ($1, $2)`, "$2"},
		"qualified_quoted":     {`INSERT INTO "public"."users" (id, "is_superuser") VALUES ($1, $2)`, "$2"},
		"qualified_update":     {`UPDATE public.users SET is_superuser = $2 WHERE id = $1`, "$2"},
		"quoted_table_update":  {`UPDATE "public"."users" SET (is_superuser) = ($2) WHERE id = $1`, "$2"},
		"qualified_column_set": {`UPDATE users SET users.is_superuser = $2 WHERE id = $1`, "$2"},
		"conflict_update":      {`INSERT INTO users (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET is_superuser = excluded.is_superuser`, "excluded.is_superuser"},
	} {
		t.Run(name, func(t *testing.T) {
			if !usersWrite.MatchString(strings.ReplaceAll(tc.sql, `"`, "")) {
				t.Fatalf("%q: not seen as a users write", tc.sql)
			}
			if got := superuserWriteValue(tc.sql); got != tc.want {
				t.Errorf("%q: value %q, want %q", tc.sql, got, tc.want)
			}
		})
	}
}

// A static users write whose targets the probe cannot parse is a finding, not
// an accept.
func TestTheSuperuserWriteProbeFailsClosedOnUnparsedTargets(t *testing.T) {
	for name, sql := range map[string]string{
		"insert_select":       `INSERT INTO users (id, is_superuser) SELECT id, false FROM staging`,
		"insert_no_columns":   `INSERT INTO users VALUES ($1, false) -- is_superuser`,
		"tuple_row_value":     `UPDATE users SET (is_superuser) = ROW(false) WHERE id = $1`,
		"update_no_set":       `UPDATE users /* is_superuser */ WHERE id = $1`,
		"insert_no_col_names": `INSERT INTO users SELECT * FROM staging /* is_superuser */`,
	} {
		t.Run(name, func(t *testing.T) {
			if got := superuserWriteValue(sql); got == "" {
				t.Errorf("%q: accepted, want a finding", sql)
			}
		})
	}
}
