package membershipreads

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// AuthTables are the tables the statement census (CHAOS-10867) lists: the five public tables go-api reads and writes for
// authorization, and the auth schema's session table. auth.sessions is named with its schema; the others without one or with
// public.
var AuthTables = []string{"users", "memberships", "org_invites", "organizations", "impersonation_sessions", "auth.sessions"}

// Statement is one row of the census: a function of go-api that holds a statement on an auth table, the operation, the table
// and the columns the statement names, with the number of such statements in that function.
type Statement struct {
	File    string
	Func    string
	Op      string
	Table   string
	Columns string
	Count   int
}

// Key is the row without its count.
func (s Statement) Key() string {
	return strings.Join([]string{s.File, s.Func, s.Op, s.Table, s.Columns}, "\t")
}

// Row is the checked-in text of the statement: the key and the count.
func (s Statement) Row() string {
	return fmt.Sprintf("%s\t%d", s.Key(), s.Count)
}

const tablePattern = `(?:(auth|public)\s*\.\s*)?"?(users|memberships|org_invites|organizations|impersonation_sessions|sessions)\b"?`

var (
	insertRe = regexp.MustCompile(`(?is)\binsert\s+into\s+` + tablePattern + `\s*(?:\(([^)]*)\))?`)
	updateRe = regexp.MustCompile(`(?is)\bupdate\s+(?:only\s+)?` + tablePattern + `(?:\s+(?:as\s+)?(\w+))?\s+set\s+(.*)`)
	deleteRe = regexp.MustCompile(`(?is)\bdelete\s+from\s+(?:only\s+)?` + tablePattern)
	readRe   = regexp.MustCompile(`(?is)\b(from|join|using)\s+(?:only\s+)?` + tablePattern + `(?:\s+(?:as\s+)?(\w+))?`)
	conflict = regexp.MustCompile(`(?is)\bon\s+conflict\b.*?\bdo\s+update\s+set\s+(.*)`)
	spaces   = regexp.MustCompile(`\s+`)
)

var notAlias = map[string]bool{
	"where": true, "on": true, "set": true, "left": true, "right": true, "inner": true, "outer": true, "cross": true, "full": true,
	"join": true, "group": true, "order": true, "limit": true, "offset": true, "for": true, "returning": true, "using": true,
	"union": true, "except": true, "intersect": true, "having": true, "natural": true, "lateral": true, "values": true,
	"select": true, "with": true, "and": true, "or": true, "from": true, "when": true, "then": true, "else": true, "end": true,
	"is": true, "in": true, "not": true, "null": true, "as": true,
}

func tableOf(schema, name string) (string, bool) {
	schema, name = strings.ToLower(schema), strings.ToLower(name)
	if name == "sessions" {
		if schema == "auth" {
			return "auth.sessions", true
		}
		return "", false
	}
	if schema == "auth" {
		return "", false
	}
	return name, true
}

// GoAPIScopes are the production roots of go-api: the census covers these and not query-api.
var GoAPIScopes = []Scope{
	{"internal/api", "go-api"},
	{"internal/apiservice", "go-api"},
}

// ParseLedger reads the checked-in census table: tab separated file, func, op, table, columns, count; blank lines and lines
// that start with # are skipped.
func ParseLedger(data string) ([]Statement, error) {
	var out []Statement
	for i, line := range strings.Split(data, "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 6 {
			return nil, fmt.Errorf("ledger line %d: %d fields, want 6", i+1, len(f))
		}
		n, err := strconv.Atoi(f[5])
		if err != nil || n < 1 {
			return nil, fmt.Errorf("ledger line %d: count %q", i+1, f[5])
		}
		out = append(out, Statement{File: f[0], Func: f[1], Op: f[2], Table: f[3], Columns: f[4], Count: n})
	}
	return out, nil
}

// Diff names every row of got that the ledger does not hold (with the row to add), every ledger row the code no longer has, and
// every row whose count moved. It is empty when the ledger and the code agree.
func Diff(got, ledger []Statement) []string {
	want := map[string]Statement{}
	for _, s := range ledger {
		want[s.Key()] = s
	}
	seen := map[string]bool{}
	var out []string
	for _, s := range got {
		seen[s.Key()] = true
		w, ok := want[s.Key()]
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("unlisted %s statement on %s in %s %s (columns %s): add the row %q", s.Op, s.Table, s.File, s.Func, s.Columns, s.Row()))
		case w.Count != s.Count:
			out = append(out, fmt.Sprintf("count moved for %s %s in %s %s (columns %s): ledger %d, code %d", s.Op, s.Table, s.File, s.Func, s.Columns, w.Count, s.Count))
		}
	}
	for _, s := range ledger {
		if !seen[s.Key()] {
			out = append(out, fmt.Sprintf("stale ledger row, the code no longer holds it: %q", s.Row()))
		}
	}
	sort.Strings(out)
	return out
}

// Statements scans the production code of the scopes and returns the census rows, sorted: one per function, operation, table
// and column list, with the count of such statements. A string is a statement when it holds INSERT INTO, UPDATE ... SET,
// DELETE FROM or FROM / JOIN / USING behind an auth table. A SELECT row names the columns the statement reads from the table
// (alias.column, or the select list when the table is the only one in it); "?" stands for a read the scan cannot attribute.
func Statements(root string, scopes []Scope) ([]Statement, error) {
	counts := map[string]*Statement{}
	err := walkSites(root, scopes, func(s site) {
		for _, st := range statementsIn(s.text) {
			st.File, st.Func = s.rel, s.scope
			if got, ok := counts[st.Key()]; ok {
				got.Count++
				continue
			}
			st.Count = 1
			counts[st.Key()] = &st
		}
	})
	if err != nil {
		return nil, err
	}
	out := make([]Statement, 0, len(counts))
	for _, st := range counts {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out, nil
}

var (
	dynamicRe = regexp.MustCompile(`(?is)(\bfor\s+)?\b(insert\s+into|update|delete\s+from|from|join)\s*(?:only\s+)?(?:%[sv]|\x00|$)`)
	verbStart = regexp.MustCompile(`(?is)^\s*\(?\s*(select|insert|update|delete|with)\b`)
	nameRe    = regexp.MustCompile(`(?is)^\s*"?(?:(auth|public)\s*"?\.\s*"?)?(users|memberships|org_invites|organizations|impersonation_sessions|sessions)"?\s*$`)
)

func statementsIn(raw string) []Statement {
	text := spaces.ReplaceAllString(stripSQLComments(raw), " ")
	var out []Statement
	if m := nameRe.FindStringSubmatch(text); m != nil {
		if table, ok := tableOf(m[1], m[2]); ok {
			out = append(out, Statement{Op: "NAME", Table: table, Columns: "-"})
		}
	}
	if verbStart.MatchString(text) {
		for _, m := range dynamicRe.FindAllStringSubmatch(text, -1) {
			if m[1] != "" {
				continue
			}
			op := "SELECT"
			switch strings.ToLower(strings.Fields(m[2])[0]) {
			case "insert":
				op = "INSERT"
			case "update":
				op = "UPDATE"
			case "delete":
				op = "DELETE"
			}
			out = append(out, Statement{Op: "DYNAMIC-" + op, Table: "(dynamic)", Columns: "-"})
		}
	}
	for _, m := range insertRe.FindAllStringSubmatch(text, -1) {
		table, ok := tableOf(m[1], m[2])
		if !ok {
			continue
		}
		columns := "?"
		if strings.TrimSpace(m[3]) != "" {
			columns = joinColumns(splitTop(m[3]))
		}
		out = append(out, Statement{Op: "INSERT", Table: table, Columns: columns})
		if c := conflict.FindStringSubmatch(text); c != nil {
			out = append(out, Statement{Op: "UPDATE", Table: table, Columns: joinColumns(assignedColumns(c[1]))})
		}
	}
	for _, m := range updateRe.FindAllStringSubmatch(text, -1) {
		table, ok := tableOf(m[1], m[2])
		if !ok {
			continue
		}
		out = append(out, Statement{Op: "UPDATE", Table: table, Columns: joinColumns(assignedColumns(m[4]))})
	}
	for _, m := range deleteRe.FindAllStringSubmatch(text, -1) {
		if table, ok := tableOf(m[1], m[2]); ok {
			out = append(out, Statement{Op: "DELETE", Table: table, Columns: "-"})
		}
	}
	reads := readRe.FindAllStringSubmatchIndex(text, -1)
	for _, m := range reads {
		kw := strings.ToLower(text[m[2]:m[3]])
		schema := ""
		if m[4] >= 0 {
			schema = text[m[4]:m[5]]
		}
		table, ok := tableOf(schema, text[m[6]:m[7]])
		if !ok {
			continue
		}
		if kw == "from" && deleteFollows(text[:m[0]]) {
			continue
		}
		alias := ""
		if m[8] >= 0 && !notAlias[strings.ToLower(text[m[8]:m[9]])] {
			alias = text[m[8]:m[9]]
		}
		out = append(out, Statement{Op: "SELECT", Table: table, Columns: readColumns(text, table, alias, len(reads))})
	}
	return out
}

func deleteFollows(before string) bool {
	trimmed := strings.TrimRight(before, " ")
	return strings.HasSuffix(strings.ToLower(trimmed), "delete")
}

func joinColumns(columns []string) string {
	seen := map[string]bool{}
	var out []string
	for _, c := range columns {
		c = strings.ToLower(strings.Trim(strings.TrimSpace(c), `"`))
		if c != "" && !seen[c] {
			seen[c] = true
			out = append(out, c)
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		return "?"
	}
	return strings.Join(out, ",")
}

// splitTop splits at commas outside parentheses and quotes.
func splitTop(s string) []string {
	var parts []string
	depth, start := 0, 0
	quote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}

var (
	stopSet   = regexp.MustCompile(`(?is)\b(where|from|returning|on\s+conflict)\b.*$`)
	columnLhs = regexp.MustCompile(`^\s*(?:\w+\.)?"?(\w+)"?\s*=`)
	tupleLhs  = regexp.MustCompile(`^\s*\(([^)]*)\)\s*=`)
)

// assignedColumns reads the left-hand side of each assignment of a SET clause: a = ..., t.a = ..., (a, b) = (...).
func assignedColumns(set string) []string {
	set = stopSet.ReplaceAllString(set, "")
	var out []string
	for _, part := range splitTop(set) {
		if m := tupleLhs.FindStringSubmatch(part); m != nil {
			out = append(out, strings.Split(m[1], ",")...)
			continue
		}
		if m := columnLhs.FindStringSubmatch(part); m != nil {
			out = append(out, m[1])
		}
	}
	return out
}

var (
	selectList = regexp.MustCompile(`(?is)\bselect\s+(?:distinct\s+)?(.*?)\s+from\b`)
	leadList   = regexp.MustCompile(`(?is)^(.+?)\s+from\b`)
)

// readColumns lists the columns a read takes from a table. alias.column references name them when the table has an alias (or
// is named in full); with no qualified reference and the only auth-table read in the string, the bare words of the select list
// do.
func readColumns(text, table, alias string, reads int) string {
	names := []string{regexp.QuoteMeta(table)}
	if i := strings.LastIndex(table, "."); i >= 0 {
		names = append(names, regexp.QuoteMeta(table[i+1:]))
	}
	if alias != "" {
		names = append(names, regexp.QuoteMeta(alias))
	}
	qualified := regexp.MustCompile(`(?i)(?:^|[^\w.])(?:` + strings.Join(names, "|") + `)\s*\.\s*"?(\w+|\*)`)
	var columns []string
	for _, m := range qualified.FindAllStringSubmatch(text, -1) {
		columns = append(columns, m[1])
	}
	if len(columns) > 0 || reads != 1 {
		return joinColumns(columns)
	}
	lists := selectList.FindAllStringSubmatch(text, -1)
	if len(lists) == 0 {
		lists = leadList.FindAllStringSubmatch(text, -1)
	}
	listed := len(lists) > 0
	for _, m := range lists {
		for _, item := range splitTop(m[1]) {
			item = strings.TrimSpace(item)
			if i := strings.LastIndex(strings.ToLower(item), " as "); i >= 0 {
				item = item[:i]
			}
			columns = append(columns, bareWords(item)...)
		}
	}
	if listed && len(columns) == 0 {
		return "-"
	}
	return joinColumns(columns)
}

var (
	wordRe   = regexp.MustCompile(`[A-Za-z_][A-Za-z_0-9]*|\*`)
	starCall = regexp.MustCompile(`\(\s*\*\s*\)`)
	callRe   = regexp.MustCompile(`[A-Za-z_][A-Za-z_0-9]*\s*\(`)
	stringRe = regexp.MustCompile(`'[^']*'|\$\d+|::\w+(?:\[\])?`)
	sqlWords = map[string]bool{"true": true, "false": true, "null": true, "case": true, "when": true, "then": true, "else": true, "end": true,
		"and": true, "or": true, "not": true, "is": true, "in": true, "distinct": true, "filter": true, "where": true, "over": true,
		"partition": true, "select": true, "exists": true, "by": true, "order": true, "asc": true, "desc": true, "interval": true, "now": true, "current_timestamp": true}
)

func bareWords(item string) []string {
	item = starCall.ReplaceAllString(stringRe.ReplaceAllString(item, " "), "(")
	calls := map[string]bool{}
	for _, c := range callRe.FindAllString(item, -1) {
		calls[strings.ToLower(strings.TrimSpace(strings.TrimSuffix(c, "(")))] = true
	}
	var out []string
	for _, w := range wordRe.FindAllString(item, -1) {
		if lw := strings.ToLower(w); !calls[lw] && !sqlWords[lw] {
			out = append(out, w)
		}
	}
	return out
}
