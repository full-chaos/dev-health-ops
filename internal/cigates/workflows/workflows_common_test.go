package workflows_test

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"unicode"

	"gopkg.in/yaml.v3"
)

// CHAOS-10177 (PR B of CHAOS-10174): shared helpers for the workflow-shape guards ported from tests/tooling.
// Every guard is a function of a repo root, so the real tree is checked by one test and a planted defect is
// checked by copying the real file into a temp tree, breaking exactly one thing, and asserting the guard's message.

type yamlMap = map[string]any

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// yamlCache keeps one parsed document per exact YAML text for the test binary: most guards parse the same real
// workflow files again and again. A hit returns a deep copy, so a caller that edits its document never changes what
// the next caller gets. Text that fails to parse is never cached.
var yamlCache sync.Map // text -> yamlMap

func parseYAML(t *testing.T, text, what string) yamlMap {
	t.Helper()
	if v, ok := yamlCache.Load(text); ok {
		return deepCopyYAML(v.(yamlMap)).(yamlMap)
	}
	var doc yamlMap
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
		t.Fatalf("%s: invalid YAML: %v", what, err)
	}
	if doc == nil {
		doc = yamlMap{}
	}
	yamlCache.Store(text, deepCopyYAML(doc).(yamlMap))
	return doc
}

// deepCopyYAML copies the containers yaml.v3 decodes into an any; scalars are immutable values.
func deepCopyYAML(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = deepCopyYAML(e)
		}
		return out
	case map[any]any:
		out := make(map[any]any, len(x))
		for k, e := range x {
			out[k] = deepCopyYAML(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = deepCopyYAML(e)
		}
		return out
	default:
		return v
	}
}

func loadWf(t *testing.T, root, name string) yamlMap {
	t.Helper()
	return parseYAML(t, readFile(t, filepath.Join(root, ".github", "workflows", name)), name)
}

func workflowNames(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	for _, ext := range []string{"*.yml", "*.yaml"} {
		m, err := filepath.Glob(filepath.Join(root, ".github", "workflows", ext))
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, m...)
	}
	var names []string
	for _, p := range paths {
		names = append(names, filepath.Base(p))
	}
	sort.Strings(names)
	return names
}

func asMap(v any) yamlMap {
	m, _ := v.(yamlMap)
	return m
}

func asList(v any) []any {
	l, _ := v.([]any)
	return l
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func sortedKeys(m yamlMap) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func jobsOf(doc yamlMap) yamlMap { return asMap(doc["jobs"]) }

// stepsOf returns the steps of a job as maps.
func stepsOf(job any) []yamlMap {
	var out []yamlMap
	for _, s := range asList(asMap(job)["steps"]) {
		if m := asMap(s); m != nil {
			out = append(out, m)
		}
	}
	return out
}

// plantTree copies the named repo files into a temp root, applying each mutation (old -> new, exactly once
// required) to the matching file. It returns the temp root. A mutation whose old text is absent fails the
// test: a planted defect that did not land would make its red proof vacuous.
type mutation struct{ file, old, new string }

// allMarker prefixes a mutation's new text to replace EVERY occurrence (a defect planted in a repeated phrase).
const allMarker = "\x00ALL\x00"

func plantTree(t *testing.T, root string, files []string, muts ...mutation) string {
	t.Helper()
	out := t.TempDir()
	for _, f := range files {
		text := readFile(t, filepath.Join(root, f))
		for _, m := range muts {
			if m.file != f {
				continue
			}
			if !strings.Contains(text, m.old) {
				t.Fatalf("planted defect did not land: %q not found in %s", m.old, f)
			}
			if rest, all := strings.CutPrefix(m.new, allMarker); all {
				text = strings.ReplaceAll(text, m.old, rest)
			} else {
				text = strings.Replace(text, m.old, m.new, 1)
			}
		}
		dst := filepath.Join(out, f)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// editJob applies edit to the parsed jobs.<job> of doc; a control whose edit misses the job or changes nothing fails.
func editJob(t *testing.T, doc yamlMap, job string, edit func(yamlMap)) yamlMap {
	t.Helper()
	j := asMap(jobsOf(doc)[job])
	if j == nil {
		t.Fatalf("planted defect did not land: no job %s", job)
	}
	before := deepCopyYAML(j)
	edit(j)
	if reflect.DeepEqual(before, any(j)) {
		t.Fatalf("planted defect did not land: job %s did not change", job)
	}
	return doc
}

// plantDoc writes doc as the workflow file wf under a temp root and returns the root.
func plantDoc(t *testing.T, wf string, doc yamlMap) string {
	t.Helper()
	b, err := yaml.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	dst := filepath.Join(out, wf)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return out
}

// replaceInRun replaces from with to in the code (not a comment or a heredoc body) of the first line of each step run
// that runs it.
func replaceInRun(from, to string) func(yamlMap) {
	return func(j yamlMap) {
		for _, s := range stepsOf(j) {
			lines := strings.Split(asString(s["run"]), "\n")
			for i, code := range execLines(asString(s["run"])) {
				if strings.Contains(code, from) {
					lines[i] = strings.Replace(code, from, to, 1) + lines[i][len(code):]
					s["run"] = strings.Join(lines, "\n")
					break
				}
			}
		}
	}
}

func containsAll(got []string, want ...string) bool {
	joined := strings.Join(got, "\n")
	for _, w := range want {
		if !strings.Contains(joined, w) {
			return false
		}
	}
	return true
}

// expectViolations asserts the guard is silent on the real tree.
func expectNoViolations(t *testing.T, got []string) {
	t.Helper()
	if len(got) != 0 {
		t.Fatalf("guard reports violations on the real tree:\n%s", strings.Join(got, "\n"))
	}
}

// expectViolation asserts the planted defect is reported and the message names it.
func expectViolation(t *testing.T, got []string, mustContain ...string) {
	t.Helper()
	if len(got) == 0 {
		t.Fatalf("planted defect was NOT caught (guard returned no violation)")
	}
	if !containsAll(got, mustContain...) {
		t.Fatalf("guard fired but its message does not name the defect %v:\n%s", mustContain, strings.Join(got, "\n"))
	}
	t.Logf("planted defect caught: %s", got[0])
}

// shellCode returns the code of a shell script or a workflow run value: full-line comments and trailing `# ...`
// comments (outside quotes) are removed, so a token that only appears in a comment never satisfies a guard.
func shellCode(text string) string {
	lines := strings.Split(text, "\n")
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "#") {
			continue
		}
		var q byte
		for j := 0; j < len(l); j++ {
			c := l[j]
			switch {
			case q != 0:
				if c == q {
					q = 0
				}
			case c == '\'' || c == '"':
				q = c
			case c == '#' && j > 0 && (l[j-1] == ' ' || l[j-1] == '\t'):
				l = l[:j]
			}
		}
		out = append(out, l)
	}
	return strings.Join(out, "\n")
}

// shellCommands is shellCode without the lines that only print: an echo or printf of a command is not the command.
func shellCommands(text string) string {
	var out []string
	for _, l := range strings.Split(shellCode(text), "\n") {
		if f := strings.Fields(l); len(f) > 0 && (f[0] == "echo" || f[0] == "printf") {
			continue
		}
		out = append(out, l)
	}
	return strings.Join(out, "\n")
}

// ifNode is a parsed GitHub `if:` expression: an atom, or an && / || node over its terms.
type ifNode struct {
	op   string
	atom string
	kids []*ifNode
}

// ifSquash collapses whitespace runs outside single-quoted strings and trims the ends.
func ifSquash(s string) string {
	var b strings.Builder
	inQuote, space := false, false
	for _, r := range strings.TrimSpace(s) {
		if r == '\'' {
			inQuote = !inQuote
		}
		if !inQuote && (r == ' ' || r == '\t' || r == '\n' || r == '\r') {
			space = true
			continue
		}
		if space {
			b.WriteByte(' ')
			space = false
		}
		b.WriteRune(r)
	}
	return b.String()
}

// ifStripExpr drops a `${{ }}` wrapper, then squashes whitespace.
func ifStripExpr(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "${{") && strings.HasSuffix(s, "}}") {
		s = s[3 : len(s)-2]
	}
	return ifSquash(s)
}

// ifCloseOf returns the index of the paren or bracket that closes the one at s[open], or -1.
func ifCloseOf(s string, open int) int {
	var stack []byte
	inQuote := false
	for i := open; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'':
			inQuote = !inQuote
		case inQuote:
		case c == '(' || c == '[':
			stack = append(stack, c)
		case c == ')' || c == ']':
			if len(stack) == 0 || (c == ')') != (stack[len(stack)-1] == '(') {
				return -1
			}
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				return i
			}
		}
	}
	return -1
}

// ifWellFormed reports whether an if expression is one ${{ }} wrapper at most, with closed quotes, paired ( ) and [ ],
// and a non-empty operand on each side of every && and ||.
func ifWellFormed(expr string) bool {
	s := ifStripExpr(expr)
	if strings.Contains(s, "${{") || strings.Contains(s, "}}") {
		return false
	}
	var stack []byte
	inQuote := false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'':
			inQuote = !inQuote
		case inQuote:
		case c == '(' || c == '[':
			stack = append(stack, c)
		case c == ')' || c == ']':
			if len(stack) == 0 || (c == ')') != (stack[len(stack)-1] == '(') {
				return false
			}
			stack = stack[:len(stack)-1]
		}
	}
	return !inQuote && len(stack) == 0 && !ifSplitToken.MatchString(ifQuotesAsWords(s)) && ifOperandsNonEmpty(s)
}

// ifSplitToken finds a blank inside a name or an operator outside quotes: `a.b c`, `go- x`, `= =`, `& &`.
var ifSplitToken = regexp.MustCompile(`[\w.\])-][ \t]+[\w.(\[-]|[=!<>][ \t]+=|&[ \t]+&|\|[ \t]+\|`)

// ifQuotesAsWords replaces each single-quoted string of s with one word, so a string is an operand, never a gap.
func ifQuotesAsWords(s string) string {
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			if !inQuote {
				b.WriteByte('S')
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// ifOperandsNonEmpty walks the && / || tree (and groups) of a balanced expression for an empty operand.
func ifOperandsNonEmpty(s string) bool {
	s = strings.TrimSpace(s)
	for strings.HasPrefix(s, "(") && ifCloseOf(s, 0) == len(s)-1 {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	if s == "" {
		return false
	}
	for _, op := range []string{"||", "&&"} {
		parts := ifSplit(s, op)
		if len(parts) < 2 {
			continue
		}
		for _, p := range parts {
			if !ifOperandsNonEmpty(p) {
				return false
			}
		}
		return true
	}
	if t := strings.TrimLeft(s, "! \t"); t != s {
		return ifOperandsNonEmpty(t)
	}
	return ifGroupsNonEmpty(s)
}

// ifGroupsNonEmpty checks each ( ) and [ ] of an atom: an index or a group needs an operand, a call may take none,
// and every comma-separated argument needs one.
func ifGroupsNonEmpty(s string) bool {
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '\'':
			inQuote = !inQuote
		case inQuote || c != '(' && c != '[':
		default:
			end := ifCloseOf(s, i)
			if end < 0 {
				return false
			}
			inner := strings.TrimSpace(s[i+1 : end])
			call := c == '(' && i > 0 && (s[i-1] == '_' || unicode.IsLetter(rune(s[i-1])) || unicode.IsDigit(rune(s[i-1])))
			if inner == "" && !call {
				return false
			}
			if inner != "" {
				for _, p := range ifSplit(inner, ",") {
					if !ifOperandsNonEmpty(p) {
						return false
					}
				}
			}
			i = end
		}
	}
	return true
}

// ifSplit splits s on a top-level operator, outside parentheses and quotes.
func ifSplit(s, op string) []string {
	var parts []string
	depth, inQuote, from := 0, false, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'':
			inQuote = !inQuote
		case inQuote:
		case c == '(' || c == '[':
			depth++
		case c == ')' || c == ']':
			depth--
		case depth == 0 && strings.HasPrefix(s[i:], op):
			parts = append(parts, strings.TrimSpace(s[from:i]))
			from = i + len(op)
			i += len(op) - 1
		}
	}
	return append(parts, strings.TrimSpace(s[from:]))
}

// ifParseNorm parses a squashed expression; && binds tighter than ||, redundant outer parens go, and same-operator groups flatten.
func ifParseNorm(s string) *ifNode {
	for strings.HasPrefix(s, "(") && ifCloseOf(s, 0) == len(s)-1 {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	for _, op := range []string{"||", "&&"} {
		parts := ifSplit(s, op)
		if len(parts) < 2 {
			continue
		}
		n := &ifNode{op: op}
		for _, p := range parts {
			k := ifParseNorm(p)
			if k.op == op {
				n.kids = append(n.kids, k.kids...)
			} else {
				n.kids = append(n.kids, k)
			}
		}
		return n
	}
	if strings.HasPrefix(s, "!(") && ifCloseOf(s, 1) == len(s)-1 {
		s = "!(" + ifCanonNode(ifParseNorm(strings.TrimSpace(s[2:len(s)-1]))) + ")"
	}
	return &ifNode{atom: ifOperandParens(ifSpaceCmp(ifNoSpace(s)))}
}

// ifNoSpace re-spaces an atom outside single-quoted strings: no whitespace except one space after a comma and around
// && and ||, so an atom's tokens compare and not its spacing.
func ifNoSpace(s string) string {
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			inQuote = !inQuote
		}
		switch {
		case inQuote:
			b.WriteByte(c)
		case c == ' ' || c == '\t':
		case c == ',':
			b.WriteString(", ")
		case (c == '&' || c == '|') && i+1 < len(s) && s[i+1] == c:
			b.WriteString(" " + s[i:i+2] + " ")
			i++
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// ifOperandParens drops parentheses that wrap a whole operand of one comparison when the operand holds no operator.
func ifOperandParens(a string) string {
	for _, op := range []string{" == ", " != ", " <= ", " >= ", " < ", " > "} {
		parts := ifSplit(a, op)
		if len(parts) != 2 {
			continue
		}
		for i, p := range parts {
			for strings.HasPrefix(p, "(") && ifCloseOf(p, 0) == len(p)-1 && !strings.ContainsAny(ifUnquoted(p[1:len(p)-1]), "=!<>&|") {
				p = strings.TrimSpace(p[1 : len(p)-1])
			}
			parts[i] = p
		}
		return parts[0] + op + parts[1]
	}
	return a
}

// ifUnquoted drops the single-quoted strings of s, so an operator character inside a string literal is data.
func ifUnquoted(s string) string {
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// ifSpaceCmp puts one space each side of ==, !=, <=, >=, < and > outside quotes.
func ifSpaceCmp(s string) string {
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			inQuote = !inQuote
		}
		if inQuote || !strings.ContainsRune("=!<>", rune(c)) {
			b.WriteByte(c)
			continue
		}
		op := string(c)
		if i+1 < len(s) && s[i+1] == '=' && c != '=' || c == '=' && i+1 < len(s) && s[i+1] == '=' {
			op = s[i : i+2]
		}
		if op == "!" || op == "=" {
			b.WriteByte(c)
			continue
		}
		out := strings.TrimRight(b.String(), " ")
		b.Reset()
		b.WriteString(out + " " + op + " ")
		i += len(op) - 1
		for i+1 < len(s) && s[i+1] == ' ' {
			i++
		}
	}
	return b.String()
}

// ifCanonNode renders a node with its terms sorted, so reordered terms render alike.
func ifCanonNode(n *ifNode) string {
	if n.op == "" {
		return n.atom
	}
	terms := make([]string, len(n.kids))
	for i, k := range n.kids {
		terms[i] = ifCanonNode(k)
		if k.op != "" {
			terms[i] = "(" + terms[i] + ")"
		}
	}
	// A term that can fail (fromJSON) keeps its place: the short-circuit decides whether it runs.
	if !strings.Contains(strings.ToLower(strings.Join(terms, " ")), "fromjson(") {
		sort.Strings(terms)
	}
	return strings.Join(terms, " "+n.op+" ")
}

// ifCanon is the order- and whitespace-insensitive form of an `if:` expression.
func ifCanon(expr string) string { return ifCanonNode(ifParseNorm(ifStripExpr(expr))) }

// ifTerms returns the top-level operator ("" for a single term) and the sorted canonical terms.
func ifTerms(expr string) (op string, terms []string) {
	n := ifParseNorm(ifStripExpr(expr))
	if n.op == "" {
		return "", []string{ifCanonNode(n)}
	}
	for _, k := range n.kids {
		c := ifCanonNode(k)
		if k.op != "" {
			c = "(" + c + ")"
		}
		terms = append(terms, c)
	}
	sort.Strings(terms)
	return n.op, terms
}

// ifSame reports whether two expressions hold the same terms under the same operators.
func ifSame(a, b string) bool { return ifWellFormed(a) && ifWellFormed(b) && ifCanon(a) == ifCanon(b) }

// ifValueSame is ifSame for a value-yielding scalar: one ${{ }} wrapper spans the raw value, the || terms keep their
// order and each && keeps its last term, since those decide the value it yields.
func ifValueSame(got, want string) bool {
	if !strings.HasPrefix(got, "${{") || !strings.HasSuffix(got, "}}") || !ifSame(got, want) {
		return false
	}
	return ifValueShape(ifParseNorm(ifStripExpr(got)), true) == ifValueShape(ifParseNorm(ifStripExpr(want)), true)
}

// ifValueShape renders what decides a node's value: every || term in order; for an && whose falsy term can be the
// value (exact), every term in order, else only its last term (an || before it tests it for truth only).
func ifValueShape(n *ifNode, exact bool) string {
	switch {
	case n.op == "":
		return n.atom
	case n.op == "&&" && !exact && !strings.Contains(strings.ToLower(ifCanonNode(n)), "fromjson("):
		return "&&(" + ifValueShape(n.kids[len(n.kids)-1], false) + ")"
	}
	terms := make([]string, len(n.kids))
	for i, k := range n.kids {
		terms[i] = ifValueShape(k, n.op == "&&" || i == len(n.kids)-1 && exact)
	}
	return n.op + "(" + strings.Join(terms, ", ") + ")"
}

// gatedJobSame reads a GATED_JOB_n value job|mode|expr with expr compared by ifValueSame.
func gatedJobSame(got, job, mode, expr string) bool {
	p := strings.SplitN(got, "|", 3)
	return len(p) == 3 && p[0] == job && p[1] == mode && ifValueSame(p[2], expr)
}

// execLines returns each line of a shell text as the code Bash runs from it: "" for a comment line or a heredoc body
// line, else the line without its trailing comment.
func execLines(text string) []string {
	lines := strings.Split(text, "\n")
	out := make([]string, len(lines))
	end, tabs := "", false
	for i, l := range lines {
		if end != "" {
			if t := l; t == end || tabs && strings.TrimLeft(t, "\t") == end {
				end = ""
			}
			continue
		}
		out[i] = shellCode(l)
		if d, t := heredocDelim(out[i]); d != "" {
			end, tabs = d, t
		}
	}
	return out
}

// heredocDelim returns the delimiter of the first heredoc a code line opens outside quotes (<<WORD, <<-WORD, <<'WORD',
// <<"WORD" or <<\WORD; a <<< here-string opens none) and whether its body may indent the delimiter with tabs.
func heredocDelim(code string) (string, bool) {
	blank := shellBlank(code)
	for i := 0; i+1 < len(blank); i++ {
		if blank[i] != '<' || blank[i+1] != '<' {
			continue
		}
		if i+2 < len(blank) && blank[i+2] == '<' {
			i += 2
			continue
		}
		rest := code[i+2:]
		tabs := strings.HasPrefix(rest, "-")
		if m := heredocWord.FindStringSubmatch(strings.TrimLeft(strings.TrimPrefix(rest, "-"), " \t")); m != nil {
			return m[1] + m[2] + m[3] + m[4], tabs
		}
		return "", false
	}
	return "", false
}

var heredocWord = regexp.MustCompile(`^(?:\\([A-Za-z_]\w*)|'([^']+)'|"([^"]+)"|([A-Za-z_]\w*))`)

// shellBlank returns code with each quoted character and each backslash-escaped character turned into x, so only
// unquoted shell syntax is left, at the same offsets.
func shellBlank(code string) string {
	b := []byte(code)
	var q byte
	for i := 0; i < len(b); i++ {
		switch c := b[i]; {
		case q == '\'' && c != '\'':
			b[i] = 'x'
		case q == '"' && c == '\\' && i+1 < len(b):
			b[i], b[i+1] = 'x', 'x'
			i++
		case q == '"' && c != '"':
			b[i] = 'x'
		case q != 0:
			q = 0
		case c == '\\' && i+1 < len(b):
			b[i], b[i+1] = 'x', 'x'
			i++
		case c == '\'' || c == '"':
			q = c
		}
	}
	return string(b)
}

// runHasLine reports whether one code line of run, read with Bash blanks and not joined to a line by a backslash, is want.
func runHasLine(run, want string) bool {
	lines := execLines(run)
	for i, l := range lines {
		joined := strings.HasSuffix(l, "\\") || i > 0 && strings.HasSuffix(lines[i-1], "\\")
		if !joined && squash(l) == squash(want) {
			return true
		}
	}
	return false
}

// ifAndTerms returns the top-level && terms; any other expression is one term.
func ifAndTerms(expr string) []string {
	if op, terms := ifTerms(expr); op == "&&" || op == "" {
		return terms
	}
	return []string{ifCanon(expr)}
}

// ifHoldsGate reports whether every top-level && term of gate is a top-level && term of expr.
func ifHoldsGate(expr, gate string) bool {
	if !ifWellFormed(expr) || !ifWellFormed(gate) {
		return false
	}
	have := map[string]bool{}
	for _, t := range ifAndTerms(expr) {
		have[t] = true
	}
	for _, t := range ifAndTerms(gate) {
		if !have[t] {
			return false
		}
	}
	return true
}

// prDocsGateExpr gates go.yml's integration-selection step to a pull request that is not docs-only.
const prDocsGateExpr = "github.event_name == 'pull_request' && steps.docs.outputs.docs_only != 'true'"

const legGateExpr = "needs.go-quality-plan.outputs.draft_skip != 'true'"

// legGateIf reports whether a go-quality-leg job `if:` is the draft_skip gate.
func legGateIf(v any) bool { return ifSame(asString(v), legGateExpr) }
