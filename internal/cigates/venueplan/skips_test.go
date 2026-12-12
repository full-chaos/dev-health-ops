package venueplan_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/venueplan"
)

const (
	knownMsg   = "KNOWN-DIVERGENCE CHAOS-7 python=404 go=401: CHAOS-7, rule 1: x"
	knownTable = "# ticket\ttest\trow\treason\nCHAOS-7\tTestVenueX\trow_a\ta stricter answer\n"
)

// eventLine is one go test -json event.
func eventLine(action, test, output string) string {
	e := map[string]string{"Action": action, "Package": "example/venue", "Test": test}
	if output != "" {
		e["Output"] = output
	}
	b, _ := json.Marshal(e)
	return string(b)
}

// testLines are the events of a test that writes outputs and ends with action, and a line that is not an event.
func testLines(test, action string, outputs ...string) []string {
	lines := []string{eventLine("run", test, ""), "a line go test wrote that is not an event"}
	for _, o := range outputs {
		lines = append(lines, eventLine("output", test, o))
	}
	return append(lines, eventLine(action, test, ""))
}

// skipLines are the events of a test that skipped with message (no message line when empty).
func skipLines(test, message string) []string {
	outputs := []string{"=== RUN   " + test + "\n", "--- SKIP: " + test + " (0.00s)\n"}
	if message != "" {
		outputs = append(outputs, "    venueoracle.go:540: "+message+"\n")
	}
	return testLines(test, "skip", append(outputs, "        detail line\n")...)
}

func logOf(parts ...[]string) string {
	var b strings.Builder
	for _, p := range parts {
		for _, l := range p {
			b.WriteString(l + "\n")
		}
	}
	return b.String()
}

type skipsCase struct {
	name     string
	log      string
	ledger   string
	noLog    bool
	noLedger bool
	names    []string
}

// skipsCases is the table of the shell equivalence cell: the ledger is knownTable unless the case sets one, and the
// NAME is TestVenueX unless it sets names.
func skipsCases() []skipsCase {
	held := func(rows ...string) string {
		out := knownTable
		for _, r := range rows {
			out += "CHAOS-7\tTestVenueX\t" + r + "\ta reason\n"
		}
		return out
	}
	row := func(message string) string { return logOf(skipLines("TestVenueX/row_a", message)) }
	return []skipsCase{
		{name: "no skip", log: logOf(testLines("TestVenueX/row_a", "pass", "--- PASS\n"), testLines("TestVenueX", "pass"))},
		{name: "a skip with no message", log: row("")},
		{name: "a plain skip", log: row("the stub is not configured")},
		{name: "a ledger known divergence", log: row(knownMsg)},
		{name: "no python= and go=", log: row("KNOWN-DIVERGENCE CHAOS-7: no answers")},
		{name: "python= only", log: row("KNOWN-DIVERGENCE CHAOS-7 python=404: one answer")},
		{name: "go= only", log: row("KNOWN-DIVERGENCE CHAOS-7 go=401: one answer")},
		{name: "the ledger missing", log: row(knownMsg), noLedger: true},
		{name: "the ledger missing, no known divergence", log: row("the stub is not configured"), noLedger: true},
		{name: "a ticket the ledger does not hold", log: row("KNOWN-DIVERGENCE CHAOS-8 python=404 go=401: other")},
		{name: "a row the ledger does not hold", log: row(knownMsg), ledger: strings.Replace(knownTable, "\trow_a\t", "\trow_b\t", 1)},
		{name: "a # row", log: row(knownMsg), ledger: "#CHAOS-7\tTestVenueX\trow_a\tx\n"},
		{name: "the top test and an empty row", log: logOf(skipLines("TestVenueX", knownMsg)), ledger: "CHAOS-7\tTestVenueX\t\tx\n"},
		{name: "the top test", log: logOf(skipLines("TestVenueX", knownMsg))},
		{name: "two skips of one test", log: logOf(skipLines("TestVenueX/row_b", knownMsg), skipLines("TestVenueX/row_a", knownMsg))},
		{name: "one skip twice", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueX/row_a", knownMsg))},
		{name: "the first message line", log: logOf(testLines("TestVenueX/row_a", "skip",
			"    venueoracle.go:540: KNOWN-DIVERGENCE CHAOS-8 python=1 go=2\n", "    venueoracle.go:541: "+knownMsg+"\n"))},
		{name: "message lines that do not match", log: logOf(testLines("TestVenueX/row_a", "skip",
			"venueoracle.go:540: "+knownMsg+"\n", "    venueoracle.go: "+knownMsg+"\n", "    venueoracle.go:540:  "+knownMsg+"\n",
			"    x\n    venueoracle.go:540: "+knownMsg+"\n", "    venueoracle.go:540: KNOWN-DIVERGENCE\n"))},
		{name: "the word boundary after the ticket", log: logOf(
			skipLines("TestVenueX/row_a", "KNOWN-DIVERGENCE CHAOS-7é python=1 go=2"),
			skipLines("TestVenueX/row_b", "KNOWN-DIVERGENCE CHAOS-7_x python=1 go=2"),
			skipLines("TestVenueX/row_c", "KNOWN-DIVERGENCE CHAOS-7x python=1 go=2"),
			skipLines("TestVenueX/row_d", "KNOWN-DIVERGENCE CHAOS-7-x python=1 go=2"),
			skipLines("TestVenueX/row_e", "KNOWN-DIVERGENCE CHAOS-7,python=1 go=2"),
			testLines("TestVenueX/row_f", "skip", "    venueoracle.go:540: KNOWN-DIVERGENCE CHAOS-7")),
			ledger: held("row_b", "row_c", "row_d", "row_e", "row_f")},
		{name: "a message with no ticket", log: row("KNOWN-DIVERGENCE CHAOS-x python=1 go=2")},
		{name: "the answer characters", log: logOf(
			skipLines("TestVenueX/row_a", "KNOWN-DIVERGENCE CHAOS-7 python=40:4 go=a,b;c=d: x"),
			skipLines("TestVenueX/row_b", "KNOWN-DIVERGENCE CHAOS-7 python=4\t04 go=401\r tail"),
			skipLines("TestVenueX/row_c", "KNOWN-DIVERGENCE CHAOS-7 python=1: the reason, go=2"),
			skipLines("TestVenueX/row_d", "KNOWN-DIVERGENCE CHAOS-7 xpython=1 go=2"),
			skipLines("TestVenueX/row_e", "KNOWN-DIVERGENCE CHAOS-7 python=: python=ü go=\\x")),
			ledger: held("row_b", "row_c", "row_d", "row_e")},
		{name: "a NAME prefix that is not a subtest", log: logOf(skipLines("TestVenueXY/row_a", knownMsg), skipLines("TestVenueX/row_a", "plain"))},
		{name: "two NAMEs", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueY/row_a", knownMsg)),
			ledger: knownTable + "CHAOS-7\tTestVenueY\trow_a\tx\n", names: []string{"TestVenueY", "TestVenueX"}},
		{name: "one NAME twice", log: row(knownMsg), names: []string{"TestVenueX", "TestVenueX"}},
		{name: "JSON lines that are not events", log: "[1]\n\"x\"\n42\nnull\n{broken\n\n{\"Action\":\"skip\"} trailing\n" + row(knownMsg)},
		{name: "a Test that is a number", log: "{\"Action\":\"run\",\"Test\":5}\n" + row(knownMsg), names: []string{"TestVenueX", "TestOther"}},
		{name: "a Test that is true", log: row(knownMsg) + "{\"Action\":\"skip\",\"Test\":true}\n"},
		{name: "a Test that is false or null", log: "{\"Action\":\"skip\",\"Test\":false}\n{\"Action\":\"skip\",\"Test\":null}\n{\"Action\":\"skip\"}\n" + row(knownMsg)},
		{name: "an output event of a skipped test without Output", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_a\"}\n"},
		{name: "an output event of a passed test without Output", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_b\"}\n"},
		{name: "the log missing", noLog: true, names: []string{"TestVenueX", "TestVenueY"}},
		{name: "a subtest of a subtest", log: logOf(skipLines("TestVenueX/row_a/inner", knownMsg)), ledger: held("row_a/inner")},
		{name: "a row that awk reads as a number", log: logOf(skipLines("TestVenueX/1", knownMsg)), ledger: held("1.0")},
		{name: "CRLF ledger rows", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueX/row_b", knownMsg)),
			ledger: "CHAOS-7\tTestVenueX\trow_a\r\nCHAOS-7\tTestVenueX\trow_b\treason\r\n"},
		{name: "a ledger with blank lines and no last newline", log: row(knownMsg), ledger: "\n\nCHAOS-7\tTestVenueX\trow_a\tx"},
		{name: "a test name with a backslash", log: logOf(skipLines("TestVenueX/a\\b", knownMsg)), ledger: held("a\\b")},
		{name: "the parent's message does not count", log: logOf(testLines("TestVenueX", "pass", "    venueoracle.go:540: "+knownMsg+"\n"), skipLines("TestVenueX/row_a", ""))},
	}
}

// summaryCases are KNOWN lines and the summary of them.
var summaryCases = []struct{ in, want string }{
	{"", "KNOWN-DIVERGENCE skips: 0 (tickets none)\n"},
	{"KNOWN CHAOS-1 TestA/x python=1 go=2\n", "KNOWN-DIVERGENCE skips: 1 (tickets CHAOS-1)\n"},
	{"KNOWN CHAOS-9 T python=1 go=2\nKNOWN CHAOS-10 T python=1 go=2\nKNOWN CHAOS-2 T python=1 go=2\nKNOWN CHAOS-9 U python=1 go=2\n",
		"KNOWN-DIVERGENCE skips: 4 (tickets CHAOS-10 CHAOS-2 CHAOS-9)\n"},
	{"  KNOWN\tCHAOS-3 x\nKNOWNX CHAOS-4\nknown CHAOS-5\nKNOWN\r CHAOS-6\nKNOWN\nnot KNOWN CHAOS-7\nKNOWN CHAOS-1",
		"KNOWN-DIVERGENCE skips: 3 (tickets  CHAOS-1 CHAOS-3)\n"},
	{"KNOWN\n", "KNOWN-DIVERGENCE skips: 1 (tickets none)\n"},
}

func caseFiles(t *testing.T, c skipsCase) (string, string) {
	t.Helper()
	dir := t.TempDir()
	logPath, ledgerPath := filepath.Join(dir, "events.json"), filepath.Join(dir, "known_divergences.tsv")
	if !c.noLog {
		writeFile(t, logPath, c.log)
	}
	if !c.noLedger {
		ledger := c.ledger
		if ledger == "" {
			ledger = knownTable
		}
		writeFile(t, ledgerPath, ledger)
	}
	return logPath, ledgerPath
}

func caseNames(c skipsCase) []string {
	if c.names == nil {
		return []string{"TestVenueX"}
	}
	return c.names
}

type result struct {
	stdout, stderr string
	rc             int
}

func goRun(stdin string, args ...string) result {
	var out, errb bytes.Buffer
	rc := venueplan.Run(args, strings.NewReader(stdin), &out, &errb)
	return result{out.String(), errb.String(), rc}
}

// shellFunctions writes a bash script of the named functions of ci/check_go.sh, under its set -euo pipefail, that runs
// its arguments as a command.
func shellFunctions(t *testing.T, names ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "check_go.sh"))
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	script := "set -euo pipefail\n"
	for _, name := range names {
		start := strings.Index(src, "\n"+name+"() {\n")
		if start < 0 {
			t.Fatalf("ci/check_go.sh has no function %s", name)
		}
		end := strings.Index(src[start:], "\n}\n")
		if end < 0 {
			t.Fatalf("ci/check_go.sh: the function %s has no end", name)
		}
		script += src[start+1 : start+end+3]
	}
	path := filepath.Join(t.TempDir(), "functions.sh")
	writeFile(t, path, script+"\"$@\"\n")
	return path
}

// shellRun runs the script with bash; its stderr is returned without jq's own error lines, which the Go judge does not
// print.
func shellRun(t *testing.T, script, stdin string, args ...string) result {
	t.Helper()
	cmd := exec.Command("bash", append([]string{script}, args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	rc := 0
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("bash %s: %v", script, err)
		}
		rc = exit.ExitCode()
	}
	var kept []string
	for _, l := range strings.SplitAfter(errb.String(), "\n") {
		if !strings.HasPrefix(l, "jq: ") {
			kept = append(kept, l)
		}
	}
	return result{out.String(), strings.Join(kept, ""), rc}
}

// The Go judge prints what venue_oracle_skips and venue_oracle_known_summary of ci/check_go.sh print, run here with bash
// and jq on one table: the same stdout, stderr (less jq's own error lines) and exit code.
func TestSkipsMatchTheShellFunctions(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("jq"); err != nil {
		if os.Getenv("GITHUB_ACTIONS") == "true" {
			t.Fatalf("jq is not on PATH (%v): CI runs this cell, it never skips it", err)
		}
		t.Skip("jq is not on PATH: this cell runs venue_oracle_skips of ci/check_go.sh, which needs jq")
	}
	script := shellFunctions(t, "venue_oracle_skips", "venue_oracle_known_summary")
	passed, refused, unread := 0, 0, 0
	for _, c := range skipsCases() {
		logPath, ledgerPath := caseFiles(t, c)
		got := goRun("", append([]string{"skips", "--json", logPath, "--ledger", ledgerPath}, caseNames(c)...)...)
		want := shellRun(t, script, "", append([]string{"venue_oracle_skips", logPath, ledgerPath}, caseNames(c)...)...)
		if got != want {
			t.Errorf("%s: venueplan skips gave\n%+v\nvenue_oracle_skips gave\n%+v", c.name, got, want)
		}
		if strings.Contains(want.stdout, "KNOWN ") {
			passed++
		}
		if want.rc == 1 {
			refused++
		}
		if strings.Contains(want.stderr, ": cannot read the skips of ") {
			unread++
		}
		if gotSum, wantSum := goRun(got.stdout, "known-summary"), shellRun(t, script, want.stdout, "venue_oracle_known_summary"); gotSum != wantSum {
			t.Errorf("%s: venueplan known-summary gave %+v, venue_oracle_known_summary %+v", c.name, gotSum, wantSum)
		}
	}
	for _, c := range summaryCases {
		if got, want := goRun(c.in, "known-summary"), shellRun(t, script, c.in, "venue_oracle_known_summary"); got != want {
			t.Errorf("summary of %q: venueplan known-summary gave %+v, venue_oracle_known_summary %+v", c.in, got, want)
		}
	}
	if passed < 10 || refused < 15 || unread < 4 {
		t.Errorf("the table passed %d, refused %d and could not read %d cases: the shell functions did not judge it", passed, refused, unread)
	}
}

// Each skip is judged by its message and the ledger; the lines are the shell function's, without their newlines.
func TestSkipsJudgeEachSkipOfTheNamedTests(t *testing.T) {
	t.Parallel()
	row := func(message string) string { return logOf(skipLines("TestVenueX/row_a", message)) }
	noAnswers := "ERROR: venue oracle TestVenueX/row_a reported a KNOWN-DIVERGENCE %s skip without python=<answer> go=<answer>: no proof that both planes ran"
	notHeld := "ERROR: venue oracle TestVenueX/row_a reported a KNOWN-DIVERGENCE CHAOS-%s skip that the ledger LEDGER does not hold (ticket, test, row)"
	for _, c := range []struct {
		name, log, ledger, known, refusals string
	}{
		{name: "a ledger known divergence", log: row(knownMsg), known: "KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401"},
		{name: "a plain skip", log: row("the stub is not configured"),
			refusals: "ERROR: venue oracle TestVenueX/row_a reported SKIP without a KNOWN-DIVERGENCE CHAOS-<n> message -- a discovered venue oracle test must never skip under this verb; no real comparison ran"},
		{name: "no answers", log: row("KNOWN-DIVERGENCE CHAOS-7: none"), refusals: strings.Replace(noAnswers, "%s", "CHAOS-7", 1)},
		{name: "a ticket not held", log: row("KNOWN-DIVERGENCE CHAOS-8 python=1 go=2"), refusals: strings.Replace(notHeld, "%s", "8", 1)},
		{name: "a # row", log: row(knownMsg), ledger: "#CHAOS-7\tTestVenueX\trow_a\tx\n", refusals: strings.Replace(notHeld, "%s", "7", 1)},
		{name: "no ticket: the read moves python= left", log: row("KNOWN-DIVERGENCE CHAOS-x python=1 go=2"), refusals: strings.Replace(noAnswers, "%s", "1", 1)},
		{name: "a word character after the ticket", log: row("KNOWN-DIVERGENCE CHAOS-7é python=3 go=2"), refusals: strings.Replace(noAnswers, "%s", "3", 1)},
		{name: "a dash after the ticket", log: row("KNOWN-DIVERGENCE CHAOS-7-b python=3 go=2"), known: "KNOWN CHAOS-7 TestVenueX/row_a python=3 go=2"},
		{name: "a tab in an answer", log: row("KNOWN-DIVERGENCE CHAOS-7 python=4\t04 go=401"), known: "KNOWN CHAOS-7 TestVenueX/row_a python=4\\t04 go=401"},
		{name: "the top test and an empty ledger row", log: logOf(skipLines("TestVenueX", knownMsg)), ledger: "CHAOS-7\tTestVenueX\t\tx\n",
			refusals: "ERROR: venue oracle TestVenueX reported a KNOWN-DIVERGENCE CHAOS-7 skip that the ledger LEDGER does not hold (ticket, test, row)"},
		{name: "a numeric row", log: logOf(skipLines("TestVenueX/1", knownMsg)), ledger: "CHAOS-7\tTestVenueX\t1.0\tx\n", known: "KNOWN CHAOS-7 TestVenueX/1 python=404 go=401"},
		{name: "the ledger missing", log: row(knownMsg), ledger: "-",
			refusals: "ERROR: venue oracle TestVenueX/row_a reported a KNOWN-DIVERGENCE CHAOS-7 skip, but the ledger LEDGER is missing or unreadable"},
		{name: "a Test that is not a string", log: "{\"Test\":[1]}\n" + row(knownMsg), refusals: "ERROR: venue oracle TestVenueX: cannot read the skips of LOG"},
	} {
		logPath, ledgerPath := caseFiles(t, skipsCase{log: c.log, ledger: c.ledger, noLedger: c.ledger == "-"})
		known, refusals := venueplan.Skips(logPath, ledgerPath, []string{"TestVenueX"})
		want := strings.NewReplacer("LEDGER", ledgerPath, "LOG", logPath).Replace(c.refusals)
		if strings.Join(known, "\n") != c.known || strings.Join(refusals, "\n") != want {
			t.Errorf("%s: known %q, refusals %q; want %q and %q", c.name, known, refusals, c.known, want)
		}
	}
}

// A planted KNOWN-DIVERGENCE ledger row is what lets the skip it names pass: without it, commented out, or under another
// ticket, test or row, the same skip is refused.
func TestSkipsPassAPlantedKnownDivergenceRowOnly(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "events.json")
	writeFile(t, logPath, logOf(skipLines("TestVenueP/planted_row", "KNOWN-DIVERGENCE CHAOS-1 python=404 go=401: a planted divergence")))
	for _, c := range []struct {
		name, plant string
		pass        bool
	}{
		{name: "planted", plant: "CHAOS-1\tTestVenueP\tplanted_row\tthe planted reason\n", pass: true},
		{name: "not planted"},
		{name: "commented out", plant: "#CHAOS-1\tTestVenueP\tplanted_row\tthe planted reason\n"},
		{name: "another ticket", plant: "CHAOS-2\tTestVenueP\tplanted_row\tthe planted reason\n"},
		{name: "another test", plant: "CHAOS-1\tTestVenueQ\tplanted_row\tthe planted reason\n"},
		{name: "another row", plant: "CHAOS-1\tTestVenueP\tother_row\tthe planted reason\n"},
	} {
		ledger := filepath.Join(dir, strings.ReplaceAll(c.name, " ", "_")+".tsv")
		writeFile(t, ledger, knownTable+c.plant)
		got := goRun("", "skips", "--json", logPath, "--ledger", ledger, "TestVenueP")
		summary := goRun(got.stdout, "known-summary")
		want, wantSummary := result{"KNOWN CHAOS-1 TestVenueP/planted_row python=404 go=401\n", "", 0}, "KNOWN-DIVERGENCE skips: 1 (tickets CHAOS-1)\n"
		if !c.pass {
			want = result{"", "ERROR: venue oracle TestVenueP/planted_row reported a KNOWN-DIVERGENCE CHAOS-1 skip that the ledger " + ledger + " does not hold (ticket, test, row)\n", 1}
			wantSummary = "KNOWN-DIVERGENCE skips: 0 (tickets none)\n"
		}
		if got != want || summary != (result{wantSummary, "", 0}) {
			t.Errorf("%s: skips %+v, summary %+v; want %+v and %q", c.name, got, summary, want, wantSummary)
		}
	}
}

// The summary counts the lines whose first awk field is KNOWN and lists their second fields sorted once.
func TestKnownSummaryCountsTheTicketsSortedOnce(t *testing.T) {
	t.Parallel()
	for _, c := range summaryCases {
		if got := venueplan.KnownSummary(c.in) + "\n"; got != c.want {
			t.Errorf("summary of %q: %q, want %q", c.in, got, c.want)
		}
	}
}
