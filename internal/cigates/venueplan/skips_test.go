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
	knownMsg    = "KNOWN-DIVERGENCE CHAOS-7 python=404 go=401: CHAOS-7, rule 1: x"
	knownTable  = "# ticket\ttest\trow\treason\nCHAOS-7\tTestVenueX\trow_a\ta stricter answer\n"
	bom         = "\xef\xbb\xbf"
	skipEvent   = `{"Action":"skip"`
	outputEvent = `{"Action":"output"`
	noneKnown   = "KNOWN-DIVERGENCE skips: 0 (tickets none)\n"
	oneKnown    = "KNOWN-DIVERGENCE skips: 1 (tickets CHAOS-7)\n"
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
	want     result
	summary  string
}

// skipsCases is the golden table of the skips judge: the ledger is knownTable unless the case sets one, and the NAME is
// TestVenueX unless it sets names. want is the written stdout, stderr (LOG and LEDGER for the two paths) and exit code
// of the judge, summary the known-summary line of that stdout.
func skipsCases() []skipsCase {
	held := func(rows ...string) string {
		out := knownTable
		for _, r := range rows {
			out += "CHAOS-7\tTestVenueX\t" + r + "\ta reason\n"
		}
		return out
	}
	row := func(message string) string { return logOf(skipLines("TestVenueX/row_a", message)) }
	noMessage := func(test string) string {
		return "ERROR: venue oracle " + test + " reported SKIP without a KNOWN-DIVERGENCE CHAOS-<n> message -- a discovered venue oracle test must never skip under this verb; no real comparison ran\n"
	}
	noAnswers := func(test, ticket string) string {
		return "ERROR: venue oracle " + test + " reported a KNOWN-DIVERGENCE " + ticket + " skip without python=<answer> go=<answer>: no proof that both planes ran\n"
	}
	notHeld := func(test, ticket string) string {
		return "ERROR: venue oracle " + test + " reported a KNOWN-DIVERGENCE " + ticket + " skip that the ledger LEDGER does not hold (ticket, test, row)\n"
	}
	ledgerGone := func(test, ticket string) string {
		return "ERROR: venue oracle " + test + " reported a KNOWN-DIVERGENCE " + ticket + " skip, but the ledger LEDGER is missing or unreadable\n"
	}
	unread := func(name string) string {
		return "ERROR: venue oracle " + name + ": cannot read the skips of LOG\n"
	}
	return []skipsCase{
		{name: "no skip", log: logOf(testLines("TestVenueX/row_a", "pass", "--- PASS\n"), testLines("TestVenueX", "pass")),
			want: result{"", "", 0}, summary: noneKnown},
		{name: "a skip with no message", log: row(""),
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "a plain skip", log: row("the stub is not configured"),
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "a ledger known divergence", log: row(knownMsg),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "no python= and go=", log: row("KNOWN-DIVERGENCE CHAOS-7: no answers"),
			want: result{"", noAnswers("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "python= only", log: row("KNOWN-DIVERGENCE CHAOS-7 python=404: one answer"),
			want: result{"", noAnswers("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "go= only", log: row("KNOWN-DIVERGENCE CHAOS-7 go=401: one answer"),
			want: result{"", noAnswers("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "the ledger missing", log: row(knownMsg), noLedger: true,
			want: result{"", ledgerGone("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "the ledger missing, no known divergence", log: row("the stub is not configured"), noLedger: true,
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "a ticket the ledger does not hold", log: row("KNOWN-DIVERGENCE CHAOS-8 python=404 go=401: other"),
			want: result{"", notHeld("TestVenueX/row_a", "CHAOS-8"), 1}, summary: noneKnown},
		{name: "a row the ledger does not hold", log: row(knownMsg), ledger: strings.Replace(knownTable, "\trow_a\t", "\trow_b\t", 1),
			want: result{"", notHeld("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "a # row", log: row(knownMsg), ledger: "#CHAOS-7\tTestVenueX\trow_a\tx\n",
			want: result{"", notHeld("TestVenueX/row_a", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "the top test and an empty row", log: logOf(skipLines("TestVenueX", knownMsg)), ledger: "CHAOS-7\tTestVenueX\t\tx\n",
			want: result{"", notHeld("TestVenueX", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "the top test", log: logOf(skipLines("TestVenueX", knownMsg)),
			want: result{"", notHeld("TestVenueX", "CHAOS-7"), 1}, summary: noneKnown},
		{name: "two skips of one test", log: logOf(skipLines("TestVenueX/row_b", knownMsg), skipLines("TestVenueX/row_a", knownMsg)),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", notHeld("TestVenueX/row_b", "CHAOS-7"), 1}, summary: oneKnown},
		{name: "one skip twice", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueX/row_a", knownMsg)),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "the first message line", log: logOf(testLines("TestVenueX/row_a", "skip",
			"    venueoracle.go:540: KNOWN-DIVERGENCE CHAOS-8 python=1 go=2\n", "    venueoracle.go:541: "+knownMsg+"\n")),
			want: result{"", notHeld("TestVenueX/row_a", "CHAOS-8"), 1}, summary: noneKnown},
		{name: "message lines that do not match", log: logOf(testLines("TestVenueX/row_a", "skip",
			"venueoracle.go:540: "+knownMsg+"\n", "    venueoracle.go: "+knownMsg+"\n", "    venueoracle.go:540:  "+knownMsg+"\n",
			"    x\n    venueoracle.go:540: "+knownMsg+"\n", "    venueoracle.go:540: KNOWN-DIVERGENCE\n")),
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "the word boundary after the ticket", log: logOf(
			skipLines("TestVenueX/row_a", "KNOWN-DIVERGENCE CHAOS-7é python=1 go=2"),
			skipLines("TestVenueX/row_b", "KNOWN-DIVERGENCE CHAOS-7_x python=1 go=2"),
			skipLines("TestVenueX/row_c", "KNOWN-DIVERGENCE CHAOS-7x python=1 go=2"),
			skipLines("TestVenueX/row_d", "KNOWN-DIVERGENCE CHAOS-7-x python=1 go=2"),
			skipLines("TestVenueX/row_e", "KNOWN-DIVERGENCE CHAOS-7,python=1 go=2"),
			testLines("TestVenueX/row_f", "skip", "    venueoracle.go:540: KNOWN-DIVERGENCE CHAOS-7")),
			ledger: held("row_b", "row_c", "row_d", "row_e", "row_f"),
			want:   result{"KNOWN CHAOS-7 TestVenueX/row_d python=1 go=2\n", noAnswers("TestVenueX/row_a", "1") + noAnswers("TestVenueX/row_b", "1") + noAnswers("TestVenueX/row_c", "1") + noAnswers("TestVenueX/row_e", "CHAOS-7") + noAnswers("TestVenueX/row_f", "CHAOS-7"), 1}, summary: oneKnown},
		{name: "a message with no ticket", log: row("KNOWN-DIVERGENCE CHAOS-x python=1 go=2"),
			want: result{"", noAnswers("TestVenueX/row_a", "1"), 1}, summary: noneKnown},
		{name: "the answer characters", log: logOf(
			skipLines("TestVenueX/row_a", "KNOWN-DIVERGENCE CHAOS-7 python=40:4 go=a,b;c=d: x"),
			skipLines("TestVenueX/row_b", "KNOWN-DIVERGENCE CHAOS-7 python=4\t04 go=401\r tail"),
			skipLines("TestVenueX/row_c", "KNOWN-DIVERGENCE CHAOS-7 python=1: the reason, go=2"),
			skipLines("TestVenueX/row_d", "KNOWN-DIVERGENCE CHAOS-7 xpython=1 go=2"),
			skipLines("TestVenueX/row_e", "KNOWN-DIVERGENCE CHAOS-7 python=: python=ü go=\\x")),
			ledger: held("row_b", "row_c", "row_d", "row_e"),
			want:   result{"KNOWN CHAOS-7 TestVenueX/row_a python=40 go=a,b;c=d\nKNOWN CHAOS-7 TestVenueX/row_b python=4\\t04 go=401\\r\nKNOWN CHAOS-7 TestVenueX/row_c python=1 go=2\nKNOWN CHAOS-7 TestVenueX/row_e python=ü go=\\\\x\n", noAnswers("TestVenueX/row_d", "CHAOS-7"), 1}, summary: "KNOWN-DIVERGENCE skips: 4 (tickets CHAOS-7)\n"},
		{name: "a NAME prefix that is not a subtest", log: logOf(skipLines("TestVenueXY/row_a", knownMsg), skipLines("TestVenueX/row_a", "plain")),
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "two NAMEs", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueY/row_a", knownMsg)),
			ledger: knownTable + "CHAOS-7\tTestVenueY\trow_a\tx\n", names: []string{"TestVenueY", "TestVenueX"},
			want: result{"KNOWN CHAOS-7 TestVenueY/row_a python=404 go=401\nKNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: "KNOWN-DIVERGENCE skips: 2 (tickets CHAOS-7)\n"},
		{name: "one NAME twice", log: row(knownMsg), names: []string{"TestVenueX", "TestVenueX"},
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\nKNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: "KNOWN-DIVERGENCE skips: 2 (tickets CHAOS-7)\n"},
		{name: "JSON lines that are not events", log: "[1]\n\"x\"\n42\nnull\n{broken\n\n{\"Action\":\"skip\"} trailing\n" + row(knownMsg),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "a Test that is a number", log: "{\"Action\":\"run\",\"Test\":5}\n" + row(knownMsg), names: []string{"TestVenueX", "TestOther"},
			want: result{"", unread("TestVenueX") + unread("TestOther"), 1}, summary: noneKnown},
		{name: "a Test that is true", log: row(knownMsg) + "{\"Action\":\"skip\",\"Test\":true}\n",
			want: result{"", unread("TestVenueX"), 1}, summary: noneKnown},
		{name: "a Test that is false or null", log: "{\"Action\":\"skip\",\"Test\":false}\n{\"Action\":\"skip\",\"Test\":null}\n{\"Action\":\"skip\"}\n" + row(knownMsg),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "an output event of a skipped test without Output", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_a\"}\n",
			want: result{"", unread("TestVenueX"), 1}, summary: noneKnown},
		{name: "an output event of a passed test without Output", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_b\"}\n",
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "the log missing", noLog: true, names: []string{"TestVenueX", "TestVenueY"},
			want: result{"", unread("TestVenueX") + unread("TestVenueY"), 1}, summary: noneKnown},
		{name: "a subtest of a subtest", log: logOf(skipLines("TestVenueX/row_a/inner", knownMsg)), ledger: held("row_a/inner"),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a/inner python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "a row that awk reads as a number", log: logOf(skipLines("TestVenueX/1", knownMsg)), ledger: held("1.0"),
			want: result{"KNOWN CHAOS-7 TestVenueX/1 python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "CRLF ledger rows", log: logOf(skipLines("TestVenueX/row_a", knownMsg), skipLines("TestVenueX/row_b", knownMsg)),
			ledger: "CHAOS-7\tTestVenueX\trow_a\r\nCHAOS-7\tTestVenueX\trow_b\treason\r\n",
			want:   result{"KNOWN CHAOS-7 TestVenueX/row_b python=404 go=401\n", notHeld("TestVenueX/row_a", "CHAOS-7"), 1}, summary: oneKnown},
		{name: "a ledger with blank lines and no last newline", log: row(knownMsg), ledger: "\n\nCHAOS-7\tTestVenueX\trow_a\tx",
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "a test name with a backslash", log: logOf(skipLines("TestVenueX/a\\b", knownMsg)), ledger: held("a\\b"),
			want: result{"KNOWN CHAOS-7 TestVenueX/a\\\\b python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "the parent's message does not count", log: logOf(testLines("TestVenueX", "pass", "    venueoracle.go:540: "+knownMsg+"\n"), skipLines("TestVenueX/row_a", "")),
			want: result{"", noMessage("TestVenueX/row_a"), 1}, summary: noneKnown},
		{name: "a BOM before an event", log: strings.NewReplacer(skipEvent, bom+skipEvent, outputEvent, bom+" "+outputEvent).Replace(row(knownMsg)),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401\n", "", 0}, summary: oneKnown},
		{name: "a BOM that does not lead the line, and two BOMs", log: strings.Replace(row(knownMsg), skipEvent, " "+bom+skipEvent, 1) +
			strings.Replace(logOf(skipLines("TestVenueX/row_b", "plain")), skipEvent, bom+bom+skipEvent, 1),
			want: result{"", "", 0}, summary: noneKnown},
		{name: "a NaN Test", log: "{\"Action\":\"run\",\"Test\":NaN}\n" + row(knownMsg),
			want: result{"", unread("TestVenueX"), 1}, summary: noneKnown},
		{name: "an Infinity Test", log: "{\"Action\":\"run\",\"Test\":-Infinity}\n" + row(knownMsg),
			want: result{"", unread("TestVenueX"), 1}, summary: noneKnown},
		{name: "a NaN Output of the skipped test", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_a\",\"Output\":nan}\n",
			want: result{"", unread("TestVenueX"), 1}, summary: noneKnown},
		{name: "NaN and Infinity inside strings", log: row("KNOWN-DIVERGENCE CHAOS-7 python=NaN go=Infinity: x"),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=NaN go=Infinity\n", "", 0}, summary: oneKnown},
		{name: "a NUL in an answer", log: row("KNOWN-DIVERGENCE CHAOS-7 python=4\x000 go=401: x"),
			want: result{"KNOWN CHAOS-7 TestVenueX/row_a python=4\\00 go=401\n", "", 0}, summary: oneKnown},
		{name: "a NUL in a test name", log: logOf(skipLines("TestVenueX/a\x00b", knownMsg)), ledger: held("a\x00b"),
			want: result{"KNOWN CHAOS-7 TestVenueX/a\\0b python=404 go=401\n", "", 0}, summary: oneKnown},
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

// cellVerbEnv set to 1 makes this test binary the venueplan program, the venueplan_bin of the cut shell functions.
const cellVerbEnv = "VENUEPLAN_CELL_VERB"

func TestMain(m *testing.M) {
	if os.Getenv(cellVerbEnv) == "1" {
		os.Exit(venueplan.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

// shellFunctions writes a bash script, under the set -euo pipefail of ci/check_go.sh, of its venueplan_bin with
// VENUEPLAN_BIN set to this test binary and of the named functions, that runs its arguments as a command.
func shellFunctions(t *testing.T, names ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "check_go.sh"))
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	script := "set -euo pipefail\n"
	starts := []string{"VENUEPLAN_BIN=\"\"\nvenueplan_bin() {\n"}
	for _, name := range names {
		starts = append(starts, name+"() {\n")
	}
	for _, start := range starts {
		i := strings.Index(src, "\n"+start)
		if i < 0 {
			t.Fatalf("ci/check_go.sh has no %q", start)
		}
		end := strings.Index(src[i:], "\n}\n")
		if end < 0 {
			t.Fatalf("ci/check_go.sh: %q has no end", start)
		}
		script += src[i+1 : i+end+3]
	}
	path := filepath.Join(t.TempDir(), "functions.sh")
	writeFile(t, path, script+"VENUEPLAN_BIN=\"${CELL_VENUEPLAN}\"\n\"$@\"\n")
	return path
}

// shellRun runs the script with bash, this test binary as its venueplan program.
func shellRun(t *testing.T, script, stdin string, args ...string) result {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", append([]string{script}, args...)...)
	cmd.Env = append(os.Environ(), cellVerbEnv+"=1", "CELL_VENUEPLAN="+self)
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
	return result{out.String(), errb.String(), rc}
}

// The written rows of skipsCases and summaryCases are what the Go judge and venue_oracle_skips and
// venue_oracle_known_summary of ci/check_go.sh (cut from it and run with bash, on venueplan_bin) print: stdout, stderr
// and exit code.
func TestSkipsMatchTheShellFunctions(t *testing.T) {
	t.Parallel()
	script := shellFunctions(t, "venue_oracle_skips", "venue_oracle_known_summary")
	passed, refused, unread := 0, 0, 0
	for _, c := range skipsCases() {
		logPath, ledgerPath := caseFiles(t, c)
		want := c.want
		want.stderr = strings.NewReplacer("LEDGER", ledgerPath, "LOG", logPath).Replace(want.stderr)
		for by, got := range map[string]result{
			"venueplan skips":    goRun("", append([]string{"skips", "--json", logPath, "--ledger", ledgerPath}, caseNames(c)...)...),
			"venue_oracle_skips": shellRun(t, script, "", append([]string{"venue_oracle_skips", logPath, ledgerPath}, caseNames(c)...)...),
		} {
			if got != want {
				t.Errorf("%s: %s gave\n%+v\nwant\n%+v", c.name, by, got, want)
			}
		}
		for by, got := range map[string]result{
			"venueplan known-summary":    goRun(want.stdout, "known-summary"),
			"venue_oracle_known_summary": shellRun(t, script, want.stdout, "venue_oracle_known_summary"),
		} {
			if got != (result{c.summary, "", 0}) {
				t.Errorf("%s: %s gave %+v, want %q", c.name, by, got, c.summary)
			}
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
	}
	for _, c := range summaryCases {
		for by, got := range map[string]result{
			"venueplan known-summary":    goRun(c.in, "known-summary"),
			"venue_oracle_known_summary": shellRun(t, script, c.in, "venue_oracle_known_summary"),
		} {
			if got != (result{c.want, "", 0}) {
				t.Errorf("summary of %q: %s gave %+v, want %q", c.in, by, got, c.want)
			}
		}
	}
	if passed < 10 || refused < 15 || unread < 4 {
		t.Errorf("the table passes %d, refuses %d and cannot read %d cases: it no longer covers the judge", passed, refused, unread)
	}
}

// Each skip is judged by its message and the ledger; the lines are the shell function's, without their newlines.
func TestSkipsJudgeEachSkipOfTheNamedTests(t *testing.T) {
	t.Parallel()
	row := func(message string) string { return logOf(skipLines("TestVenueX/row_a", message)) }
	noAnswers := "ERROR: venue oracle TestVenueX/row_a reported a KNOWN-DIVERGENCE %s skip without python=<answer> go=<answer>: no proof that both planes ran"
	notHeld := "ERROR: venue oracle TestVenueX/row_a reported a KNOWN-DIVERGENCE CHAOS-%s skip that the ledger LEDGER does not hold (ticket, test, row)"
	unread := "ERROR: venue oracle TestVenueX: cannot read the skips of LOG"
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
		{name: "a Test that is not a string", log: "{\"Test\":[1]}\n" + row(knownMsg), refusals: unread},
		{name: "a BOM before each event", log: bom + strings.ReplaceAll(row(knownMsg), "\n{", "\n"+bom+"{"), known: "KNOWN CHAOS-7 TestVenueX/row_a python=404 go=401"},
		{name: "a NaN Test", log: "{\"Test\":NaN}\n" + row(knownMsg), refusals: unread},
		{name: "a NaN Output of the skipped test", log: row(knownMsg) + "{\"Action\":\"output\",\"Test\":\"TestVenueX/row_a\",\"Output\":NaN}\n", refusals: unread},
		{name: "an Infinity in another test's event", log: "{\"Action\":\"output\",\"Test\":\"TestOther\",\"Output\":Infinity}\n" + row(knownMsg), refusals: unread},
		{name: "a lone surrogate in a Test", log: strings.ReplaceAll(row(knownMsg), "row_a", `r\ud800w`),
			refusals: "ERROR: venue oracle TestVenueX/r\ufffdw reported a KNOWN-DIVERGENCE CHAOS-7 skip that the ledger LEDGER does not hold (ticket, test, row)"},
		{name: "a NUL in an answer", log: row("KNOWN-DIVERGENCE CHAOS-7 python=4\x000 go=401: x"), known: "KNOWN CHAOS-7 TestVenueX/row_a python=4\\00 go=401"},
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
