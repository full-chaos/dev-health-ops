package venueplan_test

import (
	"bytes"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/full-chaos/dev-health-ops/internal/cigates/venueplan"
)

func rows(pairs ...string) []venueplan.Row {
	var out []venueplan.Row
	for _, p := range pairs {
		pkg, test, _ := strings.Cut(p, " ")
		out = append(out, venueplan.Row{Pkg: pkg, Test: test})
	}
	return out
}

func planText(t *testing.T, p venueplan.Plan) string {
	t.Helper()
	var b bytes.Buffer
	if err := p.WritePlan(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func sliceText(t *testing.T, p venueplan.Plan, leg int) string {
	t.Helper()
	var b bytes.Buffer
	if err := p.WriteSlice(&b, leg); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Ties fall to the package, then the test (both ascending), and an equally light leg to the lowest index; the output
// keeps the input order.
func TestAssignTiesByPackageThenTestThenLowestLeg(t *testing.T) {
	t.Parallel()
	got := planText(t, venueplan.Assign(rows("internal/b TestB1", "internal/a TestA2", "internal/a TestA1"), nil, 2))
	want := "internal/b\tTestB1\t1\t60\ninternal/a\tTestA2\t2\t60\ninternal/a\tTestA1\t1\t60\n#leg\t1\t2\t120\n#leg\t2\t1\t60\n"
	if got != want {
		t.Fatalf("plan:\n%s\nwant:\n%s", got, want)
	}
}

// With every weight equal the assignment is the old round robin over the sorted rows: leg K holds every COUNT-th row from
// K-1, and the legs partition the rows.
func TestSliceWithEqualWeightsIsEveryCountthRow(t *testing.T) {
	t.Parallel()
	all := rows("internal/a TestA1", "internal/a TestA2", "internal/a TestA3", "internal/a TestA4", "internal/a TestA5",
		"internal/b TestB1", "internal/b TestB2", "internal/b TestB3", "internal/c TestC1", "internal/c TestC2")
	p := venueplan.Assign(all, venueplan.Weights{}, 4)
	var union strings.Builder
	for leg := 1; leg <= 4; leg++ {
		var want strings.Builder
		for i := leg - 1; i < len(all); i += 4 {
			fmt.Fprintf(&want, "%s\t%s\n", all[i].Pkg, all[i].Test)
		}
		got := sliceText(t, p, leg)
		if got != want.String() {
			t.Errorf("leg %d:\n%s\nwant:\n%s", leg, got, want.String())
		}
		union.WriteString(got)
	}
	lines := strings.Split(strings.TrimSuffix(union.String(), "\n"), "\n")
	sort.Strings(lines)
	var wantAll []string
	for _, r := range all {
		wantAll = append(wantAll, r.Pkg+"\t"+r.Test)
	}
	if !reflect.DeepEqual(lines, wantAll) {
		t.Errorf("the legs do not partition the rows: %v", lines)
	}
	if got := sliceText(t, venueplan.Assign(all, nil, 1), 1); strings.Count(got, "\n") != len(all) {
		t.Errorf("one leg of one is not every row: %q", got)
	}
}

func TestTheHeaviestRowGetsALegToItself(t *testing.T) {
	t.Parallel()
	w := venueplan.ParseWeights("internal/a\tTestA1\t500\ninternal/a\tTestA2\t100\ninternal/a\tTestA3\t100\ninternal/a\tTestA4\t100\n")
	got := planText(t, venueplan.Assign(rows("internal/a TestA1", "internal/a TestA2", "internal/a TestA3", "internal/a TestA4"), w, 2))
	want := "internal/a\tTestA1\t1\t500\ninternal/a\tTestA2\t2\t100\ninternal/a\tTestA3\t2\t100\ninternal/a\tTestA4\t2\t100\n#leg\t1\t1\t500\n#leg\t2\t3\t300\n"
	if got != want {
		t.Fatalf("plan:\n%s\nwant:\n%s", got, want)
	}
}

// Weights balance the legs and never drop or add a row: the plan is deterministic, partitions the rows, ignores a weight
// for a row it does not plan, and keeps the heaviest leg within the longest-processing-time bound.
func TestWeightsBalanceTheLegsAndNeverDropARow(t *testing.T) {
	t.Parallel()
	all := rows("internal/a TestA1", "internal/a TestA2", "internal/a TestA3", "internal/a TestA4", "internal/a TestA5",
		"internal/b TestB1", "internal/b TestB2", "internal/b TestB3", "internal/c TestC1", "internal/c TestC2")
	w := venueplan.ParseWeights("# weights\ninternal/a\tTestA1\t500\ninternal/a\tTestA2\t20\ninternal/a\tTestA3\t20\ninternal/b\tTestB1\t300\ninternal/c\tTestC1\t10\ninternal/nowhere\tTestGone\t9999\n")
	p := venueplan.Assign(all, w, 3)
	if planText(t, p) != planText(t, venueplan.Assign(all, w, 3)) {
		t.Fatal("the plan is not deterministic")
	}
	total, heavyRow, held := 0.0, 0.0, 0
	for i := range all {
		total += p.Weight[i]
		heavyRow = max(heavyRow, p.Weight[i])
		if p.Leg[i] < 1 || p.Leg[i] > 3 {
			t.Fatalf("row %v is on leg %d", all[i], p.Leg[i])
		}
	}
	legTotal, legMax := 0.0, 0.0
	for s := 1; s <= 3; s++ {
		held += p.Size[s]
		legTotal += p.Load[s]
		legMax = max(legMax, p.Load[s])
	}
	if held != len(all) || legTotal != total || legMax > total/3+heavyRow {
		t.Errorf("legs hold %d of %d rows and %.0fs of %.0fs, heaviest %.0fs, one row weighs up to %.0fs", held, len(all), legTotal, total, legMax, heavyRow)
	}
}

// Seconds are read as awk reads a number, a blank or # line is skipped, a later row wins, and the plan prints whole
// seconds (truncated).
func TestWeightsParseLikeTheAwkPlanner(t *testing.T) {
	t.Parallel()
	w := venueplan.ParseWeights("# header\n  # indented comment\n\n\t\ninternal/a\tTestA1\t30s\ninternal/a\tTestA2\t12.7\tunmeasured\ninternal/a\tTestA3\nnot-a-number-row\tTestA4\tabc\ninternal/a\tTestA1\t45\n   \ninternal/a\tTestA5\t1e2")
	want := venueplan.Weights{}
	want[venueplan.Row{Pkg: "internal/a", Test: "TestA1"}] = 45
	want[venueplan.Row{Pkg: "internal/a", Test: "TestA2"}] = 12.7
	want[venueplan.Row{Pkg: "internal/a", Test: "TestA3"}] = 0
	want[venueplan.Row{Pkg: "not-a-number-row", Test: "TestA4"}] = 0
	want[venueplan.Row{Pkg: "internal/a", Test: "TestA5"}] = 100
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("weights %v, want %v", w, want)
	}
	got := planText(t, venueplan.Assign(rows("internal/a TestA1", "internal/a TestA2", "internal/a TestA3", "internal/a TestA5", "internal/a TestA6"), w, 2))
	wantPlan := "internal/a\tTestA1\t2\t45\ninternal/a\tTestA2\t1\t12\ninternal/a\tTestA3\t2\t0\ninternal/a\tTestA5\t1\t100\ninternal/a\tTestA6\t2\t60\n#leg\t1\t2\t112\n#leg\t2\t3\t105\n"
	if got != wantPlan {
		t.Fatalf("plan:\n%s\nwant:\n%s", got, wantPlan)
	}
}

// A weights directory is its *.tsv files in name order (a later file wins), dot files and other names aside; a single
// file is read too.
func TestWeightsDirectoryReadsTsvFilesInNameOrder(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "b.tsv"), "internal/a\tTestA1\t20\n")
	writeFile(t, filepath.Join(dir, "a.tsv"), "internal/a\tTestA1\t10\ninternal/a\tTestA2\t5\n")
	writeFile(t, filepath.Join(dir, ".hidden.tsv"), "internal/a\tTestA2\t999\n")
	writeFile(t, filepath.Join(dir, "README.md"), "internal/a\tTestA2\t777\n")
	w, warnings := venueplan.ReadWeights(dir)
	want := venueplan.Weights{{Pkg: "internal/a", Test: "TestA1"}: 20, {Pkg: "internal/a", Test: "TestA2"}: 5}
	if len(warnings) != 0 || !reflect.DeepEqual(w, want) {
		t.Fatalf("weights %v warnings %v, want %v", w, warnings, want)
	}
	w, warnings = venueplan.ReadWeights(filepath.Join(dir, "a.tsv"))
	if len(warnings) != 0 || w[venueplan.Row{Pkg: "internal/a", Test: "TestA1"}] != 10 {
		t.Fatalf("single file: weights %v warnings %v", w, warnings)
	}
}

// A weights path that cannot be read warns and plans every row at the default: balance is lost, never a row.
func TestUnreadableWeightsWarnAndPlanAtTheDefault(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "nowhere")
	empty := t.TempDir()
	for _, c := range []struct{ path, warning string }{
		{missing, "venue-oracles: weights not found: " + missing},
		{empty, "venue-oracles: no *.tsv weight files in " + empty},
	} {
		w, warnings := venueplan.ReadWeights(c.path)
		if len(w) != 0 || !reflect.DeepEqual(warnings, []string{c.warning}) {
			t.Errorf("%s: weights %v warnings %q, want %q", c.path, w, warnings, c.warning)
		}
	}
	var out, errb bytes.Buffer
	code := venueplan.Run([]string{"plan", "--weights", missing, "1"}, strings.NewReader("internal/a\tTestA1\n"), &out, &errb)
	if code != 0 || out.String() != "internal/a\tTestA1\t1\t60\n#leg\t1\t1\t60\n" || errb.String() != "venue-oracles: weights not found: "+missing+"\n" {
		t.Fatalf("exit %d out %q err %q", code, out.String(), errb.String())
	}
}

// A weights directory name is a path, not a pattern: brackets in it are read as they are.
func TestWeightsDirectoryNameIsReadLiterally(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "weights[1]")
	writeFile(t, filepath.Join(dir, "a.tsv"), "internal/a\tTestA1\t30\n")
	writeFile(t, filepath.Join(filepath.Dir(dir), "weights1", "a.tsv"), "internal/a\tTestA1\t99\n")
	w, warnings := venueplan.ReadWeights(dir)
	if len(warnings) != 0 || w[venueplan.Row{Pkg: "internal/a", Test: "TestA1"}] != 30 {
		t.Fatalf("weights %v warnings %v, want TestA1 at 30 s from %s", w, warnings, dir)
	}
}

// A count of "00" plans every row on leg 1 and prints no "#leg" line, as the shell verb did (it refused only "0").
func TestRunPlanAcceptsAZeroPaddedCount(t *testing.T) {
	t.Parallel()
	weights := filepath.Join(t.TempDir(), "w.tsv")
	writeFile(t, weights, "")
	var out, errb bytes.Buffer
	code := venueplan.Run([]string{"plan", "--weights", weights, "00"}, strings.NewReader("internal/a\tTestA1\ninternal/b\tTestB1\n"), &out, &errb)
	if code != 0 || out.String() != "internal/a\tTestA1\t1\t60\ninternal/b\tTestB1\t1\t60\n" || errb.Len() != 0 {
		t.Fatalf("exit %d out %q err %q", code, out.String(), errb.String())
	}
}

// Every stdin record is a row, an empty one too, as the awk reader counted them; a field after the second tab is ignored.
func TestRowsKeepEveryRecord(t *testing.T) {
	t.Parallel()
	got, err := venueplan.ReadRows(strings.NewReader("internal/a\tTestA1\n\ninternal/b\tTestB1\textra\ninternal/c"))
	if err != nil {
		t.Fatal(err)
	}
	want := []venueplan.Row{{Pkg: "internal/a", Test: "TestA1"}, {}, {Pkg: "internal/b", Test: "TestB1"}, {Pkg: "internal/c"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows %v, want %v", got, want)
	}
	if none, _ := venueplan.ReadRows(strings.NewReader("")); len(none) != 0 {
		t.Fatalf("empty input gave rows %v", none)
	}
}

func TestRunPlansAndSlicesTheStdinRows(t *testing.T) {
	t.Parallel()
	weights := filepath.Join(t.TempDir(), "w.tsv")
	writeFile(t, weights, "internal/a\tTestA1\t500\ninternal/a\tTestA2\t100\ninternal/a\tTestA3\t100\n")
	in := "internal/a\tTestA1\ninternal/a\tTestA2\ninternal/a\tTestA3\n"
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"plan", "--weights", weights, "2"}, "internal/a\tTestA1\t1\t500\ninternal/a\tTestA2\t2\t100\ninternal/a\tTestA3\t2\t100\n#leg\t1\t1\t500\n#leg\t2\t2\t200\n"},
		{[]string{"slice", "--weights", weights, "1", "2"}, "internal/a\tTestA1\n"},
		{[]string{"slice", "--weights", weights, "2", "2"}, "internal/a\tTestA2\ninternal/a\tTestA3\n"},
		{[]string{"slice", "--weights", weights, "4", "4"}, ""},
	} {
		var out, errb bytes.Buffer
		code := venueplan.Run(c.args, strings.NewReader(in), &out, &errb)
		if code != 0 || out.String() != c.want || errb.Len() != 0 {
			t.Errorf("%v: exit %d out %q err %q, want %q", c.args, code, out.String(), errb.String(), c.want)
		}
	}
}

func TestRunRefusesBadArguments(t *testing.T) {
	t.Parallel()
	w := filepath.Join(t.TempDir(), "w.tsv")
	writeFile(t, w, "")
	for _, c := range []struct {
		args   []string
		needle string
	}{
		{nil, "usage: venueplan"},
		{[]string{"plan", "--weights", w}, "usage: venueplan"},
		{[]string{"plan", "--weight", w, "1"}, "usage: venueplan"},
		{[]string{"bogus", "--weights", w, "1"}, "usage: venueplan"},
		{[]string{"slice", "--weights", w, "1"}, "usage: venueplan"},
		{[]string{"plan", "--weights", w, "0"}, "ERROR: venue-oracle-plan COUNT must be a positive integer, got '0'"},
		{[]string{"plan", "--weights", w, "x"}, "ERROR: venue-oracle-plan COUNT must be a positive integer, got 'x'"},
		{[]string{"plan", "--weights", w, ""}, "ERROR: venue-oracle-plan COUNT must be a positive integer, got ''"},
		{[]string{"plan", "--weights", w, "-1"}, "ERROR: venue-oracle-plan COUNT must be a positive integer, got '-1'"},
		{[]string{"slice", "--weights", w, "0", "4"}, "ERROR: venue-oracles shard 0 is outside 1..4"},
		{[]string{"slice", "--weights", w, "5", "4"}, "ERROR: venue-oracles shard 5 is outside 1..4"},
		{[]string{"slice", "--weights", w, "1", "0"}, "ERROR: venue-oracles shard 1 is outside 1..0"},
		{[]string{"slice", "--weights", w, "x", "4"}, "ERROR: venue-oracles SHARD must be a positive integer, got 'x'"},
		{[]string{"slice", "--weights", w, "1", "y"}, "ERROR: venue-oracles COUNT must be a positive integer, got 'y'"},
		{[]string{"registry"}, "usage: venueplan"},
		{[]string{"rows", "--root"}, "usage: venueplan"},
		{[]string{"triggers", "--rot", w}, "usage: venueplan"},
		{[]string{"registry", "--root", ""}, "usage: venueplan"},
		{[]string{"skips"}, "usage: venueplan"},
		{[]string{"skips", "--json", w, "--ledger", w}, "usage: venueplan"},
		{[]string{"skips", "--log", w, "--ledger", w, "TestA"}, "usage: venueplan"},
		{[]string{"skips", "--json", w, "--ledgr", w, "TestA"}, "usage: venueplan"},
		{[]string{"skips", "--json", w, "--ledger", w, "TestA", ""}, "usage: venueplan"},
		{[]string{"known-summary", "x"}, "usage: venueplan"},
	} {
		var out, errb bytes.Buffer
		code := venueplan.Run(c.args, strings.NewReader("internal/a\tTestA1\n"), &out, &errb)
		if code != 2 || out.Len() != 0 || !strings.Contains(errb.String(), c.needle) {
			t.Errorf("%q: exit %d out %q err %q, want exit 2 and %q", c.args, code, out.String(), errb.String(), c.needle)
		}
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test directory")
		}
		dir = parent
	}
}

const modulePath = "github.com/full-chaos/dev-health-ops"

// stdPackages is the toolchain's standard library (go list std).
func stdPackages(t *testing.T) map[string]bool {
	t.Helper()
	out, err := exec.Command("go", "list", "std").Output()
	if err != nil {
		t.Fatalf("go list std: %v", err)
	}
	std := map[string]bool{}
	for _, p := range strings.Fields(string(out)) {
		std[p] = true
	}
	if !std["fmt"] || !std["path/filepath"] || len(std) < 100 {
		t.Fatalf("go list std listed %d packages: not the standard library", len(std))
	}
	return std
}

// importViolations names every import of the non-test Go files in dir that is neither a standard library package nor
// the venueplan package itself.
func importViolations(t *testing.T, dir string, std map[string]bool) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	seen := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		seen++
		parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range parsed.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if !std[path] && path != modulePath+"/internal/cigates/venueplan" {
				out = append(out, filepath.Base(f)+" imports "+path)
			}
		}
	}
	if seen == 0 {
		t.Fatalf("no Go file in %s", dir)
	}
	return out
}

// The planner and its command import the standard library only, so a CI leg compiles them alone (cmd/cigate links the
// ClickHouse and Postgres drivers and the docs tools). A planted third-party import must be named, a dotless one (the
// vendored module of go.mod) too.
func TestImportsOnlyTheStandardLibrary(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	std := stdPackages(t)
	for _, dir := range []string{"internal/cigates/venueplan", "internal/cigates/venueplan/cmd/venueplan"} {
		if v := importViolations(t, filepath.Join(root, filepath.FromSlash(dir)), std); len(v) != 0 {
			t.Errorf("%s imports more than the standard library: %v", dir, v)
		}
	}
	planted := t.TempDir()
	writeFile(t, filepath.Join(planted, "x.go"), "package x\n\nimport (\n\t\"fmt\"\n\n\t\"github.com/ClickHouse/clickhouse-go/v2\"\n\t_ \"atlassian/atlassian\"\n)\n")
	v := importViolations(t, planted, std)
	if len(v) != 2 || !strings.Contains(v[0], "clickhouse-go") || !strings.Contains(v[1], "atlassian/atlassian") {
		t.Errorf("a planted third-party import was not named: %v", v)
	}
}

// The real registry and weights: the plan of the venue-oracles matrix puts every run row in exactly one leg, leaves no
// leg empty, and its heaviest leg fits the leg's test-time budget (VENUE_LEG_BUDGET_SECONDS of the job).
func TestRealRegistryPlanFitsTheLegBudget(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	var doc struct {
		Jobs map[string]struct {
			Env      map[string]string `yaml:"env"`
			Strategy struct {
				Matrix struct {
					Shard []int `yaml:"shard"`
				} `yaml:"matrix"`
			} `yaml:"strategy"`
		} `yaml:"jobs"`
	}
	raw, err := os.ReadFile(filepath.Join(root, ".github", "workflows", "venue-oracles.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	job := doc.Jobs["venue-oracles"]
	count := len(job.Strategy.Matrix.Shard)
	budget, err := strconv.Atoi(job.Env["VENUE_LEG_BUDGET_SECONDS"])
	if count == 0 || err != nil {
		t.Fatalf("venue-oracles.yml: %d matrix legs, budget %q", count, job.Env["VENUE_LEG_BUDGET_SECONDS"])
	}
	files, _ := filepath.Glob(filepath.Join(root, "ci", "venue_oracle_registry.d", "*.tsv"))
	var run []venueplan.Row
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range strings.Split(string(b), "\n") {
			if c := strings.Split(l, "\t"); len(c) == 3 && c[2] == "run" && !strings.HasPrefix(l, "#") {
				run = append(run, venueplan.Row{Pkg: c[0], Test: c[1]})
			}
		}
	}
	sort.Slice(run, func(i, j int) bool {
		if run[i].Pkg != run[j].Pkg {
			return run[i].Pkg < run[j].Pkg
		}
		return run[i].Test < run[j].Test
	})
	if len(run) < 40 {
		t.Fatalf("only %d run rows in ci/venue_oracle_registry.d/", len(run))
	}
	w, warnings := venueplan.ReadWeights(filepath.Join(root, "ci", "venue_oracle_weights.d"))
	if len(warnings) != 0 {
		t.Fatal(warnings)
	}
	p := venueplan.Assign(run, w, count)
	held, heaviest := 0, 0.0
	for s := 1; s <= count; s++ {
		if p.Size[s] == 0 {
			t.Errorf("leg %d/%d is empty", s, count)
		}
		held += p.Size[s]
		heaviest = max(heaviest, p.Load[s])
	}
	if held != len(run) {
		t.Errorf("the plan holds %d rows, the registry has %d run rows", held, len(run))
	}
	if heaviest > float64(budget) {
		t.Errorf("the heaviest of the %d planned venue legs is %.0fs of tests, over the %ds budget: regenerate ci/venue_oracle_weights.d/ or add a leg to the matrix and the verb's COUNT", count, heaviest, budget)
	}
}
