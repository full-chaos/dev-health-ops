package main

import (
	"bytes"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

const shardplanPath = "github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"

// importDefects names every import of a Go file that is neither the standard library (no dot in its first element) nor,
// when allowShardplan, internal/cigates/shardplan.
func importDefects(name string, src []byte, allowShardplan bool) ([]string, error) {
	f, err := parser.ParseFile(token.NewFileSet(), name, src, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	var bad []string
	for _, spec := range f.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		first, _, _ := strings.Cut(path, "/")
		if strings.Contains(first, ".") && !(allowShardplan && path == shardplanPath) {
			bad = append(bad, name+": "+path)
		}
	}
	return bad, nil
}

// The program stays small and cheap to build in every leg: its package imports the standard library and shardplan only,
// and shardplan imports the standard library only, so the program's whole import graph is the standard library and
// shardplan. Test files are not part of the program.
func TestTheProgramImportsTheStandardLibraryAndShardplanOnly(t *testing.T) {
	seen := 0
	for _, dir := range []struct {
		path  string
		allow bool
	}{{".", true}, {filepath.Join("..", ".."), false}} {
		entries, err := os.ReadDir(dir.path)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
				continue
			}
			src, err := os.ReadFile(filepath.Join(dir.path, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			bad, err := importDefects(e.Name(), src, dir.allow)
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range bad {
				t.Errorf("an import outside the standard library and shardplan: %s", b)
			}
			seen++
		}
	}
	if seen < 4 {
		t.Errorf("read %d Go files of the program and shardplan: the census no longer sees them", seen)
	}
}

// The planted control: a module import, a third-party import and shardplan in shardplan itself are each named.
func TestTheImportCensusNamesAForeignImport(t *testing.T) {
	t.Parallel()
	src := "package x\nimport (\n\t\"fmt\"\n\t\"golang.org/x/tools/go/packages\"\n\t\"github.com/full-chaos/dev-health-ops/internal/cigates/docstools\"\n\t\"" + shardplanPath + "\"\n)\n"
	bad, err := importDefects("x.go", []byte(src), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) != 2 {
		t.Errorf("with shardplan allowed: %v, want the tools and docstools imports", bad)
	}
	if bad, _ := importDefects("x.go", []byte(src), false); len(bad) != 3 {
		t.Errorf("with shardplan not allowed: %v, want three", bad)
	}
}

func runVerb(t *testing.T, stdin string, args ...string) (string, string, int) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(stdin), &stdout, &stderr)
	return stdout.String(), stderr.String(), code
}

func writeFile(t *testing.T, dir, name, text string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Each verb reads its flags and files as the awk script read its variables and files, and prints what its port returns.
func TestEveryVerbPrintsWhatItsPortReturns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := writeFile(t, dir, "w.tsv", "a\t5\nb\t7\nc\t3\n")
	sp := writeFile(t, dir, "sp.tsv", "a\t2\n")
	ts := writeFile(t, dir, "ts.tsv", "a\tTestX\t3\na\tTestY\t4\n")
	pkgs := "m/a\nm/b\nm/c\n"
	c := shardplan.Config{Mod: "m", Shard: "1", Count: "2", Rserial: "1", Weights: shardplan.Table{Path: w, Text: "a\t5\nb\t7\nc\t3\n"}}
	c.Splits = shardplan.Table{Path: sp, Text: "a\t2\n"}
	c.Tests = shardplan.Table{Path: ts, Text: "a\tTestX\t3\na\tTestY\t4\n"}
	want := shardplan.Plan(c, pkgs)
	out, errs, code := runVerb(t, pkgs, "plan", "-mod", "m", "-shard", "1", "-count", "2", "-rserial", "1", "-weights", w, "-splits", sp, "-tests", ts)
	if out != want.Stdout || errs != want.Stderr || code != want.Code || out == "" {
		t.Errorf("plan: %q %q %d, want %q %q %d", out, errs, code, want.Stdout, want.Stderr, want.Code)
	}
	c.Shard, c.Legs = "0", true
	want = shardplan.Plan(c, pkgs)
	out, errs, code = runVerb(t, pkgs, "plan", "-mod", "m", "-shard", "0", "-count", "2", "-rserial", "1", "-weights", w, "-splits", sp, "-tests", ts, "-legs", "1")
	if out != want.Stdout || errs != want.Stderr || code != want.Code || !strings.HasPrefix(out, "1\t") {
		t.Errorf("plan -legs 1: %q %q %d, want %q %q %d", out, errs, code, want.Stdout, want.Stderr, want.Code)
	}
	out, _, code = runVerb(t, "TestX\nTestY\nTestZ\n", "cut", "-cutkey", "a", "-cutparts", "2", "-tests", ts)
	if code != 0 || out != "TestX\t2\nTestY\t1\nTestZ\t2\n" {
		t.Errorf("cut: exit %d, %q", code, out)
	}
	out, _, code = runVerb(t, "TestA\nTestB\nTestC\n", "providersync", "-shard", "2", "-count", "2", "-weights", writeFile(t, dir, "ps.tsv", "TestA\t100\n"))
	if code != 0 || out != "TestB\nTestC\n" {
		t.Errorf("providersync: exit %d, %q", code, out)
	}
	out, _, code = runVerb(t, "m/a\nm/d\n", "missing-rows", "-mod", "m", "-weights", w)
	if code != 0 || out != "d\n" {
		t.Errorf("missing-rows: exit %d, %q", code, out)
	}
	summary := writeFile(t, dir, "summary.md", "before\n")
	stream := writeFile(t, dir, "s.json", `{"Action":"pass","Test":"TestA","Elapsed":31}`+"\n")
	_, errs, code = runVerb(t, "", "unweighted-slow", "-weights", w, "-summary", summary, stream)
	got, err := os.ReadFile(summary)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 || !strings.Contains(errs, "::warning::unweighted-slow-warning: TestA took 31s") || !strings.HasPrefix(string(got), "before\nunweighted-slow warning") {
		t.Errorf("unweighted-slow: exit %d, stderr %q, summary %q", code, errs, got)
	}
}

// CHAOS-15209: weights-merge reads the legs' <leg>.tsv and <leg>.outcome files and the previous artifact's v1/ and v2/ tables,
// and writes what WeightsMerge returns under v1/ and v2/ of the out directory; a run with no passed leg writes nothing and exits 2.
func TestTheWeightsMergeVerbWritesWhatItsPortReturns(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	legs := filepath.Join(dir, "legs")
	prev := filepath.Join(dir, "prev")
	for _, d := range []string{legs, filepath.Join(prev, "v1"), filepath.Join(prev, "v2")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	rows := "m/a\t\tpass\t12\nm/s\tTestX\tpass\t3\nm/s\t\tpass\t4\n"
	writeFile(t, legs, "test-1-of-2.tsv", rows)
	writeFile(t, legs, "test-1-of-2.outcome", "success\n")
	writeFile(t, legs, "test-2-of-2.tsv", "m/b\t\tpass\t99\n")
	writeFile(t, legs, "test-2-of-2.outcome", "failure\n")
	writeFile(t, filepath.Join(prev, "v1"), shardplan.TestPackagesTable, "c\t5\t1\t5.00\n")
	writeFile(t, filepath.Join(prev, "v2"), shardplan.TestSharesTable, "c\tTestY\t3\t0\t3.00\n")
	sp := writeFile(t, dir, "sp.tsv", "s\t2\n")
	pk := writeFile(t, dir, "root-packages.txt", "m/a\nm/b\nm/c\nm/s\n")
	want, wantR := shardplan.WeightsMerge(shardplan.WeightsConfig{
		Mod:      "m",
		Splits:   shardplan.Table{Path: sp, Text: "s\t2\n"},
		Rsplits:  shardplan.Table{Path: filepath.Join(dir, "none.tsv")},
		Packages: shardplan.Table{Path: pk, Text: "m/a\nm/b\nm/c\nm/s\n"},
		Prev:     map[string]string{shardplan.TestPackagesTable: "c\t5\t1\t5.00\n", shardplan.TestSharesTable: "c\tTestY\t3\t0\t3.00\n"},
		Legs:     []shardplan.WeightsLeg{{Name: "test-1-of-2", Outcome: "success", Rows: rows}, {Name: "test-2-of-2", Outcome: "failure", Rows: "m/b\t\tpass\t99\n"}},
	})
	out := filepath.Join(dir, "out")
	stdout, errs, code := runVerb(t, "", "weights-merge", "-mod", "m", "-splits", sp, "-rsplits", filepath.Join(dir, "none.tsv"), "-packages", pk, "-prev", prev, "-legs", legs, "-out", out)
	if code != 0 || wantR.Code != 0 || stdout != "" || errs != wantR.Stderr {
		t.Fatalf("weights-merge: exit %d, stdout %q, stderr %q; want exit 0 and %q", code, stdout, errs, wantR.Stderr)
	}
	for dir, names := range map[string][]string{"v1": shardplan.WeightsTables, "v2": shardplan.SharesTables} {
		for _, name := range names {
			got, err := os.ReadFile(filepath.Join(out, dir, name))
			if err != nil || string(got) != want[name] {
				t.Errorf("%s/%s: %q (%v), want %q", dir, name, got, err, want[name])
			}
		}
	}
	if !strings.Contains(want[shardplan.TestSharesTable], "\nc\tTestY\t3\t1\t3.00\n") {
		t.Errorf("the port's v2 shares lost the previous v2 row: %q", want[shardplan.TestSharesTable])
	}
	// The failed leg test-2-of-2 leaves the split package s unmeasured in this run (review r2), so s gets no test row.
	if !strings.Contains(want[shardplan.TestPackagesTable], "\nc\t5\t2\t5.00\n") || strings.Contains(want[shardplan.TestTestsTable], "\ns\tTestX") {
		t.Errorf("the port's tables lost the previous row or measured the split package of a run with a dropped leg: %q", want)
	}
	writeFile(t, legs, "test-1-of-2.outcome", "cancelled\n")
	empty := filepath.Join(dir, "empty")
	if _, errs, code := runVerb(t, "", "weights-merge", "-mod", "m", "-packages", pk, "-legs", legs, "-out", empty); code != 2 || !strings.Contains(errs, "no leg passed") {
		t.Errorf("no passed leg: exit %d, stderr %q; want exit 2", code, errs)
	}
	if _, err := os.Stat(empty); !os.IsNotExist(err) {
		t.Errorf("no passed leg wrote %s (%v)", empty, err)
	}
	for _, args := range [][]string{
		{"weights-merge", "-packages", pk, "-legs", legs, "-out", empty},
		{"weights-merge", "-mod", "m", "-packages", pk, "-out", empty},
		{"weights-merge", "-mod", "m", "-packages", pk, "-legs", filepath.Join(dir, "no-such"), "-out", empty},
		{"weights-merge", "-mod", "m", "-legs", legs, "-out", empty},
	} {
		if _, errs, code := runVerb(t, "", args...); code != 2 || errs == "" {
			t.Errorf("%q: exit %d, stderr %q; want exit 2 and a message", args, code, errs)
		}
	}
}

func TestAWrongCallExitsTwo(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, args := range [][]string{
		{},
		{"shuffle"},
		{"cut", "-cutparts", "2"},
		{"plan", "-shard", "1", "extra"},
		{"plan", "-nosuchflag", "1"},
		{"plan", "-legs", "2"},
		{"unweighted-slow", "-weights", "w"},
		{"unweighted-slow", "-weights", "w", filepath.Join(dir, "no-such.json")},
	} {
		if _, errs, code := runVerb(t, "", args...); code != 2 || errs == "" {
			t.Errorf("%q: exit %d, stderr %q; want exit 2 and a message", args, code, errs)
		}
	}
}

// CHAOS-15209 S3b: weights-effective reads the v1/ tables of -artifact and the committed tables and writes the effective
// tables under -out; an artifact that does not read exits 2 and writes nothing. The flags -lax-tests (cut) and -warn-only
// (unweighted-slow) reach their ports.
func TestTheWeightsEffectiveVerbWritesTheOverlayAndRefusesAnUnreadableArtifact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	art := filepath.Join(dir, "art", "v1")
	if err := os.MkdirAll(art, 0o755); err != nil {
		t.Fatal(err)
	}
	head := "# shard-weights v1 (synthetic)\n"
	writeFile(t, art, shardplan.TestPackagesTable, head+"x\t500\t0\t500.00\n")
	writeFile(t, art, shardplan.TestTestsTable, head+"s\tTestA\t9\t0\t9.00\n")
	writeFile(t, art, shardplan.RaceTestsTable, head)
	tw := writeFile(t, dir, "tw.tsv", "x\t40\ny\t30\n")
	sp := writeFile(t, dir, "sp.tsv", "s\t2\n")
	out := filepath.Join(dir, "out")
	args := []string{"weights-effective", "-artifact", filepath.Join(dir, "art"), "-test-weights", tw, "-splits", sp, "-out", out}
	if _, errs, code := runVerb(t, "", args...); code != 0 {
		t.Fatalf("weights-effective: exit %d, stderr %q", code, errs)
	}
	got, err := os.ReadFile(filepath.Join(out, shardplan.EffectiveTestWeights))
	if err != nil || !strings.Contains(string(got), "\nx\t500\n") || !strings.Contains(string(got), "\ny\t30\n") {
		t.Errorf("%s: %q (%v), want the artifact row of x over the committed 40 and the committed y", shardplan.EffectiveTestWeights, got, err)
	}
	got, err = os.ReadFile(filepath.Join(out, shardplan.EffectiveTestArtifactTests))
	if err != nil || string(got) != "s\tTestA\t9\n" {
		t.Errorf("%s: %q (%v), want the artifact-origin split row", shardplan.EffectiveTestArtifactTests, got, err)
	}
	writeFile(t, art, shardplan.TestPackagesTable, head+"x\tabc\t0\t5.00\n")
	bad := filepath.Join(dir, "bad")
	if _, errs, code := runVerb(t, "", "weights-effective", "-artifact", filepath.Join(dir, "art"), "-test-weights", tw, "-out", bad); code != 2 || errs == "" {
		t.Errorf("an unreadable artifact: exit %d, stderr %q; want exit 2 and a message", code, errs)
	}
	if _, err := os.Stat(bad); !os.IsNotExist(err) {
		t.Errorf("an unreadable artifact wrote %s (%v)", bad, err)
	}
	if _, errs, code := runVerb(t, "", "weights-effective", "-out", bad); code != 2 || errs == "" {
		t.Errorf("no -artifact: exit %d, stderr %q; want exit 2", code, errs)
	}
}

func TestTheLaxTestsAndWarnOnlyFlagsReachTheirPorts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ts := writeFile(t, dir, "ts.tsv", "a\tTestX\t3\na\tTestY\t4\na\tTestGone\t2\n")
	lax := writeFile(t, dir, "lax.tsv", "a\tTestGone\t2\n")
	if _, errs, code := runVerb(t, "TestX\nTestY\n", "cut", "-cutkey", "a", "-cutparts", "2", "-tests", ts); code != 2 || !strings.Contains(errs, "no longer reports") {
		t.Errorf("cut without -lax-tests: exit %d, stderr %q; want exit 2", code, errs)
	}
	if out, errs, code := runVerb(t, "TestX\nTestY\n", "cut", "-cutkey", "a", "-cutparts", "2", "-tests", ts, "-lax-tests", lax); code != 0 || out == "" {
		t.Errorf("cut with -lax-tests: exit %d, stdout %q, stderr %q; want exit 0", code, out, errs)
	}
	w := writeFile(t, dir, "w.tsv", "TestOther\t5\n")
	stream := writeFile(t, dir, "s.json", `{"Action":"pass","Test":"TestSlow","Elapsed":50}`+"\n")
	if _, errs, code := runVerb(t, "", "unweighted-slow", "-weights", w, stream); code != 1 || !strings.Contains(errs, "unweighted-slow-test: TestSlow") {
		t.Errorf("unweighted-slow: exit %d, stderr %q; want the hard fail", code, errs)
	}
	if _, errs, code := runVerb(t, "", "unweighted-slow", "-weights", w, "-warn-only", "1", stream); code != 0 || !strings.Contains(errs, "unmeasured: TestSlow") {
		t.Errorf("unweighted-slow -warn-only 1: exit %d, stderr %q; want exit 0 and unmeasured", code, errs)
	}
}

// CHAOS-15209 S3c PR2: weights-effective reads v2/ of -artifact only with -shares 1, and always writes split-source.tsv.
func TestTheWeightsEffectiveVerbReadsV2OnlyWithTheSharesFlag(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, d := range []string{"v1", "v2"} {
		if err := os.MkdirAll(filepath.Join(dir, "art", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	head := "# synthetic\n"
	writeFile(t, filepath.Join(dir, "art", "v1"), shardplan.TestPackagesTable, head+"a\t400\t0\t400.00\n")
	writeFile(t, filepath.Join(dir, "art", "v2"), shardplan.TestSharesTable, head+"a\tTestA1\t400\t0\t400.00\n")
	writeFile(t, filepath.Join(dir, "art", "v2"), shardplan.TestValidationTable, head+"a\tyes\t3\t0\t1.00\n")
	ts := writeFile(t, dir, "ts.tsv", "a\tTestA1\t100\n")
	sp := writeFile(t, dir, "sp.tsv", "a\t2\n")
	for _, tc := range []struct{ shares, split, source string }{
		{"0", "a\tTestA1\t100\n", "\na\tcommitted\toff\n"},
		{"1", "\na\tTestA1\t400\n", "\na\tartifact\tstreak 3 age 0\n"},
	} {
		out := filepath.Join(dir, "out"+tc.shares)
		args := []string{"weights-effective", "-artifact", filepath.Join(dir, "art"), "-test-split-weights", ts, "-splits", sp, "-shares", tc.shares, "-out", out}
		if _, errs, code := runVerb(t, "", args...); code != 0 {
			t.Fatalf("-shares %s: exit %d, stderr %q", tc.shares, code, errs)
		}
		for name, want := range map[string]string{shardplan.EffectiveTestSplitWeights: tc.split, shardplan.EffectiveSplitSource: tc.source} {
			if got, err := os.ReadFile(filepath.Join(out, name)); err != nil || !strings.Contains(string(got), want) {
				t.Errorf("-shares %s: %s %q (%v), want a line %q", tc.shares, name, got, err, want)
			}
		}
	}
	if _, errs, code := runVerb(t, "", "weights-effective", "-artifact", filepath.Join(dir, "art"), "-shares", "2", "-out", filepath.Join(dir, "bad")); code != 2 || errs == "" {
		t.Errorf("-shares 2: exit %d, stderr %q; want exit 2", code, errs)
	}
}

// CHAOS-15209 S3c PR2: test-plan -walls 1 prints the modelled wall of every leg (x 10 on leg 1, y 4 in the rest of leg 2).
func TestTheTestPlanVerbPrintsWallsWithTheFlag(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := writeFile(t, dir, "w.tsv", "x\t10\ny\t4\n")
	in := shardplan.ModuleFrame + ".\tm\nm/x\nm/y\n"
	stdout, errs, code := runVerb(t, in, "test-plan", "-shard", "1", "-count", "2", "-weights", w, "-walls", "1")
	if code != 0 || stdout != "1\t5\n2\t2\n" {
		t.Errorf("-walls 1: exit %d, stdout %q, stderr %q; want the walls 1 5 and 2 2", code, stdout, errs)
	}
	if _, errs, code := runVerb(t, in, "test-plan", "-shard", "1", "-count", "2", "-weights", w, "-walls", "2"); code != 2 || errs == "" {
		t.Errorf("-walls 2: exit %d, stderr %q; want exit 2", code, errs)
	}
}

// CHAOS-15209 S3c PR3a: run-guard reads two -walls files (exit 0 shares, 1 committed, 2 unreadable), and -decimal-tests
// reaches cut and test-plan.
func TestTheRunGuardVerbReadsTwoWallsFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keep := writeFile(t, dir, "keep.tsv", "1\t500\n2\t600\n")
	high := writeFile(t, dir, "high.tsv", "1\t500\n2\t721\n")
	base := writeFile(t, dir, "base.tsv", "1\t560\n2\t580\n")
	for _, tc := range []struct {
		shares string
		code   int
		out    string
	}{{keep, 0, "shares 600 580\n"}, {high, 1, "committed 721 580 a leg over 720 s\n"}} {
		if stdout, errs, code := runVerb(t, "", "run-guard", "-shares", tc.shares, "-committed", base); code != tc.code || stdout != tc.out {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit %d and %q", tc.shares, code, stdout, errs, tc.code, tc.out)
		}
	}
	for _, args := range [][]string{{"run-guard", "-shares", keep}, {"run-guard", "-shares", keep, "-committed", filepath.Join(dir, "none")}} {
		if _, errs, code := runVerb(t, "", args...); code != 2 || errs == "" {
			t.Errorf("%q: exit %d, stderr %q; want exit 2", args, code, errs)
		}
	}
}

func TestTheDecimalTestsFlagReachesCutAndTestPlan(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ts := writeFile(t, dir, "ts.tsv", "s\tTestA\t2.35\ns\tTestB\t3\n")
	if stdout, errs, code := runVerb(t, "TestA\nTestB\n", "cut", "-cutkey", "s", "-cutparts", "2", "-tests", ts, "-decimal-tests", "1"); code != 0 || stdout != "TestA\t2\nTestB\t1\n" {
		t.Errorf("cut -decimal-tests 1: exit %d, stdout %q, stderr %q", code, stdout, errs)
	}
	w := writeFile(t, dir, "w.tsv", "s\t6\n")
	sp := writeFile(t, dir, "sp.tsv", "s\t2\n")
	in := shardplan.ModuleFrame + ".\tm\nm/s\n"
	if stdout, errs, code := runVerb(t, in, "test-plan", "-shard", "1", "-count", "2", "-weights", w, "-splits", sp, "-tests", ts, "-decimal-tests", "1"); code != 0 || stdout == "" {
		t.Errorf("test-plan -decimal-tests 1: exit %d, stdout %q, stderr %q", code, stdout, errs)
	}
	for _, verb := range [][]string{{"cut", "-cutkey", "s", "-cutparts", "2", "-tests", ts}, {"test-plan", "-shard", "1", "-count", "2", "-weights", w, "-splits", sp, "-tests", ts}} {
		if _, errs, code := runVerb(t, in, append(verb, "-decimal-tests", "2")...); code != 2 || errs == "" {
			t.Errorf("%s -decimal-tests 2: exit %d, stderr %q; want exit 2", verb[0], code, errs)
		}
	}
}

// CHAOS-15424: g2-compare reads one <leg>.g2 receipt file per test leg (exit 0 all equal, 1 a leg missing, extra or different,
// 2 a call that does not read).
func TestTheG2CompareVerbReadsReceiptFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	shares := "g2 shares 589 578 split 397d40c834fe\n"
	one := writeFile(t, dir, "test-1-of-2.g2", shares)
	two := writeFile(t, dir, "test-2-of-2.g2", shares)
	if err := os.MkdirAll(filepath.Join(dir, "other"), 0o755); err != nil {
		t.Fatal(err)
	}
	off := writeFile(t, filepath.Join(dir, "other"), "test-2-of-2.g2", "g2 off\n")
	if stdout, errs, code := runVerb(t, "", "g2-compare", "-want", "test-1-of-2,test-2-of-2", one, two); code != 0 || stdout != "g2 shares 589 578 split 397d40c834fe x2\n" || errs != "" {
		t.Errorf("equal receipts: exit %d, stdout %q, stderr %q; want exit 0 and the line x2", code, stdout, errs)
	}
	if stdout, errs, code := runVerb(t, "", "g2-compare", "-want", "test-1-of-2,test-2-of-2", one, off); code != 1 || stdout != "" || !strings.Contains(errs, "leg test-1-of-2 holds") || !strings.Contains(errs, "leg test-2-of-2 holds") {
		t.Errorf("one leg off: exit %d, stdout %q, stderr %q; want exit 1 naming both legs", code, stdout, errs)
	}
	if _, errs, code := runVerb(t, "", "g2-compare", "-want", "test-1-of-2,test-2-of-2", one); code != 1 || !strings.Contains(errs, "leg test-2-of-2 has no receipt") {
		t.Errorf("one file: exit %d, stderr %q; want exit 1 naming test-2-of-2", code, errs)
	}
	for _, args := range [][]string{
		{"g2-compare", one},
		{"g2-compare", "-want", "test-1-of-2,race-1-of-16", one},
		{"g2-compare", "-want", "test-1-of-2", writeFile(t, dir, "test-1-of-2.txt", shares)},
		{"g2-compare", "-want", "test-1-of-2", filepath.Join(dir, "none", "test-1-of-2.g2")},
	} {
		if stdout, errs, code := runVerb(t, "", args...); code != 2 || stdout != "" || errs == "" {
			t.Errorf("%q: exit %d, stdout %q, stderr %q; want exit 2", args, code, stdout, errs)
		}
	}
}
