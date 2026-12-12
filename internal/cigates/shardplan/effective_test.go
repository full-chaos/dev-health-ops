package shardplan_test

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-15209 S3b: the readers of the shard-weights artifact. Every package and test name here is synthetic.

const artifactHeader = "# shard-weights v1 (synthetic)\n"

func artifactTables(pkgs, tests, race string) map[string]string {
	return map[string]string{
		shardplan.TestPackagesTable: artifactHeader + pkgs,
		shardplan.TestTestsTable:    artifactHeader + tests,
		shardplan.RaceTestsTable:    artifactHeader + race,
	}
}

func effective(t *testing.T, c shardplan.EffectiveConfig) map[string]string {
	t.Helper()
	out, r := shardplan.WeightsEffective(c)
	if r.Code != 0 {
		t.Fatalf("WeightsEffective: exit %d, stderr %q", r.Code, r.Stderr)
	}
	return out
}

func TestWeightsEffectiveTakesTheArtifactRowAndFillsAKeyItLacksFromTheCommittedTable(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:    artifactTables("x\t500\t0\t500.00\nz\t7\t0\t7.00\n", "", ""),
		TestWeights: tbl("w.tsv", "x\t40\ny\t30\n"),
	})
	want := []string{"x\t500", "y\t30", "z\t7"}
	if got := dataRows(out[shardplan.EffectiveTestWeights]); !reflect.DeepEqual(got, want) {
		t.Errorf("test weights %q, want %q (the artifact row wins, the committed row fills y)", got, want)
	}
}

func TestWeightsEffectiveDropsTheTestRowsOfAPackageThatIsNoLongerSplit(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact: artifactTables("", "s\tTestA\t9\t0\t9.00\ngone\tTestB\t8\t0\t8.00\n", "r\tTestR\t6\t0\t6.00\n"),
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Rsplits:  tbl("rsplits.tsv", "r\t2\n"),
	})
	for name, want := range map[string][]string{
		shardplan.EffectiveTestSplitWeights:  {"s\tTestA\t9"},
		shardplan.EffectiveTestArtifactTests: {"s\tTestA\t9"},
		shardplan.EffectiveRaceSplitWeights:  {"r\tTestR\t6"},
		shardplan.EffectiveRaceArtifactTests: {"r\tTestR\t6"},
	} {
		if got := dataRows(out[name]); !reflect.DeepEqual(got, want) {
			t.Errorf("%s rows %q, want %q", name, got, want)
		}
	}
}

func TestWeightsEffectiveWritesTheShapeThePlannerReads(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact: artifactTables("x\t500\t0\t500.00\ny\t3\t2\t3.00\n", "s\tTestA\t9\t0\t9.00\ns\tTestB\t8\t1\t8.00\n", ""),
		Splits:   tbl("splits.tsv", "s\t2\n"),
	})
	r := shardplan.Plan(shardplan.Config{
		Mod: mod, Shard: "1", Count: "2", Chain: "1", Defw: "1",
		Weights: tbl("w.tsv", out[shardplan.EffectiveTestWeights]),
		Splits:  tbl("splits.tsv", "s\t2\n"),
		Tests:   tbl("t.tsv", out[shardplan.EffectiveTestSplitWeights]),
	}, mod+"/x\n"+mod+"/y\n"+mod+"/s\n")
	if r.Code != 0 {
		t.Fatalf("Plan over the effective tables: exit %d, stderr %q", r.Code, r.Stderr)
	}
}

func TestWeightsEffectiveRefusesAnUnreadableArtifactAndWritesNothing(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]shardplan.EffectiveConfig{
		"a weight that is no number":       {Artifact: artifactTables("x\tabc\t0\t5.00\n", "", "")},
		"a missing package table":          {Artifact: map[string]string{shardplan.TestTestsTable: artifactHeader + "s\tTestA\t9\t0\t9.00\n", shardplan.RaceTestsTable: artifactHeader}},
		"a test table that does not parse": {Artifact: map[string]string{shardplan.TestPackagesTable: artifactHeader + "x\t5\t0\t5.00\n", shardplan.TestTestsTable: artifactHeader + "s\tTestA\tabc\t0\t9.00\n"}},
	} {
		out, r := shardplan.WeightsEffective(c)
		if r.Code != 2 || out != nil {
			t.Errorf("%s: exit %d, %d table(s), stderr %q; want exit 2 and no table", name, r.Code, len(out), r.Stderr)
		}
	}
}

func TestWeightsEffectiveMarksTheArtifactRowsOnly(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         artifactTables("", "s\tTestA\t9\t0\t9.00\n", ""),
		Splits:           tbl("splits.tsv", "s\t2\n"),
		TestSplitWeights: tbl("t.tsv", "s\tTestOld\t5\n"),
	})
	if got, want := dataRows(out[shardplan.EffectiveTestSplitWeights]), []string{"s\tTestOld\t5", "s\tTestA\t9"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split rows %q, want %q", got, want)
	}
	if got, want := dataRows(out[shardplan.EffectiveTestArtifactTests]), []string{"s\tTestA\t9"}; !reflect.DeepEqual(got, want) {
		t.Errorf("artifact-origin rows %q, want %q: a committed row is never marked", got, want)
	}
}

func cutConfig(tests, lax string) shardplan.Config {
	c := shardplan.Config{Cutkey: "s", Cutparts: "2", Tests: tbl("t.tsv", tests)}
	if lax != "" {
		c.LaxTests = tbl("lax.tsv", lax)
	}
	return c
}

const cutRows = "s\tTestA\t5\ns\tTestB\t4\ns\tTestGone\t3\n"

func TestCutWithLaxTestsDropsAnArtifactRowOfATestThatIsNoLongerListed(t *testing.T) {
	t.Parallel()
	r := shardplan.Cut(cutConfig(cutRows, "s\tTestGone\t3\n"), "TestA\nTestB\n")
	if r.Code != 0 || r.Stdout == "" {
		t.Fatalf("exit %d, stdout %q, stderr %q: want the cut to ignore the artifact row of TestGone", r.Code, r.Stdout, r.Stderr)
	}
}

func TestCutStillRefusesAStaleCommittedRowEvenWithLaxTests(t *testing.T) {
	t.Parallel()
	r := shardplan.Cut(cutConfig(cutRows, "s\tTestOther\t3\n"), "TestA\nTestB\n")
	if r.Code != 2 || !strings.Contains(r.Stderr, "no longer reports") {
		t.Fatalf("exit %d, stderr %q: a committed row of a gone test must still refuse", r.Code, r.Stderr)
	}
	r = shardplan.Cut(cutConfig(cutRows, ""), "TestA\nTestB\n")
	if r.Code != 2 {
		t.Fatalf("without -lax-tests: exit %d, want 2", r.Code)
	}
}

func effectiveSlowConfig(warnOnly bool) shardplan.SlowConfig {
	return shardplan.SlowConfig{Weights: tbl("w.tsv", "TestOther\t5\n"), WarnOnly: warnOnly, Label: "the shard-weights artifact"}
}

func TestUnweightedSlowWarnOnlyNamesAnUnmeasuredTestAndExitsZero(t *testing.T) {
	t.Parallel()
	stream := `{"Action":"pass","Test":"TestSlow","Elapsed":50}` + "\n"
	r, summary := shardplan.UnweightedSlow(effectiveSlowConfig(true), stream)
	if r.Code != 0 || !strings.Contains(r.Stderr, "::warning::unmeasured: TestSlow took 50s") || !strings.Contains(summary, "unmeasured: TestSlow") {
		t.Errorf("exit %d, stderr %q, summary %q: want exit 0 and an unmeasured warning", r.Code, r.Stderr, summary)
	}
	if r, _ := shardplan.UnweightedSlow(effectiveSlowConfig(false), stream); r.Code != 1 || !strings.Contains(r.Stderr, "unweighted-slow-test: TestSlow") {
		t.Errorf("without warn-only: exit %d, stderr %q, want the hard fail", r.Code, r.Stderr)
	}
}

func TestUnweightedSlowWarnOnlyStillFailsAStartedTestThatNeverEnded(t *testing.T) {
	t.Parallel()
	stream := `{"Action":"pass","Test":"TestFast","Elapsed":1}` + "\n" + `{"Action":"run","Test":"TestHang"}` + "\n"
	r, _ := shardplan.UnweightedSlow(effectiveSlowConfig(true), stream)
	if r.Code != 1 || !strings.Contains(r.Stderr, "unfinished-test: TestHang") {
		t.Errorf("exit %d, stderr %q, want exit 1 and unfinished-test", r.Code, r.Stderr)
	}
}

// CHAOS-15209 r1 P1-1: a key the committed table also holds is never artifact-origin, so -lax-tests cannot forgive a stale
// committed row whose test the artifact measured.
func TestWeightsEffectiveNeverMarksAKeyTheCommittedTableAlsoHolds(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         artifactTables("", "s\tTestA\t9\t0\t9.00\ns\tTestGone\t3\t0\t3.00\n", "r\tTestR\t6\t0\t6.00\nr\tTestRGone\t2\t0\t2.00\n"),
		Splits:           tbl("splits.tsv", "s\t2\n"),
		Rsplits:          tbl("rsplits.tsv", "r\t2\n"),
		TestSplitWeights: tbl("t.tsv", "s\tTestA\t5\ns\tTestGone\t3\n"),
		RaceSplitWeights: tbl("r.tsv", "r\tTestR\t5\nr\tTestRGone\t2\n"),
	})
	for name := range map[string]bool{shardplan.EffectiveTestArtifactTests: true, shardplan.EffectiveRaceArtifactTests: true} {
		if got := dataRows(out[name]); len(got) != 0 {
			t.Errorf("%s rows %q, want none: every key is also a committed row", name, got)
		}
	}
	r := shardplan.Cut(cutConfig(out[shardplan.EffectiveTestSplitWeights], out[shardplan.EffectiveTestArtifactTests]), "TestA\nTestB\n")
	if r.Code != 2 || !strings.Contains(r.Stderr, "no longer reports") {
		t.Errorf("cut with the effective table and its artifact-origin rows: exit %d, stderr %q; the committed stale row of TestGone must refuse", r.Code, r.Stderr)
	}
}

// CHAOS-15209 S3b part B (labelled run 48867620892, test-6-of-13: 1010 s against 416 s on main; SPLIT-WALLS.md): the artifact test rows are
// not a validated placement input, so the hand-off carries the package table only. test-tests.tsv and race-tests.tsv are optional;
// absent, the committed split tables are the effective ones, byte for byte, and the artifact-origin tables are empty.
func TestWeightsEffectiveWithOnlyThePackageTableLeavesTheCommittedSplitTablesAsTheyAre(t *testing.T) {
	t.Parallel()
	committedTest := "# committed test split rows\ns\tTestA\t5\ns\tTestB\t4\n"
	committedRace := "# committed race split rows\nr\tTestR\t5\n\nr\tTestS\t2\n"
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         map[string]string{shardplan.TestPackagesTable: artifactHeader + "x\t500\t0\t500.00\ns\t900\t0\t900.00\n"},
		TestWeights:      tbl("w.tsv", "x\t40\ny\t30\n"),
		TestSplitWeights: tbl("t.tsv", committedTest),
		RaceSplitWeights: tbl("r.tsv", committedRace),
		Splits:           tbl("splits.tsv", "s\t2\n"),
		Rsplits:          tbl("rsplits.tsv", "r\t2\n"),
	})
	if got, want := dataRows(out[shardplan.EffectiveTestWeights]), []string{"x\t500", "y\t30", "s\t900"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test weights %q, want %q (the package table still overlays)", got, want)
	}
	if out[shardplan.EffectiveTestSplitWeights] != committedTest {
		t.Errorf("test split weights %q, want the committed table byte for byte %q", out[shardplan.EffectiveTestSplitWeights], committedTest)
	}
	if out[shardplan.EffectiveRaceSplitWeights] != committedRace {
		t.Errorf("race split weights %q, want the committed table byte for byte %q", out[shardplan.EffectiveRaceSplitWeights], committedRace)
	}
	for _, name := range []string{shardplan.EffectiveTestArtifactTests, shardplan.EffectiveRaceArtifactTests} {
		if out[name] != "" {
			t.Errorf("%s holds %q, want nothing: no artifact test row was read", name, out[name])
		}
	}
}

// CHAOS-15209 S3c PR2: with -shares 1 the v2 shares plan a split package whose shares passed their checks; every other
// package keeps its committed split rows. split-source.tsv names the source and the reason of each split package.
const v2Header = "# v2 synthetic\n"

func v2Tables(shares, validation string) map[string]string {
	return map[string]string{shardplan.TestSharesTable: v2Header + shares, shardplan.TestValidationTable: v2Header + validation}
}

// sharesConfig is two split packages: a (package row 400, committed rows 100 + 100) and b (package row 100, committed 50 + 50).
func sharesConfig(shares, validation string) shardplan.EffectiveConfig {
	return shardplan.EffectiveConfig{
		Artifact:         artifactTables("a\t400\t0\t400.00\nb\t100\t0\t100.00\n", "", ""),
		Splits:           tbl("splits.tsv", "a\t2\nb\t2\n"),
		TestSplitWeights: tbl("t.tsv", "a\tTestA1\t100\na\tTestA2\t100\nb\tTestB1\t50\nb\tTestB2\t50\n"),
		Shares:           true,
		V2:               v2Tables(shares, validation),
	}
}

const sharesAB = "a\tTestA1\t300\t0\t300.00\na\tTestA2\t100\t0\t100.00\nb\tTestB1\t60\t0\t60.00\nb\tTestB2\t40\t0\t40.00\n"

func TestWeightsEffectiveTakesTheSharesOfAValidatedPackageOnly(t *testing.T) {
	t.Parallel()
	out := effective(t, sharesConfig(sharesAB, "a\tyes\t3\t0\t1.00\nb\tno\t2\t0\t1.00\n"))
	if got, want := dataRows(out[shardplan.EffectiveTestSplitWeights]), []string{"a\tTestA1\t300", "a\tTestA2\t100", "b\tTestB1\t50", "b\tTestB2\t50"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split rows %q, want %q (a from its shares, b committed)", got, want)
	}
	if got, want := dataRows(out[shardplan.EffectiveSplitSource]), []string{"a\tartifact\tstreak 3 age 0", "b\tcommitted\tnot-ok streak 2 age 0"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split source %q, want %q", got, want)
	}
	if got := dataRows(out[shardplan.EffectiveTestArtifactTests]); len(got) != 0 {
		t.Errorf("artifact-origin rows %q, want none: every share key is also a committed row", got)
	}
}

func TestWeightsEffectiveRefusesAStaleOrShortStreak(t *testing.T) {
	t.Parallel()
	out := effective(t, sharesConfig(sharesAB, "a\tyes\t5\t2\t1.00\n"))
	if got, want := dataRows(out[shardplan.EffectiveSplitSource]), []string{"a\tcommitted\tnot-ok streak 5 age 2", "b\tcommitted\tno-check"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split source %q, want %q", got, want)
	}
	c := sharesConfig(sharesAB, "a\tyes\t3\t0\t1.00\n")
	c.V2 = map[string]string{shardplan.TestSharesTable: v2Header + sharesAB}
	if got, want := dataRows(effective(t, c)[shardplan.EffectiveSplitSource]), []string{"a\tcommitted\tno-v2", "b\tcommitted\tno-v2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("no validation table: split source %q, want %q", got, want)
	}
}

func TestWeightsEffectiveRefusesSharesThatDoNotSumToThePackageRow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ shares, reason string }{
		{"a\tTestA1\t50\t0\t50.00\na\tTestA2\t18\t0\t18.00\n", "form shares 68 package 400"},
		{"a\tTestA1\t300000\t0\t300000.00\na\tTestA2\t1\t0\t1.00\n", "form shares 300001 package 400"},
	} {
		out := effective(t, sharesConfig(tc.shares, "a\tyes\t3\t0\t1.00\n"))
		if got, want := dataRows(out[shardplan.EffectiveSplitSource]), "a\tcommitted\t"+tc.reason; len(got) == 0 || got[0] != want {
			t.Errorf("shares %q: split source %q, want the first row %q", tc.shares, got, want)
		}
	}
}

func TestWeightsEffectiveRefusesSharesMissingAHeavyCommittedTest(t *testing.T) {
	t.Parallel()
	c := sharesConfig("a\tTestA1\t400\t0\t400.00\n", "a\tyes\t3\t0\t1.00\n")
	c.TestSplitWeights = tbl("t.tsv", "a\tTestA1\t100\na\tTestBig\t440\n")
	if got, want := dataRows(effective(t, c)[shardplan.EffectiveSplitSource]), "a\tcommitted\tcoverage TestBig 440"; len(got) == 0 || got[0] != want {
		t.Errorf("split source %q, want the first row %q", got, want)
	}
}

func TestWeightsEffectiveKeepsTheCommittedRowOfATestTheSharesLack(t *testing.T) {
	t.Parallel()
	c := sharesConfig("a\tTestA1\t300\t0\t300.00\na\tTestA3\t100\t0\t100.00\n", "a\tyes\t3\t0\t1.00\n")
	c.TestSplitWeights = tbl("t.tsv", "a\tTestA1\t100\na\tTestNew\t5\n")
	out := effective(t, c)
	if got, want := dataRows(out[shardplan.EffectiveTestSplitWeights]), []string{"a\tTestA1\t300", "a\tTestNew\t5", "a\tTestA3\t100"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split rows %q, want %q", got, want)
	}
	if got, want := dataRows(out[shardplan.EffectiveTestArtifactTests]), []string{"a\tTestA3\t100"}; !reflect.DeepEqual(got, want) {
		t.Errorf("artifact-origin rows %q, want %q", got, want)
	}
}

func TestWeightsEffectiveNeverMixesV1TestRowsWithShares(t *testing.T) {
	t.Parallel()
	c := sharesConfig(sharesAB, "a\tyes\t3\t0\t1.00\nb\tno\t0\t0\t1.00\n")
	c.Artifact = artifactTables("a\t400\t0\t400.00\nb\t100\t0\t100.00\n", "a\tTestA1\t999\t0\t999.00\nb\tTestB1\t777\t0\t777.00\n", "")
	if got, want := dataRows(effective(t, c)[shardplan.EffectiveTestSplitWeights]), []string{"a\tTestA1\t300", "a\tTestA2\t100", "b\tTestB1\t50", "b\tTestB2\t50"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split rows %q, want %q (no v1 test row)", got, want)
	}
}

func TestWeightsEffectiveRefusesAnUnreadableV2Table(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		c    shardplan.EffectiveConfig
	}{
		{"a share weight that is no number", sharesConfig("a\tTestA1\tabc\t0\t9.00\n", "a\tyes\t3\t0\t1.00\n")},
		{"a validation row that does not parse", sharesConfig(sharesAB, "a\tmaybe\t3\t0\t1.00\n")},
	} {
		if out, r := shardplan.WeightsEffective(tc.c); r.Code != 2 || out != nil {
			t.Errorf("%s: exit %d, %d table(s), stderr %q; want exit 2 and no table", tc.name, r.Code, len(out), r.Stderr)
		}
	}
}

func TestWeightsEffectiveWithoutTheSharesFlagIsTheS3bOutput(t *testing.T) {
	t.Parallel()
	c := sharesConfig(sharesAB, "a\tyes\t3\t0\t1.00\n")
	c.Artifact = map[string]string{shardplan.TestPackagesTable: artifactHeader + "a\t400\t0\t400.00\nb\t100\t0\t100.00\n"}
	c.Shares = false
	out := effective(t, c)
	if got := out[shardplan.EffectiveTestSplitWeights]; got != c.TestSplitWeights.Text {
		t.Errorf("split rows %q, want the committed table byte for byte", got)
	}
	if got, want := dataRows(out[shardplan.EffectiveSplitSource]), []string{"a\tcommitted\toff", "b\tcommitted\toff"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split source %q, want %q", got, want)
	}
	if !slices.Contains(shardplan.EffectiveTables, shardplan.EffectiveSplitSource) {
		t.Errorf("EffectiveTables %q does not write %s", shardplan.EffectiveTables, shardplan.EffectiveSplitSource)
	}
}

// CHAOS-15209 S3c PR2 review r1 P2-1: every v2 table that is present is read first, so a bad row exits 2 even when the other
// table is missing; then a missing or header-only table (WeightsMerge always writes the header) is no-v2.
func TestWeightsEffectiveRefusesABadV2TableEvenWhenTheOtherIsMissing(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		v2   map[string]string
	}{
		{"a bad share row, no validation table", map[string]string{shardplan.TestSharesTable: v2Header + "a\tTestA1\tabc\t0\t9.00\n"}},
		{"a bad validation row, no shares table", map[string]string{shardplan.TestValidationTable: v2Header + "a\tmaybe\t3\t0\t1.00\n"}},
	} {
		c := sharesConfig(sharesAB, "")
		c.V2 = tc.v2
		if out, r := shardplan.WeightsEffective(c); r.Code != 2 || out != nil {
			t.Errorf("%s: exit %d, %d table(s), stderr %q; want exit 2 and no table", tc.name, r.Code, len(out), r.Stderr)
		}
	}
}

func TestWeightsEffectiveReadsAHeaderOnlyV2TableAsNoV2(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, shares, validation string }{
		{"header-only shares", "", "a\tyes\t3\t0\t1.00\n"},
		{"header-only validation", sharesAB, ""},
	} {
		out := effective(t, sharesConfig(tc.shares, tc.validation))
		if got, want := dataRows(out[shardplan.EffectiveSplitSource]), []string{"a\tcommitted\tno-v2", "b\tcommitted\tno-v2"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: split source %q, want %q", tc.name, got, want)
		}
	}
}

// CHAOS-15209 S3c PR2 review r1 P2-2: without -shares the split table is the base output byte for byte, also when the split
// table has no data row (the base overlays a v1 test table whenever the artifact has one).
func TestWeightsEffectiveWithoutSharesKeepsTheBaseBytesForAnEmptySplitTable(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         artifactTables("a\t400\t0\t400.00\n", "a\tTestA1\t300\t0\t300.00\n", ""),
		TestSplitWeights: tbl("t.tsv", "# committed\na\tTestA1\t100\n"),
		Splits:           tbl("splits.tsv", "# none\n"),
	})
	want := "# effective shard weights (CHAOS-15209, shardplan weights-effective): artifact rows over the committed table\na\tTestA1\t100\n"
	if got := out[shardplan.EffectiveTestSplitWeights]; got != want {
		t.Errorf("split rows %q, want the base bytes %q", got, want)
	}
}

// CHAOS-15209 S3c PR3a (pm ruling on the share weight floor): an artifact package's split rows are its unrounded share
// values (two decimals, at least 0.01 s), and the form check sums the same values. A package shaped like helm (640
// sub-second tests, 89 of 5.5 s, wall 636 s: 1174 s in weights floored at 1) passes, and its parts weigh at most
// RunGuardMargin x its package row.
func helmShares() (string, string) {
	var shares, committed strings.Builder
	for i := 0; i < 640; i++ {
		v := float64(i%41) / 100
		fmt.Fprintf(&shares, "h\tTestH%03d\t1\t0\t%.2f\n", i, v)
	}
	for i := 0; i < 89; i++ {
		fmt.Fprintf(&shares, "h\tTestHeavy%02d\t6\t0\t5.50\n", i)
	}
	committed.WriteString("h\tTestH000\t5\nh\tTestHeavy00\t6\n")
	return shares.String(), committed.String()
}

func TestWeightsEffectivePassesAHelmShapedPackageOnItsUnroundedShares(t *testing.T) {
	t.Parallel()
	shares, committed := helmShares()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         artifactTables("h\t636\t0\t636.00\n", "", ""),
		Splits:           tbl("splits.tsv", "h\t5\n"),
		TestSplitWeights: tbl("t.tsv", committed),
		Shares:           true,
		V2:               v2Tables(shares, "h\tyes\t3\t0\t1.00\n"),
	})
	if got, want := dataRows(out[shardplan.EffectiveSplitSource]), []string{"h\tartifact\tstreak 3 age 0"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("split source %q, want %q", got, want)
	}
	r := shardplan.TestPlan(shardplan.TestPlanConfig{
		Shard: "1", Count: "5", Weights: tbl("w", out[shardplan.EffectiveTestWeights]), Splits: tbl("sp", "h\t5\n"),
		Tests: tbl("ts", out[shardplan.EffectiveTestSplitWeights]), Walls: true, DecimalTests: true,
	}, frame(".", mod, mod+"/h"))
	total := 0.0
	for _, line := range outLines(r.Stdout) {
		f := strings.Split(line, "\t")
		v, err := strconv.ParseFloat(f[len(f)-1], 64)
		if err != nil {
			t.Fatalf("walls line %q: %v", line, err)
		}
		total += v
	}
	if r.Code != 0 || total <= 0 || total > shardplan.RunGuardMargin*636 {
		t.Errorf("exit %d, stderr %q, the parts weigh %v s in all; want at most %v s", r.Code, r.Stderr, total, shardplan.RunGuardMargin*636)
	}
}

func TestWeightsEffectiveWritesTheUnroundedShareAsTheRowWeight(t *testing.T) {
	t.Parallel()
	out := effective(t, shardplan.EffectiveConfig{
		Artifact:         artifactTables("a\t10\t0\t10.00\n", "", ""),
		Splits:           tbl("splits.tsv", "a\t2\n"),
		TestSplitWeights: tbl("t.tsv", "a\tTestA1\t3\n"),
		Shares:           true,
		V2: v2Tables("a\tTestA0\t1\t0\t0.00,0.00,0.01\na\tTestA1\t2\t0\t2.31,2.35,2.40\na\tTestA2\t8\t0\t7.64\n",
			"a\tyes\t3\t0\t1.00\n"),
	})
	if got, want := dataRows(out[shardplan.EffectiveTestSplitWeights]), []string{"a\tTestA1\t2.35", "a\tTestA0\t0.01", "a\tTestA2\t7.64"}; !reflect.DeepEqual(got, want) {
		t.Errorf("split rows %q, want %q (the median of the values, two decimals, at least 0.01)", got, want)
	}
	if got, want := dataRows(out[shardplan.EffectiveTestArtifactTests]), []string{"a\tTestA0\t0.01", "a\tTestA2\t7.64"}; !reflect.DeepEqual(got, want) {
		t.Errorf("artifact-origin rows %q, want %q", got, want)
	}
}

// CHAOS-15209 S3c PR3a review r1 P2-1: the form band is SharesSumLow .. SharesSumHigh x the package weight, both ends included,
// compared in hundredths as the share sum is (round2): 0.8 x 3 is 2.4000000000000004 in float64, so a sum of exactly 2.4 must
// pass. 1.25 x pw is exact in float64; the high end is pinned beside it.
func TestWeightsEffectiveAcceptsASumExactlyAtEitherEndOfTheFormBand(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, pkg, shares, source string }{
		{"exactly the low end", "a\t3\t0\t3.00\n", "a\tTestA1\t1\t0\t1.20\na\tTestA2\t1\t0\t1.20\n", "a\tartifact\tstreak 3 age 0"},
		{"one hundredth under the low end", "a\t3\t0\t3.00\n", "a\tTestA1\t1\t0\t1.20\na\tTestA2\t1\t0\t1.19\n", "a\tcommitted\tform shares 2.39 package 3"},
		{"exactly the high end", "a\t3\t0\t3.00\n", "a\tTestA1\t2\t0\t1.25\na\tTestA2\t3\t0\t2.50\n", "a\tartifact\tstreak 3 age 0"},
		{"one hundredth over the high end", "a\t3\t0\t3.00\n", "a\tTestA1\t2\t0\t1.25\na\tTestA2\t3\t0\t2.51\n", "a\tcommitted\tform shares 3.76 package 3"},
	} {
		out := effective(t, shardplan.EffectiveConfig{
			Artifact: artifactTables(tc.pkg, "", ""),
			Splits:   tbl("splits.tsv", "a\t2\n"),
			Shares:   true,
			V2:       v2Tables(tc.shares, "a\tyes\t3\t0\t1.00\n"),
		})
		if got := dataRows(out[shardplan.EffectiveSplitSource]); len(got) != 1 || got[0] != tc.source {
			t.Errorf("%s: split source %q, want %q", tc.name, got, tc.source)
		}
	}
}
