package shardplan_test

import (
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-15209: the shard-weights artifact a push to main writes from the timings of its passed legs. Every package and
// test name here is synthetic.

func mergeWeights(t *testing.T, c shardplan.WeightsConfig) map[string]string {
	t.Helper()
	out, r := shardplan.WeightsMerge(c)
	if r.Code != 0 {
		t.Fatalf("WeightsMerge: exit %d, stderr %q", r.Code, r.Stderr)
	}
	return out
}

// dataRows is a table's rows without its comment line.
func dataRows(table string) []string {
	var out []string
	for _, line := range strings.Split(strings.TrimSuffix(table, "\n"), "\n") {
		if line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out
}

func passedLeg(name, rows string) shardplan.WeightsLeg {
	return shardplan.WeightsLeg{Name: name, Outcome: "success", Rows: rows}
}

// rootPackages is the root module's package list (go list ./... at the root) of the given keys ("." is the module).
func rootPackages(keys ...string) shardplan.Table {
	var b strings.Builder
	for _, k := range keys {
		if k == "." {
			b.WriteString(mod + "\n")
		} else {
			b.WriteString(mod + "/" + k + "\n")
		}
	}
	return tbl("root-packages.txt", b.String())
}

// A test row weighs the median of its last five values, a race row the largest of them rounded up; a sixth value pushes
// the oldest out, so one slow run moves a test row by one rank only.
func TestWeightsMergeTakesTheMedianOfTheLastFiveTestValuesAndTheMaxOfTheRaceValues(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Packages: rootPackages("a"),
		Prev: map[string]string{
			shardplan.TestPackagesTable: "# old\na\t42\t0\t10.00,41.00,42.00,300.00,43.00\n",
			shardplan.RacePackagesTable: "a\t13\t0\t10.00,12.50\n",
		},
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-2", mod+"/a\t\tpass\t40.996\n"),
			passedLeg("race-1-of-2", mod+"/a\t\tpass\t11.2\n"),
		},
	})
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t42\t0\t41.00,42.00,300.00,43.00,41.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want %q (median of the last 5 values)", got, want)
	}
	if got, want := dataRows(out[shardplan.RacePackagesTable]), []string{"a\t13\t0\t10.00,12.50,11.20"}; !reflect.DeepEqual(got, want) {
		t.Errorf("race-packages rows %q, want %q (largest value, rounded up)", got, want)
	}
	for _, name := range shardplan.WeightsTables {
		if !strings.HasPrefix(out[name], "# shard-weights v1 "+name+" ") {
			t.Errorf("%s does not start with its header line: %q", name, out[name])
		}
	}
}

// A row this run did not measure keeps its values and ages by one; past the age bound it is dropped (its package is gone).
func TestWeightsMergeCarriesAnUnmeasuredKeyForwardAndDropsItPastTheMaxAge(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Packages: rootPackages("a", "b", "c"),
		Prev:     map[string]string{shardplan.TestPackagesTable: "b\t7\t3\t7.00\nc\t9\t" + strconv.Itoa(shardplan.WeightsMaxAge) + "\t9.00\nbad row\n"},
		Legs:     []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/a\t\tpass\t5\n")},
	})
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t5\t0\t5.00", "b\t7\t4\t7.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want %q", got, want)
	}
}

// Only a leg whose step passed is a measurement: a red, cancelled or timed-out leg (or one with no outcome file) adds
// nothing, and a run with no passed leg writes no table.
func TestWeightsMergeDropsTheTimingsOfALegThatDidNotPass(t *testing.T) {
	t.Parallel()
	c := shardplan.WeightsConfig{Mod: mod, Packages: rootPackages("a", "b", "c"), Legs: []shardplan.WeightsLeg{
		passedLeg("test-1-of-3", mod+"/a\t\tpass\t10\n"),
		{Name: "test-2-of-3", Outcome: "failure", Rows: mod + "/b\t\tpass\t50\n"},
		{Name: "test-3-of-3", Rows: mod + "/c\t\tpass\t60\n"},
	}}
	out, r := shardplan.WeightsMerge(c)
	if r.Code != 0 {
		t.Fatalf("exit %d: %s", r.Code, r.Stderr)
	}
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t10\t0\t10.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want only the passed leg's %q", got, want)
	}
	if !strings.Contains(r.Stderr, "2 dropped (test-2-of-3 failure, test-3-of-3 none)") {
		t.Errorf("stderr %q does not name the dropped legs", r.Stderr)
	}
	c.Legs = c.Legs[1:]
	if out, r := shardplan.WeightsMerge(c); r.Code != 2 || out != nil || !strings.Contains(r.Stderr, "no leg passed") {
		t.Errorf("no passed leg: exit %d, tables %v, stderr %q; want exit 2 and no table", r.Code, out, r.Stderr)
	}
}

// The package events of one package add up (the parts of a split package, the chunks of a long name list); only the
// top-level tests of a split package get a test row; a package of another module and a subtest get none; an unreadable
// timing row is counted, never guessed.
func TestWeightsMergeSumsThePackageEventsAndKeepsTheTopLevelTestsOfSplitPackages(t *testing.T) {
	t.Parallel()
	out, r := shardplan.WeightsMerge(shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Rsplits:  tbl("rsplits.tsv", "r\t2\n"),
		Packages: rootPackages(".", "b", "r", "s", "x"),
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-2", mod+"/s\t\tpass\t20\n"+mod+"/s\tTestA\tpass\t12\n"+mod+"/s\tTestA/sub\tpass\t30\n"+mod+"/b\tTestB\tpass\t5\n"+mod+"/b\t\tskip\t0\n"),
			passedLeg("test-2-of-2", mod+"/s\t\tpass\t15\n"+mod+"\t\tpass\t2\nexample.com/other\t\tpass\t99\nnot a row\n"+mod+"/s\t\tpass\tslow\n"),
			passedLeg("race-1-of-1", mod+"/r\tTestR\tfail\t8.5\n"+mod+"/r\t\tfail\t9\n"),
			passedLeg("static", mod+"/x\t\tpass\t1\n"),
		},
	})
	if r.Code != 0 {
		t.Fatalf("exit %d: %s", r.Code, r.Stderr)
	}
	want := map[string][]string{
		shardplan.TestPackagesTable: {".\t2\t0\t2.00", "s\t35\t0\t35.00"},
		shardplan.TestTestsTable:    {"s\tTestA\t12\t0\t12.00"},
		shardplan.RacePackagesTable: {"r\t9\t0\t9.00"},
		shardplan.RaceTestsTable:    {"r\tTestR\t9\t0\t8.50"},
	}
	for name, rows := range want {
		if got := dataRows(out[name]); !reflect.DeepEqual(got, rows) {
			t.Errorf("%s rows %q, want %q", name, got, rows)
		}
	}
	if !strings.Contains(r.Stderr, "3 leg(s) read") || !strings.Contains(r.Stderr, "2 timing row(s)") {
		t.Errorf("stderr %q: want 3 legs read and 2 unreadable timing rows", r.Stderr)
	}
}

// CHAOS-15209 review r1: only the packages of the root module's package list get rows. A nested module whose module path
// is below the root path (its go test events reach the same leg json) and a package gone from the list get none, whether
// measured now or carried from the previous table. No package list is an error (exit 2).
func TestWeightsMergeKeepsOnlyThePackagesOfTheRootModuleList(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Packages: rootPackages("a"),
		Prev:     map[string]string{shardplan.TestPackagesTable: "gone\t4\t0\t4.00\nnested\t3\t0\t3.00\n"},
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-1", mod+"/a\t\tpass\t5\n"+mod+"/nested\t\tpass\t9\n"+mod+"/nested/inner\t\tpass\t2\n"),
			passedLeg("race-1-of-1", mod+"/nested\t\tpass\t9\n"),
		},
	})
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t5\t0\t5.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want only the root package %q", got, want)
	}
	if got := dataRows(out[shardplan.RacePackagesTable]); len(got) != 0 {
		t.Errorf("race-packages rows %q, want none (the nested module is not a root package)", got)
	}
	legs := []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/a\t\tpass\t5\n")}
	if out, r := shardplan.WeightsMerge(shardplan.WeightsConfig{Mod: mod, Legs: legs}); r.Code != 2 || out != nil || !strings.Contains(r.Stderr, "package list") {
		t.Errorf("no package list: exit %d, tables %v, stderr %q; want exit 2 and no table", r.Code, out, r.Stderr)
	}
}

// CHAOS-15209 review r1: a package that a dropped leg ran too (one part of a split package on a red leg) is not measured
// in this run, because the parts that passed are not its wall time. It keeps its window and ages by one, and so do its
// test rows.
func TestWeightsMergeDoesNotMeasureAPackageThatADroppedLegRanToo(t *testing.T) {
	t.Parallel()
	out, r := shardplan.WeightsMerge(shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Packages: rootPackages("a", "s"),
		Prev:     map[string]string{shardplan.TestPackagesTable: "s\t30\t0\t30.00\n", shardplan.TestTestsTable: "s\tTestA\t12\t0\t12.00\n"},
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-2", mod+"/a\t\tpass\t5\n"+mod+"/s\t\tpass\t20\n"+mod+"/s\tTestA\tpass\t11\n"),
			{Name: "test-2-of-2", Outcome: "failure", Rows: mod + "/s\t\tfail\t15\n"},
		},
	})
	if r.Code != 0 {
		t.Fatalf("exit %d: %s", r.Code, r.Stderr)
	}
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t5\t0\t5.00", "s\t30\t1\t30.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want %q (s carried, not measured from one part)", got, want)
	}
	if got, want := dataRows(out[shardplan.TestTestsTable]), []string{"s\tTestA\t12\t1\t12.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-tests rows %q, want %q", got, want)
	}
	if !strings.Contains(r.Stderr, "1 package(s) not measured") {
		t.Errorf("stderr %q does not count the package a dropped leg ran", r.Stderr)
	}
}

// CHAOS-15209 review r2: a dropped leg's rows do not show every package it ran. A red test leg loses the events of its
// race-excluded split parts, a race leg whose package run fails never starts its parts, and a skipped leg has no rows. So
// any dropped leg of a kind leaves every package of that kind's split table unmeasured in this run: they age. The other
// kind, and the packages that are not split, are still measured.
func TestWeightsMergeMeasuresNoSplitPackageWhenALegOfItsKindIsDropped(t *testing.T) {
	t.Parallel()
	out, r := shardplan.WeightsMerge(shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t4\n"),
		Rsplits:  tbl("rsplits.tsv", "q\t2\n"),
		Packages: rootPackages("a", "q", "s"),
		Prev:     map[string]string{shardplan.TestPackagesTable: "s\t40\t0\t40.00\n"},
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-3", mod+"/a\t\tpass\t5\n"+mod+"/s\t\tpass\t10\n"),
			{Name: "test-2-of-3", Outcome: "failure"},
			passedLeg("test-3-of-3", mod+"/s\t\tpass\t12\n"),
			passedLeg("race-1-of-1", mod+"/q\t\tpass\t7\n"),
		},
	})
	if r.Code != 0 {
		t.Fatalf("exit %d: %s", r.Code, r.Stderr)
	}
	if got, want := dataRows(out[shardplan.TestPackagesTable]), []string{"a\t5\t0\t5.00", "s\t40\t1\t40.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-packages rows %q, want %q (s carried: a test leg was dropped)", got, want)
	}
	if got, want := dataRows(out[shardplan.RacePackagesTable]), []string{"q\t7\t0\t7.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("race-packages rows %q, want %q (no race leg was dropped)", got, want)
	}
}

// CHAOS-15209 S3c (D1): Go ends a parent test's elapsed before its t.Parallel subtests run, so a parent whose work is in
// parallel subtests prints 0.00 s (TestWorkerSecretKeysGuardsRealTree in leg 6 of run 48867620892: parent 0.00 s, subtests
// up to 460.75 s, a 524 s go test). The v2 share row counts the largest elapsed of the test and its subtests; the v1 row
// keeps its old form.
func TestWeightsMergeShareCountsTheParallelSubtestsOfAParent(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Packages: rootPackages("s"),
		Legs: []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/s\tTestSecretKeys/census\tpass\t448.82\n"+
			mod+"/s\tTestSecretKeys/dsn\tpass\t459.71\n"+mod+"/s\tTestSecretKeys/classified\tpass\t460.75\n"+
			mod+"/s\tTestSecretKeys\tpass\t0.00\n"+mod+"/s\tTestLight\tpass\t2.00\n"+mod+"/s\tTestLighter\tpass\t1.00\n"+
			mod+"/s\t\tpass\t524.00\n")},
	})
	if got, want := dataRows(out["test-shares.tsv"]), []string{"s\tTestLight\t2\t0\t2.26", "s\tTestLighter\t1\t0\t1.13", "s\tTestSecretKeys\t521\t0\t520.61"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-shares rows %q, want %q (the parallel subtests hold the time)", got, want)
	}
	if got, want := dataRows(out[shardplan.TestTestsTable]), []string{"s\tTestLight\t2\t0\t2.00", "s\tTestLighter\t1\t0\t1.00", "s\tTestSecretKeys\t1\t0\t0.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("v1 test-tests rows %q, want %q (the v1 form stays)", got, want)
	}
}

// CHAOS-15209 S3c (D2): a share row is the test's part of its go test's wall, w * e / E, so the shares of one leg's part sum
// to its package seconds (two go test calls on one leg add up), however much the tests overlap. A race share takes the
// race rule: the largest value, rounded up.
func TestWeightsMergeSharesOfOneGoTestSumToItsWall(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Rsplits:  tbl("rsplits.tsv", "r\t2\n"),
		Packages: rootPackages("r", "s"),
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-2", mod+"/s\tTestA\tpass\t90\n"+mod+"/s\tTestB\tpass\t90\n"+mod+"/s\tTestC/sub\tpass\t120\n"+
				mod+"/s\tTestC\tpass\t0.5\n"+mod+"/s\t\tpass\t60\n"+mod+"/s\t\tpass\t40\n"),
			passedLeg("test-2-of-2", mod+"/s\tTestD\tpass\t10\n"+mod+"/s\t\tpass\t20\n"),
			passedLeg("race-1-of-1", mod+"/r\tTestR\tpass\t8.5\n"+mod+"/r\tTestQ/sub\tpass\t3\n"+mod+"/r\t\tpass\t9\n"),
		},
	})
	want := map[string][]string{
		shardplan.TestSharesTable: {"s\tTestA\t30\t0\t30.00", "s\tTestB\t30\t0\t30.00", "s\tTestC\t40\t0\t40.00", "s\tTestD\t20\t0\t20.00"},
		shardplan.RaceSharesTable: {"r\tTestQ\t3\t0\t2.35", "r\tTestR\t7\t0\t6.65"},
	}
	for name, rows := range want {
		if got := dataRows(out[name]); !reflect.DeepEqual(got, rows) {
			t.Errorf("%s rows %q, want %q", name, got, rows)
		}
		if !strings.HasPrefix(out[name], "# shard-weights v2 "+name+" ") {
			t.Errorf("%s does not start with its v2 header line: %q", name, out[name])
		}
	}
}

// CHAOS-15209 S3c (G1): the previous shares predict each passed leg's part of a measured split package. The part of leg 6 of
// run 48867620892 (rows 31 s, wall 524 s) is far out of the band: the streak drops to 0 and the ratio joins the window.
func TestWeightsMergeValidationFailsAPartPredictedAtATenthOfItsWall(t *testing.T) {
	t.Parallel()
	out := mergeWeights(t, shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t6\n"),
		Packages: rootPackages("s"),
		Prev: map[string]string{
			shardplan.TestSharesTable:     "s\tTestSecretKeys\t1\t0\t0.00\ns\tTestLight\t30\t0\t30.00\n",
			shardplan.TestValidationTable: "s\tyes\t3\t0\t1.00\n",
		},
		Legs: []shardplan.WeightsLeg{passedLeg("test-6-of-13", mod+"/s\tTestSecretKeys/classified\tpass\t460\n"+
			mod+"/s\tTestSecretKeys\tpass\t0\n"+mod+"/s\tTestLight\tpass\t30\n"+mod+"/s\t\tpass\t524\n")},
	})
	if got, want := dataRows(out[shardplan.TestValidationTable]), []string{"s\tno\t0\t0\t1.00,16.90"}; !reflect.DeepEqual(got, want) {
		t.Errorf("test-validation rows %q, want %q", got, want)
	}
	if !strings.HasPrefix(out[shardplan.TestValidationTable], "# shard-weights v2 "+shardplan.TestValidationTable+" ") {
		t.Errorf("test-validation does not start with its v2 header line: %q", out[shardplan.TestValidationTable])
	}
}

// CHAOS-15209 S3c (G1): a split package is ok only after ValidationMinStreak measured merges in a row passed; the first merge
// has no previous shares (nothing predicted), and one part out of the band starts the count again.
func TestWeightsMergeValidationNeedsThreeCleanMerges(t *testing.T) {
	t.Parallel()
	c := shardplan.WeightsConfig{Mod: mod, Splits: tbl("splits.tsv", "s\t2\n"), Packages: rootPackages("s")}
	clean := passedLeg("test-1-of-1", mod+"/s\tTestA\tpass\t60\n"+mod+"/s\tTestB\tpass\t40\n"+mod+"/s\t\tpass\t100\n")
	wants := []string{"s\tno\t0\t0\t999.99", "s\tno\t1\t0\t999.99,1.00", "s\tno\t2\t0\t999.99,1.00,1.00", "s\tyes\t3\t0\t999.99,1.00,1.00,1.00"}
	for i, want := range wants {
		c.Legs = []shardplan.WeightsLeg{clean}
		c.Prev = mergeWeights(t, c)
		if got := dataRows(c.Prev[shardplan.TestValidationTable]); !reflect.DeepEqual(got, []string{want}) {
			t.Fatalf("merge %d: test-validation rows %q, want %q", i+1, got, want)
		}
	}
	c.Legs = []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/s\tTestA\tpass\t240\n"+mod+"/s\tTestB\tpass\t160\n"+mod+"/s\t\tpass\t400\n")}
	if got, want := dataRows(mergeWeights(t, c)[shardplan.TestValidationTable]), []string{"s\tno\t0\t0\t999.99,1.00,1.00,1.00,4.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("slow merge: test-validation rows %q, want %q", got, want)
	}
}

// CHAOS-15209 S3c (G1): a part whose tests had no previous share row for more than ValidationMissSeconds and
// ValidationMissShare of its wall fails, even with its wall in the band; a few seconds of new tests pass.
func TestWeightsMergeValidationCountsTheTimeOfUnrowedTests(t *testing.T) {
	t.Parallel()
	c := shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Packages: rootPackages("s"),
		Prev: map[string]string{
			shardplan.TestSharesTable:     "s\tTestA\t60\t0\t60.00\n",
			shardplan.TestValidationTable: "s\tyes\t3\t0\t1.00\n",
		},
		Legs: []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/s\tTestA\tpass\t60\n"+mod+"/s\tTestNew\tpass\t40\n"+mod+"/s\t\tpass\t100\n")},
	}
	if got, want := dataRows(mergeWeights(t, c)[shardplan.TestValidationTable]), []string{"s\tno\t0\t0\t1.00,1.67"}; !reflect.DeepEqual(got, want) {
		t.Errorf("40 s unrowed: test-validation rows %q, want %q", got, want)
	}
	c.Legs = []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/s\tTestA\tpass\t96\n"+mod+"/s\tTestTiny\tpass\t4\n"+mod+"/s\t\tpass\t100\n")}
	if got, want := dataRows(mergeWeights(t, c)[shardplan.TestValidationTable]), []string{"s\tyes\t4\t0\t1.00,1.67"}; !reflect.DeepEqual(got, want) {
		t.Errorf("4 s unrowed: test-validation rows %q, want %q", got, want)
	}
}

// CHAOS-15209 S3c (G1): a split package a dropped leg ran is not checked: its validation row keeps its streak and ages by one
// (ok only up to ValidationMaxAge), its shares age too. A row of a package that is no longer split is dropped.
func TestWeightsMergeValidationAgesAPackageADroppedLegRan(t *testing.T) {
	t.Parallel()
	c := shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Packages: rootPackages("s", "was"),
		Prev: map[string]string{
			shardplan.TestSharesTable:     "s\tTestA\t50\t0\t50.00\n",
			shardplan.TestValidationTable: "s\tyes\t3\t0\t1.00\nwas\tyes\t3\t0\t1.00\n",
		},
		Legs: []shardplan.WeightsLeg{
			passedLeg("test-1-of-2", mod+"/s\tTestA\tpass\t50\n"+mod+"/s\t\tpass\t50\n"),
			{Name: "test-2-of-2", Outcome: "failure"},
		},
	}
	out := mergeWeights(t, c)
	if got, want := dataRows(out[shardplan.TestValidationTable]), []string{"s\tyes\t3\t1\t1.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("one dropped merge: test-validation rows %q, want %q", got, want)
	}
	if got, want := dataRows(out[shardplan.TestSharesTable]), []string{"s\tTestA\t50\t1\t50.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("one dropped merge: test-shares rows %q, want %q", got, want)
	}
	c.Prev = out
	if got, want := dataRows(mergeWeights(t, c)[shardplan.TestValidationTable]), []string{"s\tno\t3\t2\t1.00"}; !reflect.DeepEqual(got, want) {
		t.Errorf("two dropped merges: test-validation rows %q, want %q", got, want)
	}
}

// CHAOS-15209 S3c review r1 P2-1: the validation sums the shares of the unrowed tests in test-name order, so a sum at the
// miss limit (0.1 + 0.1 + 4.8 of a 100 s part = max(5 s, 5 %)) gives the same streak on every merge of the same input.
func TestWeightsMergeValidationIsTheSameOnEveryMergeOfOneInput(t *testing.T) {
	t.Parallel()
	c := shardplan.WeightsConfig{
		Mod:      mod,
		Splits:   tbl("splits.tsv", "s\t2\n"),
		Packages: rootPackages("s"),
		Prev:     map[string]string{shardplan.TestSharesTable: "s\tTestA\t95\t0\t95.00\n"},
		Legs: []shardplan.WeightsLeg{passedLeg("test-1-of-1", mod+"/s\t\tpass\t100\n"+mod+"/s\tTestA\tpass\t95\n"+
			mod+"/s\tTestB\tpass\t0.1\n"+mod+"/s\tTestC\tpass\t0.1\n"+mod+"/s\tTestD\tpass\t4.8\n")},
	}
	first := mergeWeights(t, c)[shardplan.TestValidationTable]
	for i := 0; i < 200; i++ {
		if got := mergeWeights(t, c)[shardplan.TestValidationTable]; got != first {
			t.Fatalf("merge %d of one input: test-validation %q, the first merge wrote %q", i+2, got, first)
		}
	}
}
