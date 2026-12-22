package testshard_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-10498: a plain test leg fails when one of its packages ran 45 s or more and has no row in ci/go_test_weights.tsv (a
// package with no row weighs 1, so it unbalances the shards unseen), and the failure prints the row to paste. Headroom: from 30 s up
// to 45 s the guard only warns (rc 0) and prints the row, so a package near the line does not flip by runner load.

// guardShard is the test leg these guard cells use: the last one, which the plan fills with light packages (some with no weights
// row). The first leg can hold just the heaviest split part and two packages.
const guardShard = shardCount

// unweightedPackage is a package of the shard's root-module plan with no weights row, and its key.
func unweightedPackage(t *testing.T, shard, count int) (string, string) {
	t.Helper()
	mod, _ := goList(t)
	weighted := map[string]bool{}
	for _, r := range weightRows(t) {
		weighted[r.pkg] = true
	}
	for _, pkg := range shardPlan(t, shard, count) {
		if key := keyOf(mod, pkg); !weighted[key] {
			return pkg, key
		}
	}
	t.Fatalf("shard %d/%d holds no package without a weights row", shard, count)
	return "", ""
}

func unweightedGuard(t *testing.T, env []string, shard int, log string) (string, error) {
	t.Helper()
	return unweightedGuardAt(t, env, shard, shardCount, writeLog(t, log))
}

func unweightedGuardAt(t *testing.T, env []string, shard, count int, path string) (string, error) {
	t.Helper()
	_, errs, err := checkGo(t, env, "test-shard-unweighted-guard", fmt.Sprint(shard), fmt.Sprint(count), path)
	return errs, err
}

// coverLog is the go test log of a whole shard: a fast "ok" line for every package of its plan (all modules), except the packages in
// times, whose third field is the given text ("30.000s", "(cached)"). The guard needs a summary line per package to prove coverage.
func fullPlan(t *testing.T, shard, count int) []string {
	t.Helper()
	out, errs, err := checkGo(t, nil, "test-shard-plan", fmt.Sprint(shard), fmt.Sprint(count))
	if err != nil {
		t.Fatalf("test-shard-plan %d %d: %v\n%s", shard, count, err, errs)
	}
	var pkgs []string
	seen := map[string]bool{}
	for _, l := range strings.Split(out, "\n") {
		// A split package (ci/go_test_splits.tsv) has one plan line per part in the shard and one summary line per go test.
		if f := strings.Split(l, "\t"); (len(f) == 3 || len(f) == 5) && !seen[f[1]] {
			seen[f[1]] = true
			pkgs = append(pkgs, f[1])
		}
	}
	return pkgs
}

func coverLog(t *testing.T, shard, count int, times map[string]string) string {
	t.Helper()
	var b strings.Builder
	for _, pkg := range fullPlan(t, shard, count) {
		tm := "0.010s"
		if v, ok := times[pkg]; ok {
			tm = v
		}
		fmt.Fprintf(&b, "ok  \t%s\t%s\n", pkg, tm)
	}
	return b.String()
}

func TestTheUnweightedThresholdIsReadFromTheEnvironment(t *testing.T) {
	t.Parallel()
	pkg, _ := unweightedPackage(t, guardShard, shardCount)
	env := []string{"DEV_HEALTH_GO_TEST_UNWEIGHTED_SLOW_SECONDS=5", "DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS=10"}
	if errs, err := unweightedGuard(t, env, guardShard, coverLog(t, guardShard, shardCount, map[string]string{pkg: "6s"})); err != nil || !strings.Contains(errs, "unweighted-slow-warning: "+pkg+" took 6s") {
		t.Errorf("SLOW=5 FAIL=10: a 6 s unweighted package must warn and pass: err=%v\n%s", err, errs)
	}
	if _, err := unweightedGuard(t, env, guardShard, coverLog(t, guardShard, shardCount, map[string]string{pkg: "10s"})); err == nil {
		t.Error("SLOW=5 FAIL=10: a 10 s unweighted package passed")
	}
}

// A selection smaller than the leg count leaves some legs no package: such a leg passes with an empty log. A log with content
// and no plan fails, and so does an empty shard that no selection explains.
func TestAShardTheSelectionLeavesEmptyPassesTheUnweightedGuard(t *testing.T) {
	t.Parallel()
	env := []string{"GO_QUALITY_SELECTION_FILE=" + providersyncWrite(t, "selection.txt", "AFFECTED 1\ninternal/cigates/shardplan\n")}
	shard := 0
	for i := shardCount; i > 0 && shard == 0; i-- {
		out, errs, err := checkGo(t, env, "test-shard-plan", fmt.Sprint(i), fmt.Sprint(shardCount))
		if err != nil {
			t.Fatalf("test-shard-plan %d %d: %v\n%s", i, shardCount, err, errs)
		}
		// A plan line has tabs; the module header above the plan has none.
		if !strings.Contains(out, "\t") {
			shard = i
		}
	}
	if shard == 0 {
		t.Fatal("a selection of one package left no shard empty")
	}
	out, errs, err := checkGo(t, env, "test-shard-unweighted-guard", fmt.Sprint(shard), fmt.Sprint(shardCount), writeLog(t, ""))
	if err != nil || !strings.Contains(out, "leaves this shard no package") {
		t.Errorf("an empty selected shard with an empty log: err=%v, want a pass that says so\n%s%s", err, out, errs)
	}
	if errs, err := unweightedGuardAt(t, env, shard, shardCount, writeLog(t, "ok  \tm/p\t0.010s\n")); err == nil {
		t.Errorf("an empty selected shard whose log holds a package passed\n%s", errs)
	}
	if errs, err := unweightedGuardAt(t, nil, 9999, 9999, writeLog(t, "")); err == nil || !strings.Contains(errs, "selected zero packages") {
		t.Errorf("an empty shard with no selection: err=%v, want the zero-package failure\n%s", err, errs)
	}
}

// Executed through the real test leg: the leg's own go test output (the stand-in prints it) with an unweighted package of the
// shard at 45 s fails `ci-leg test`, before the wall-time guard; the same output at 31 s or 29 s passes.
func TestATestLegFailsOnAnUnweightedSlowPackageOfItsOwnLog(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, 350, 350)
	for _, c := range []struct {
		seconds string
		fail    bool
	}{{"45.2s", true}, {"31.2s", false}, {"29.0s", false}} {
		out := writeLog(t, coverLog(t, 350, 350, map[string]string{pkg: c.seconds}))
		r := runCheckGo(t, []string{"FAKE_GO_TEST_STDOUT=" + out}, false, "ci-leg", "test", "350", "350")
		if c.fail && (r.Err == nil || !strings.Contains(r.Stderr, "\n"+key+"\t45\n")) {
			t.Errorf("%s: the leg did not fail with the row %q: err=%v\n%s", c.seconds, key+"\t45", r.Err, r.Stderr)
		}
		if !c.fail && r.Err != nil {
			t.Errorf("%s: the leg failed: %v\n%s", c.seconds, r.Err, r.Stderr)
		}
	}
}

// A leg whose go test run failed still names the unweighted slow package it saw and prints the row to paste; the leg stays red,
// and the partial log does not add a coverage complaint.
func TestAFailedGoTestRunStillPrintsTheUnweightedRow(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	out := writeLog(t, "FAIL\t"+pkg+"\t45.2s\n")
	r := runCheckGo(t, []string{"FAKE_GO_TEST_STDOUT=" + out}, true, "ci-leg", "test", fmt.Sprint(guardShard), fmt.Sprint(shardCount))
	if r.Err == nil {
		t.Fatalf("the leg passed although go test failed")
	}
	if !strings.Contains(r.Stderr, "\n"+key+"\t45\n") {
		t.Errorf("the failed leg did not print the row %q:\n%s", key+"\t45", r.Stderr)
	}
	if strings.Contains(r.Stderr, "no summary line") {
		t.Errorf("a failed run's partial log drew a coverage complaint:\n%s", r.Stderr)
	}
	bad := writeLog(t, "FAIL\t"+pkg+"\t5s\n")
	if r := runCheckGo(t, []string{"FAKE_GO_TEST_STDOUT=" + bad}, true, "ci-leg", "test", fmt.Sprint(guardShard), fmt.Sprint(shardCount)); r.Err == nil || strings.Contains(r.Stderr, "unweighted-slow-package") {
		t.Errorf("a failed run with a fast package: err=%v\n%s", r.Err, r.Stderr)
	}
}

// Each package the main test legs measured at 20 s or more (main run 39606646375) has a row: the guard is green on main.
func TestThePackagesMeasuredHeavyOnMainHaveRows(t *testing.T) {
	t.Parallel()
	weighted := map[string]bool{}
	for _, r := range weightRows(t) {
		weighted[r.pkg] = true
	}
	for _, key := range []string{"internal/cigates/outboundtransport", "internal/cigates/raceunweighted",
		"internal/syncdispatchruntime", "internal/testsupport/venueoracle/goldenhygiene", "internal/queryapiservice",
		"internal/auth/contracts", "internal/cigates/affected",
		"internal/storage/clickhouse", "internal/cigates/docstools", "internal/platform/tracing"} {
		if !weighted[key] {
			t.Errorf("%s ran >= 20 s in a main test leg and has no row in ci/go_test_weights.tsv", key)
		}
	}
}

// The warning reaches the Actions UI: a ::warning:: annotation and a step-summary row with the package and the row; no failure.
func TestTheWarnTierWritesAnAnnotationAndAStepSummaryRow(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	summary := filepath.Join(t.TempDir(), "summary.md")
	errs, err := unweightedGuard(t, []string{"GITHUB_STEP_SUMMARY=" + summary}, guardShard, coverLog(t, guardShard, shardCount, map[string]string{pkg: "31.000s"}))
	if err != nil {
		t.Fatalf("the guard failed in the warn tier: %v\n%s", err, errs)
	}
	if !strings.Contains(errs, "::warning::") {
		t.Errorf("no ::warning:: annotation: %s", errs)
	}
	b, rerr := os.ReadFile(summary)
	if rerr != nil || !strings.Contains(string(b), pkg) || !strings.Contains(string(b), key+"\t31") {
		t.Errorf("the step summary lacks the package and the row: err=%v\n%s", rerr, b)
	}
}

// CHAOS-15209 S3b: with the shard-weights artifact read (DEV_HEALTH_SHARD_WEIGHTS_DIR, the unpacked artifact), the plan weighs a
// package by its artifact row and a slow package with no row anywhere only warns ("unmeasured"); with no artifact the guard
// and the plan are what they were.

// artifactDir writes an unpacked shard-weights artifact (v1/ tables, synthetic rows "key<TAB>weight<TAB>age<TAB>values").
func artifactDir(t *testing.T, pkgRows string) string {
	t.Helper()
	return artifactDirWithTests(t, pkgRows, "")
}

func artifactDirWithTests(t *testing.T, pkgRows, testRows string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, rows := range map[string]string{"test-packages.tsv": pkgRows, "test-tests.tsv": testRows, "race-tests.tsv": ""} {
		if err := os.WriteFile(filepath.Join(dir, "v1", name), []byte("# shard-weights v1 (synthetic)\n"+rows), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestTheTestPlanWeighsAPackageByTheArtifactTable(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	noPins := filepath.Join(t.TempDir(), "pins.tsv")
	if err := os.WriteFile(noPins, []byte("# no pin: the weights alone place the packages\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	first := func(env []string) string {
		out, errs, err := checkGo(t, append(env, "GO_TEST_PINS="+noPins), "test-shard-plan", "1", "2")
		if err != nil {
			t.Fatalf("test-shard-plan 1 2: %v\n%s", err, errs)
		}
		for _, l := range strings.Split(out, "\n") {
			if f := strings.Split(l, "\t"); len(f) >= 3 && f[0] == "." {
				return f[1]
			}
		}
		return ""
	}
	if got := first(nil); got == pkg {
		t.Fatalf("%s is the first package of shard 1/2 with no artifact: the cell proves nothing", pkg)
	}
	if got := first([]string{"DEV_HEALTH_SHARD_WEIGHTS_DIR=" + artifactDir(t, key+"\t5000\t0\t5000.00\n")}); got != pkg {
		t.Errorf("shard 1/2 starts with %s, want %s: its artifact row (5000 s) is the heaviest weight of the plan", got, pkg)
	}
}

func TestAnUnmeasuredSlowPackageWarnsAndPassesWhenTheArtifactIsRead(t *testing.T) {
	t.Parallel()
	mod, _ := goList(t)
	weighted := map[string]bool{}
	for _, r := range weightRows(t) {
		weighted[r.pkg] = true
	}
	env := []string{"DEV_HEALTH_SHARD_WEIGHTS_DIR=" + artifactDir(t, "some/other/package\t5\t0\t5.00\n")}
	// The artifact moves the weights of the plan (a package with no row weighs 20), so the leg's log is built from the plan under it.
	planOut, planErrs, planErr := checkGo(t, env, "test-shard-plan", fmt.Sprint(guardShard), fmt.Sprint(shardCount))
	if planErr != nil {
		t.Fatalf("test-shard-plan under the artifact: %v\n%s", planErr, planErrs)
	}
	var pkg string
	var b strings.Builder
	seen := map[string]bool{}
	for _, l := range strings.Split(planOut, "\n") {
		f := strings.Split(l, "\t")
		if (len(f) != 3 && len(f) != 5) || seen[f[1]] {
			continue
		}
		seen[f[1]] = true
		if pkg == "" && f[0] == "." && !weighted[keyOf(mod, f[1])] {
			pkg = f[1]
		}
	}
	if pkg == "" {
		t.Fatalf("shard %d/%d under the artifact holds no root package without a weights row", guardShard, shardCount)
	}
	for _, l := range strings.Split(planOut, "\n") {
		if f := strings.Split(l, "\t"); (len(f) == 3 || len(f) == 5) && seen[f[1]] {
			seen[f[1]] = false
			tm := "0.010s"
			if f[1] == pkg {
				tm = "68.000s"
			}
			fmt.Fprintf(&b, "ok  \t%s\t%s\n", f[1], tm)
		}
	}
	errs, err := unweightedGuard(t, env, guardShard, b.String())
	if err != nil || !strings.Contains(errs, "unmeasured: "+pkg) {
		t.Errorf("a package of 68 s with no row anywhere, the artifact read: err=%v, want exit 0 and an unmeasured line\n%s", err, errs)
	}
	plain, _ := unweightedPackage(t, guardShard, shardCount)
	if errs, err := unweightedGuard(t, nil, guardShard, coverLog(t, guardShard, shardCount, map[string]string{plain: "68.000s"})); err == nil || !strings.Contains(errs, "unweighted-slow-package: "+plain) {
		t.Errorf("the same slow package with no artifact: err=%v, want the hard fail of today\n%s", err, errs)
	}
}
