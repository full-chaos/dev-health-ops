package testshard_test

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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

// weightedPackage is a package of the shard's root-module plan that has a weights row.
func weightedPackage(t *testing.T, shard, count int) string {
	t.Helper()
	mod, _ := goList(t)
	weighted := map[string]bool{}
	for _, r := range weightRows(t) {
		weighted[r.pkg] = true
	}
	for _, pkg := range shardPlan(t, shard, count) {
		if weighted[keyOf(mod, pkg)] {
			return pkg
		}
	}
	t.Fatalf("shard %d/%d holds no weighted package", shard, count)
	return ""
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

func TestAnUnweightedPackageOf45SecondsFailsTheShardAndPrintsItsRow(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	errs, err := unweightedGuard(t, nil, guardShard, coverLog(t, guardShard, shardCount, map[string]string{pkg: "45.000s"}))
	if err == nil {
		t.Fatalf("an unweighted package at 45 s passed the guard")
	}
	for _, want := range []string{"unweighted-slow-package: " + pkg + " took 45s", "ci/go_test_weights.tsv", "\n" + key + "\t45\n"} {
		if !strings.Contains(errs, want) {
			t.Errorf("the failure lacks %q: %s", want, errs)
		}
	}
	if errs, err := unweightedGuard(t, nil, guardShard, coverLog(t, guardShard, shardCount, nil)+"FAIL\t"+pkg+"\t60.4s\n"); err == nil || !strings.Contains(errs, "\n"+key+"\t60\n") {
		t.Errorf("a FAIL line of an unweighted package at 60.4 s: err=%v, want the row %q\n%s", err, key+"\t60", errs)
	}
}

func TestTheUnweightedGuardPassesBelowTheThresholdAWeightedACachedAndAForeignPackage(t *testing.T) {
	t.Parallel()
	pkg, _ := unweightedPackage(t, guardShard, shardCount)
	other, _ := unweightedPackage(t, guardShard-1, shardCount)
	for name, log := range map[string]string{
		"29.999 s":                       coverLog(t, guardShard, shardCount, map[string]string{pkg: "29.999s"}),
		"44.999 s (warn tier)":           coverLog(t, guardShard, shardCount, map[string]string{pkg: "44.999s"}),
		"a weighted package at 900 s":    coverLog(t, guardShard, shardCount, map[string]string{weightedPackage(t, guardShard, shardCount): "900.000s"}),
		"cached":                         coverLog(t, guardShard, shardCount, map[string]string{pkg: "(cached)"}),
		"a package of another shard":     coverLog(t, guardShard, shardCount, nil) + "ok  \t" + other + "\t300s\n",
		"a package outside every module": coverLog(t, guardShard, shardCount, nil) + "ok  \tgithub.com/x/y\t300s\n",
		"a test's own output":            coverLog(t, guardShard, shardCount, nil) + "--- PASS: TestX (51.00s)\n    ok  \t" + pkg + "\t51s\n",
	} {
		if errs, err := unweightedGuard(t, nil, guardShard, log); err != nil {
			t.Errorf("%s: the guard failed: %v\n%s", name, err, errs)
		}
	}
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

func TestTheUnweightedGuardRefusesUnusableWeights(t *testing.T) {
	t.Parallel()
	empty := filepath.Join(t.TempDir(), "w.tsv")
	if err := os.WriteFile(empty, []byte("# no rows\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if errs, err := unweightedGuard(t, []string{"GO_TEST_WEIGHTS=" + empty}, guardShard, ""); err == nil || !strings.Contains(errs, "holds no row") {
		t.Errorf("an empty weights file: err=%v\n%s", err, errs)
	}
}

// The guard fails closed: whenever the log cannot prove that every package of the shard was measured, it refuses, with a message that
// says why. None of these logs holds a slow unweighted package, so a pass would be a false green.
func TestTheUnweightedGuardFailsClosedWhenItCannotProveCoverage(t *testing.T) {
	t.Parallel()
	pkgs := fullPlan(t, guardShard, shardCount)
	full := coverLog(t, guardShard, shardCount, nil)
	lines := strings.SplitAfter(full, "\n")
	for _, c := range []struct{ name, log, want string }{
		{"a zero-byte log", "", "holds no package summary line"},
		{"a log of build chatter only", "go: downloading x v1\n--- PASS: TestX (0.01s)\nPASS\n", "holds no package summary line"},
		{"a log of foreign packages only", "ok  \tgithub.com/x/y\t3s\n", "no summary line for " + fmt.Sprint(len(pkgs)) + " of"},
		{"a truncated log", strings.Join(lines[:len(lines)/2], ""), "no summary line for"},
		{"a log that lacks one package", strings.Join(append(append([]string{}, lines[:len(lines)-2]...), lines[len(lines)-1]), ""), "no summary line for 1 of " + fmt.Sprint(len(pkgs))},
		{"a build-failed package", strings.ReplaceAll(full, "ok  \t"+pkgs[0]+"\t0.010s", "FAIL\t"+pkgs[0]+" [build failed]"), "no summary line for 1 of"},
	} {
		errs, err := unweightedGuard(t, nil, guardShard, c.log)
		if err == nil {
			t.Errorf("%s: the guard passed", c.name)
			continue
		}
		if !strings.Contains(errs, c.want) {
			t.Errorf("%s: the failure lacks %q: %s", c.name, c.want, errs)
		}
	}
	if errs, err := unweightedGuard(t, nil, guardShard, full); err != nil {
		t.Errorf("the complete log failed: %v\n%s", err, errs)
	}
	dir := t.TempDir()
	for name, path := range map[string]string{"a missing path": filepath.Join(dir, "absent.log"), "a directory": dir} {
		if errs, err := unweightedGuardAt(t, nil, guardShard, shardCount, path); err == nil || !strings.Contains(errs, "readable file") {
			t.Errorf("%s: err=%v, want the readable-file refusal\n%s", name, err, errs)
		}
	}
	unreadable := writeLog(t, full)
	if err := os.Chmod(unreadable, 0); err != nil {
		t.Fatal(err)
	}
	if f, err := os.Open(unreadable); err == nil {
		f.Close()
	} else if errs, err := unweightedGuardAt(t, nil, guardShard, shardCount, unreadable); err == nil || !strings.Contains(errs, "readable file") {
		t.Errorf("an unreadable log: err=%v\n%s", err, errs)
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

// Weights rows are keyed by root-module package, and the weights-table test refuses any other key, so a nested module's package
// cannot be given a row: the guard names the package and says so instead of printing a row the table would reject.
func TestASlowNestedModulePackageIsNamedWithoutAnUnacceptableRow(t *testing.T) {
	t.Parallel()
	out, errs, err := checkGo(t, nil, "test-shard-plan", "1", fmt.Sprint(shardCount))
	if err != nil {
		t.Fatalf("test-shard-plan: %v\n%s", err, errs)
	}
	nested := ""
	for _, l := range strings.Split(out, "\n") {
		if f := strings.Split(l, "\t"); len(f) == 3 && f[0] != "." {
			nested = f[1]
			break
		}
	}
	if nested == "" {
		t.Skip("shard 1 holds no nested-module package")
	}
	errs, err = unweightedGuard(t, nil, 1, coverLog(t, 1, shardCount, map[string]string{nested: "45.000s"}))
	if err == nil {
		t.Fatalf("a nested-module package at 45 s passed the guard")
	}
	for _, want := range []string{"nested-module-slow-package: " + nested + " took 45s", "no row can be added", "root-module"} {
		if !strings.Contains(errs, want) {
			t.Errorf("the failure lacks %q: %s", want, errs)
		}
	}
	if strings.Contains(errs, "unweighted-slow-package") || strings.Contains(errs, "\t45\n") {
		t.Errorf("the failure prints a row the weights table would reject: %s", errs)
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

// Headroom: 30 s up to (not including) 45 s warns and passes; the warning names the package and the row to paste.
func TestAnUnweightedPackageBetween30And45SecondsWarnsAndPasses(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	for _, c := range []struct{ seconds, took, row string }{{"30.000s", "30s", "30"}, {"44.900s", "44.9s", "45"}} {
		errs, err := unweightedGuard(t, nil, guardShard, coverLog(t, guardShard, shardCount, map[string]string{pkg: c.seconds}))
		if err != nil {
			t.Errorf("%s: the guard failed in the warn tier: %v\n%s", c.seconds, err, errs)
		}
		for _, want := range []string{"unweighted-slow-warning: " + pkg + " took " + c.took, key + "\t" + c.row} {
			if !strings.Contains(errs, want) {
				t.Errorf("%s: the warning lacks %q: %s", c.seconds, want, errs)
			}
		}
		if strings.Contains(errs, "unweighted-slow-package") {
			t.Errorf("%s: the warn tier printed the failure text: %s", c.seconds, errs)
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

// A package of a nested module cannot take a row; in the warn tier it is named, with the reason, and the guard passes.
func TestAWarnTierNestedModulePackageIsNamedWithoutARow(t *testing.T) {
	t.Parallel()
	out, _, err := checkGo(t, nil, "test-shard-plan", "1", fmt.Sprint(shardCount))
	if err != nil {
		t.Fatal(err)
	}
	nested := ""
	for _, l := range strings.Split(out, "\n") {
		if f := strings.Split(l, "\t"); len(f) == 3 && f[0] != "." {
			nested = f[1]
			break
		}
	}
	if nested == "" {
		t.Skip("shard 1 holds no nested-module package")
	}
	errs, err := unweightedGuard(t, nil, 1, coverLog(t, 1, shardCount, map[string]string{nested: "35.000s"}))
	if err != nil || !strings.Contains(errs, "nested-module-slow-warning: "+nested+" took 35s") || !strings.Contains(errs, "no row can be added") {
		t.Errorf("a nested-module package at 35 s: err=%v\n%s", err, errs)
	}
}

// The fail threshold is fail-closed: below the warn threshold or not a whole number is refused with exit 2, never read as a default.
func TestTheFailThresholdIsValidated(t *testing.T) {
	t.Parallel()
	pkg, _ := unweightedPackage(t, guardShard, shardCount)
	log := coverLog(t, guardShard, shardCount, map[string]string{pkg: "1s"})
	for _, v := range []string{"29", "0", "abc", "45.5", "-1", "4 5"} {
		errs, err := unweightedGuard(t, []string{"DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS=" + v}, guardShard, log)
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 2 || !strings.Contains(errs, "fail threshold") {
			t.Errorf("DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS=%q: err=%v, want exit 2 naming the fail threshold\n%s", v, err, errs)
		}
	}
	if errs, err := unweightedGuard(t, []string{"DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS=30"}, guardShard, log); err != nil {
		t.Errorf("a fail threshold equal to the warn threshold must be accepted: %v\n%s", err, errs)
	}
}

// A truncated log is still exit 2 in the warn tier, and a leg whose go test run failed stays red while it warns.
func TestTheWarnTierKeepsTheFailClosedContracts(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	lines := strings.SplitAfter(coverLog(t, guardShard, shardCount, map[string]string{pkg: "40s"}), "\n")
	errs, err := unweightedGuard(t, nil, guardShard, strings.Join(lines[:len(lines)/2], ""))
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 2 || !strings.Contains(errs, "no summary line for") {
		t.Errorf("a truncated log with a warn-tier package: err=%v\n%s", err, errs)
	}
	out := writeLog(t, "FAIL\t"+pkg+"\t31.2s\n")
	r := runCheckGo(t, []string{"FAKE_GO_TEST_STDOUT=" + out}, true, "ci-leg", "test", fmt.Sprint(guardShard), fmt.Sprint(shardCount))
	if r.Err == nil || strings.Contains(r.Stderr, "unweighted-slow-package") || !strings.Contains(r.Stderr, key+"\t31") {
		t.Errorf("a failed go test run with a warn-tier package: err=%v\n%s", r.Err, r.Stderr)
	}
}

// A package that appears twice in a log (a rerun, -count=2) fails when ANY of its lines reaches the fail threshold, whatever line is first.
func TestAPackageWithAWarnLineAndALaterFailLineFails(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	for name, log := range map[string]string{
		"warn then fail": coverLog(t, guardShard, shardCount, map[string]string{pkg: "31.000s"}) + "ok  \t" + pkg + "\t50.000s\n",
		"fail then warn": coverLog(t, guardShard, shardCount, map[string]string{pkg: "50.000s"}) + "ok  \t" + pkg + "\t31.000s\n",
	} {
		errs, err := unweightedGuard(t, nil, guardShard, log)
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 1 || !strings.Contains(errs, "\n"+key+"\t50\n") {
			t.Errorf("%s: err=%v, want exit 1 with the row %q\n%s", name, err, key+"\t50", errs)
		}
	}
}

// CHAOS-13767: a main-push test leg runs with -coverprofile, so every summary line gains a fourth field
// ("coverage: 12.3% of statements"); the guard reads fields 1-3 and must neither miss a slow package nor refuse a fast one.
func TestTheUnweightedGuardReadsSummaryLinesThatCarryACoverageField(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	other := weightedPackage(t, guardShard, shardCount)
	withCover := func(log string) string {
		return regexp.MustCompile(`(?m)^(ok  \t[^\t]+\t[^\t\n]+)$`).ReplaceAllString(log, "$1\tcoverage: 12.3% of statements")
	}
	// With -coverprofile a package WITHOUT test files prints "<TAB>pkg<TAB><TAB>coverage: 0.0% of statements" and no "?" line.
	noTests := regexp.MustCompile(`(?m)^ok  \t(` + regexp.QuoteMeta(other) + `)\t[^\n]*$`)
	log := noTests.ReplaceAllString(withCover(coverLog(t, guardShard, shardCount, map[string]string{pkg: "45.000s"})), "\t$1\t\tcoverage: 0.0% of statements")
	errs, err := unweightedGuard(t, nil, guardShard, log)
	if err == nil || !strings.Contains(errs, "unweighted-slow-package: "+pkg+" took 45s") || !strings.Contains(errs, "\n"+key+"\t45\n") {
		t.Errorf("a 45 s package with a coverage field must still fail with its row: err=%v\n%s", err, errs)
	}
	if strings.Contains(errs, "no summary line") {
		t.Errorf("a no-test-files package in its coverage form was not read as a summary line:\n%s", errs)
	}
	if n := strings.Count(errs, "unweighted-slow-package:"); n != 1 {
		t.Errorf("only the slow package may be named (the fast ones carry a coverage field too), got %d:\n%s", n, errs)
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
