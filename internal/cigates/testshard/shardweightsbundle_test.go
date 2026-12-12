package testshard_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-15209 S3b part B: a test or race leg reads the shard-weights bundle the plan job uploaded and the leg downloaded
// (DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR, with the plan job's _SHA256 and _RECEIPT). A bundle that is not there (the download
// failed or the plan job found no artifact) leaves the committed tables in charge with a warning; a bundle whose digest differs
// fails the leg. Every name and number here is synthetic.

const bundleFetchStub = `#!/usr/bin/env bash
set -eu
mkdir -p "$2"
cp -R "${STUB_SRC}/." "$2/"
printf 'shard-weights %s 4242\n' "$1"
`

// handoffBundle packs the rows with the real ci/shard_weights_handoff.sh pack and returns the bundle directory and its digest.
func handoffBundle(t *testing.T, pkgRows string) (string, string) {
	t.Helper()
	return handoffBundleWithTests(t, pkgRows, "")
}

func handoffBundleWithTests(t *testing.T, pkgRows, testRows string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	stub := filepath.Join(dir, "fetch.sh")
	if err := os.WriteFile(stub, []byte(bundleFetchStub), 0o755); err != nil {
		t.Fatal(err)
	}
	bundleDir, outFile := filepath.Join(dir, "bundle"), filepath.Join(dir, "github_output")
	_, errs, err := run(t, []string{"SHARD_WEIGHTS_FETCH=" + stub, "STUB_SRC=" + artifactDirWithTests(t, pkgRows, testRows), "GITHUB_OUTPUT=" + outFile, "TMPDIR=" + dir},
		"bash", "ci/shard_weights_handoff.sh", "pack", "0123456789abcdef0123456789abcdef01234567", bundleDir)
	if err != nil {
		t.Fatalf("pack: %v\n%s", err, errs)
	}
	b, _ := os.ReadFile(outFile)
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "sha256="); ok && len(v) == 64 {
			return bundleDir, v
		}
	}
	t.Fatalf("pack wrote no sha256 output: %q", b)
	return "", ""
}

func bundleEnv(dir, sha string) []string {
	return []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + dir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + sha, "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=shard-weights 0123456789abcdef0123456789abcdef01234567 4242"}
}

func firstPackageOfShardOne(t *testing.T, env []string) string {
	t.Helper()
	noPins := filepath.Join(t.TempDir(), "pins.tsv")
	if err := os.WriteFile(noPins, []byte("# no pin: the weights alone place the packages\n"), 0o644); err != nil {
		t.Fatal(err)
	}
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

func TestALegPlansFromTheDownloadedShardWeightsBundle(t *testing.T) {
	t.Parallel()
	pkg, key := unweightedPackage(t, guardShard, shardCount)
	if got := firstPackageOfShardOne(t, nil); got == pkg {
		t.Fatalf("%s is the first package of shard 1/2 with no bundle: the cell proves nothing", pkg)
	}
	dir, sha := handoffBundle(t, key+"\t5000\t0\t5000.00\n")
	if got := firstPackageOfShardOne(t, bundleEnv(dir, sha)); got != pkg {
		t.Errorf("shard 1/2 starts with %s, want %s: its bundle row (5000 s) is the heaviest weight of the plan", got, pkg)
	}
}

// CHAOS-15209 S3b part B (labelled run 48867620892, test-6-of-13, SPLIT-WALLS.md): the hand-off carries the package table only. A fetched artifact
// whose test rows are extreme (1, 20001 or 40001 s for the committed rows of a split package in turn) and whose package table repeats the
// committed weight of every package must plan exactly as the committed tables plan, shards 1 to 4 of 4. The plan lines are not
// sensitive to the cut rows on this tree (the red proof of "no test row is read" is carried by the weights-effective and hand-off
// cells); this cell pins that the whole leg path, bundle to plan, changes nothing but the package weights.
func TestAPackageOnlyBundleLeavesTheSplitPartsWhereTheCommittedRowsPutThem(t *testing.T) {
	t.Parallel()
	read := func(b []byte, err error) []string {
		if err != nil {
			t.Fatal(err)
		}
		var rows []string
		for _, l := range strings.Split(string(b), "\n") {
			if l != "" && !strings.HasPrefix(l, "#") {
				rows = append(rows, l)
			}
		}
		return rows
	}
	// The package table repeats the committed weight of every package of the plan (1 where the committed table has none), so that the
	// only difference between the two runs is the artifact test rows.
	committed := map[string]string{}
	for _, l := range read(os.ReadFile(filepath.Join(repoRoot(t), "ci", "go_test_weights.tsv"))) {
		if f := strings.Split(l, "\t"); len(f) == 2 {
			committed[f[0]] = f[1]
		}
	}
	var pkgRows, testRows strings.Builder
	all, errs, err := checkGo(t, nil, "test-shard-plan", "1", "1")
	if err != nil {
		t.Fatalf("test-shard-plan 1 1: %v\n%s", err, errs)
	}
	for _, l := range strings.Split(all, "\n") {
		if f := strings.Split(l, "\t"); len(f) >= 3 && f[0] == "." {
			w := "1"
			if c, ok := committed[f[2]]; ok {
				w = c
			}
			pkgRows.WriteString(f[2] + "\t" + w + "\t0\t" + w + ".00\n")
		}
	}
	split := ""
	for _, l := range read(os.ReadFile(filepath.Join(repoRoot(t), "ci", "go_test_splits.tsv"))) {
		if k := strings.Split(l, "\t")[0]; strings.HasPrefix(k, "internal/") {
			split = k
			break
		}
	}
	for _, l := range read(os.ReadFile(filepath.Join(repoRoot(t), "ci", "go_test_split_weights.tsv"))) {
		if f := strings.Split(l, "\t"); len(f) == 3 && f[0] == split {
			w := fmt.Sprint(1 + 20000*(strings.Count(testRows.String(), "\n")%3))
			testRows.WriteString(f[0] + "\t" + f[1] + "\t" + w + "\t0\t" + w + ".00\n")
		}
	}
	if testRows.Len() == 0 {
		t.Fatalf("no committed split row of %s: the cell proves nothing", split)
	}
	dir, sha := handoffBundleWithTests(t, pkgRows.String(), testRows.String())
	noPins := filepath.Join(t.TempDir(), "pins.tsv")
	if err := os.WriteFile(noPins, []byte("# no pin: the weights alone place the packages\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []string{"1", "2", "3", "4"} {
		want, errs, err := checkGo(t, []string{"GO_TEST_PINS=" + noPins}, "test-shard-plan", shard, "4")
		if err != nil {
			t.Fatalf("committed plan %s/4: %v\n%s", shard, err, errs)
		}
		got, errs, err := checkGo(t, append(bundleEnv(dir, sha), "GO_TEST_PINS="+noPins), "test-shard-plan", shard, "4")
		if err != nil {
			t.Fatalf("bundle plan %s/4: %v\n%s", shard, err, errs)
		}
		if got != want {
			t.Errorf("shard %s/4 with a package-only bundle plans differently from the committed rows:\n%s\nwant:\n%s", shard, got, want)
		}
	}
}

// With no plan digest (the plan job found no artifact) a leg that finds no bundle plans from the committed tables, with a warning.
func TestAMissingShardWeightsBundleLeavesTheCommittedTablesInChargeWithAWarning(t *testing.T) {
	t.Parallel()
	want := firstPackageOfShardOne(t, nil)
	for name, dir := range map[string]string{"an empty bundle directory": t.TempDir(), "no bundle directory": filepath.Join(t.TempDir(), "absent")} {
		noPins := filepath.Join(t.TempDir(), "pins.tsv")
		if err := os.WriteFile(noPins, []byte("# no pin\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, errs, err := checkGo(t, append(bundleEnv(dir, ""), "GO_TEST_PINS="+noPins), "test-shard-plan", "1", "2")
		if err != nil {
			t.Fatalf("%s: the leg failed: %v\n%s", name, err, errs)
		}
		if !strings.Contains(errs, "::warning") || !strings.Contains(errs, "committed") {
			t.Errorf("%s: no ::warning:: that names the committed tables: %q", name, errs)
		}
		if got := firstPackageOfShardOne(t, bundleEnv(dir, "")); got != want {
			t.Errorf("%s: shard 1/2 starts with %s, want %s (the committed plan)", name, got, want)
		}
	}
}

// CHAOS-15209 S3b part B (r2 P2-1): the plan job reported a digest, so the other legs of the run plan from the artifact; a leg that
// finds no bundle (a re-run after the retention, a failed download) must fail, not plan a partition of its own from the committed
// tables: two tables give two partitions and a package can be tested by no leg.
func TestALegWithADigestButNoBundleFailsInsteadOfPlanningFromTheCommittedTables(t *testing.T) {
	t.Parallel()
	sha := strings.Repeat("a", 64)
	for name, dir := range map[string]string{"an empty bundle directory": t.TempDir(), "no bundle directory": filepath.Join(t.TempDir(), "absent")} {
		// CHAOS-15209 S3c PR3b: the split list (the cut of the split parts, which reads the shares) fails the same way.
		for _, cmd := range [][]string{{"test-shard-plan", "1", "2"}, {"test-shard-split-list", "1", "2"}} {
			_, errs, err := checkGo(t, bundleEnv(dir, sha), cmd...)
			if err == nil || !strings.Contains(errs, "shard-weights bundle missing for digest aaaaaaaaaaaa: re-run the whole workflow, not failed jobs") {
				t.Errorf("%s, %s: exit err %v, stderr %q: a digest with no bundle must fail the leg and name the digest", name, cmd[0], err, errs)
			}
		}
	}
}

func TestAShardWeightsBundleWhoseDigestDiffersFailsTheLeg(t *testing.T) {
	t.Parallel()
	dir, sha := handoffBundle(t, "x\t5\t0\t5.00\n")
	flipped := sha[:63] + "0"
	if sha[63] == '0' {
		flipped = sha[:63] + "1"
	}
	_, errs, err := checkGo(t, bundleEnv(dir, flipped), "test-shard-plan", "1", "2")
	if err == nil || !strings.Contains(errs, "digest") {
		t.Fatalf("exit err %v, stderr %q: a digest that differs must fail the leg and name the digest", err, errs)
	}
}

// CHAOS-15209 S3b part B (labelled run 48863858274): shard_weights_init consumes the bundle variables, and the go commands a leg
// starts (the go test children, which run cells that call ci/check_go.sh themselves) must not inherit them: a cell that saw them
// planned from the artifact and printed the receipt into the stderr it compares.
const envRecordingGo = `#!/usr/bin/env bash
{ printf 'CALL %s\n' "$1"; env | LC_ALL=C sort; } >> "${ENV_LOG}"
exec "${REAL_GO}" "$@"
`

func TestTheShardWeightsEnvDoesNotReachTheGoChildrenOfALeg(t *testing.T) {
	t.Parallel()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go on PATH")
	}
	bin, envLog := t.TempDir(), filepath.Join(t.TempDir(), "go-env.log")
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(envRecordingGo), 0o755); err != nil {
		t.Fatal(err)
	}
	dir, sha := handoffBundle(t, "x\t5\t0\t5.00\n")
	env := append(bundleEnv(dir, sha), "ENV_LOG="+envLog, "REAL_GO="+realGo,
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, errs, err := checkGo(t, env, "test-shard-plan", "1", "2")
	if err != nil {
		t.Fatalf("test-shard-plan 1 2: %v\n%s", err, errs)
	}
	if !strings.Contains(errs, "shard-weights 0123456789abcdef0123456789abcdef01234567 4242") {
		t.Fatalf("no receipt line in stderr %q: init did not consume the bundle, the cell proves nothing", errs)
	}
	log, err := os.ReadFile(envLog)
	if err != nil || len(log) == 0 {
		t.Fatalf("the recording go ran no command (%v): the cell proves nothing", err)
	}
	// The script's own startup asks go env and go version before init runs; only the commands that plan, list, build or
	// test (the ones that can start a cell) are held to the rule.
	checked := 0
	for _, call := range strings.Split("\n"+string(log), "\nCALL ")[1:] {
		sub, env, _ := strings.Cut(call, "\n")
		if sub != "list" && sub != "build" && sub != "test" && sub != "vet" {
			continue
		}
		checked++
		for _, name := range []string{"DEV_HEALTH_SHARD_WEIGHTS_DIR", "DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR", "DEV_HEALTH_SHARD_WEIGHTS_SHA256",
			"DEV_HEALTH_SHARD_WEIGHTS_RECEIPT", "GO_TEST_WEIGHTS", "GO_TEST_SPLIT_WEIGHTS", "GO_RACE_SPLIT_WEIGHTS", "GO_TEST_LAX", "GO_RACE_LAX",
			"SHARD_WEIGHTS_READ", "TEST_DEFW"} {
			if strings.Contains("\n"+env, "\n"+name+"=") {
				t.Errorf("go %s inherited %s", sub, name)
			}
		}
	}
	if checked == 0 {
		t.Fatalf("no go list, build or test call was recorded: the cell proves nothing\n%s", log)
	}
}
