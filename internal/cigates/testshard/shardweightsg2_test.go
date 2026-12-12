package testshard_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// CHAOS-15209 S3c PR3b: a test leg plans a split package from the v2 shares of the bundle only when the package passed its
// checks (weights-effective -shares 1) and the run guard G2 keeps the shares (shardplan run-guard over the -walls of both
// plans). G2 is decided once per leg into a file whose first line names the bundle digest and the leg count, and every leg of
// one bundle reaches the same decision; an error of G2 fails the leg instead of falling back on its own. Every row is synthetic.

const g2Count = "13"

// g2SplitPackage is the first internal/ split package of ci/go_test_splits.tsv and its committed split rows (test, seconds).
func g2SplitPackage(t *testing.T) (string, [][2]string) {
	t.Helper()
	var key string
	for _, l := range dataLines(t, filepath.Join(repoRoot(t), "ci", "go_test_splits.tsv")) {
		if k := strings.Split(l, "\t")[0]; strings.HasPrefix(k, "internal/") {
			key = k
			break
		}
	}
	var rows [][2]string
	for _, l := range dataLines(t, filepath.Join(repoRoot(t), "ci", "go_test_split_weights.tsv")) {
		if f := strings.Split(l, "\t"); len(f) == 3 && f[0] == key {
			rows = append(rows, [2]string{f[1], f[2]})
		}
	}
	if key == "" || len(rows) < 3 {
		t.Fatalf("split package %q has %d committed rows: the cells prove nothing", key, len(rows))
	}
	return key, rows
}

func dataLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return out
}

// g2Bundle packs a bundle whose v2 shares give the split package key its committed tests in the reverse order of their
// weights (the heaviest committed test becomes the lightest share, so the cut moves), one value with two decimals, and a
// package row of total seconds; withV2 false packs the same package row with no v2 tables.
func g2Bundle(t *testing.T, key string, rows [][2]string, total float64, withV2 bool) (string, string) {
	t.Helper()
	sorted := append([][2]string(nil), rows...)
	sort.SliceStable(sorted, func(a, b int) bool { return atoi(sorted[a][1]) > atoi(sorted[b][1]) })
	var shares strings.Builder
	sum := 0.0
	for i := range sorted {
		sum += float64(i + 1)
	}
	for i, r := range sorted {
		v := total * float64(i+1) / sum
		if i == len(sorted)-1 {
			v += 0.25
		}
		w := int(v + 0.5)
		if w < 1 {
			w = 1
		}
		fmt.Fprintf(&shares, "%s\t%s\t%d\t0\t%.2f\n", key, r[0], w, v)
	}
	pkg := fmt.Sprintf("%s\t%.0f\t0\t%.2f\n", key, total, total)
	art := t.TempDir()
	files := map[string]string{"v1/test-packages.tsv": pkg, "v1/test-tests.tsv": "", "v1/race-tests.tsv": ""}
	if withV2 {
		files["v2/test-shares.tsv"] = shares.String()
		files["v2/test-validation.tsv"] = key + "\tyes\t3\t0\t1.00\n"
	}
	for name, text := range files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(art, name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(art, name), []byte("# synthetic\n"+text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return packArtifact(t, art)
}

func atoi(s string) int {
	n := 0
	fmt.Sscan(s, &n)
	return n
}

// packArtifact packs an unpacked artifact directory with the real ci/shard_weights_handoff.sh and returns the bundle dir and digest.
func packArtifact(t *testing.T, art string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	stub := filepath.Join(dir, "fetch.sh")
	if err := os.WriteFile(stub, []byte(bundleFetchStub), 0o755); err != nil {
		t.Fatal(err)
	}
	bundleDir, outFile := filepath.Join(dir, "bundle"), filepath.Join(dir, "github_output")
	if _, errs, err := run(t, []string{"SHARD_WEIGHTS_FETCH=" + stub, "STUB_SRC=" + art, "GITHUB_OUTPUT=" + outFile, "TMPDIR=" + dir},
		"bash", "ci/shard_weights_handoff.sh", "pack", "0123456789abcdef0123456789abcdef01234567", bundleDir); err != nil {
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

// g2Lines are the `shard-weights g2 ...` receipt lines of a leg's stderr.
func g2Lines(errs string) []string {
	var out []string
	for _, l := range strings.Split(errs, "\n") {
		if strings.HasPrefix(l, "shard-weights g2 ") {
			out = append(out, l)
		}
	}
	return out
}

// allSplitLists is the split list of every leg of g2Count in one ci/check_go.sh process (test-shard-split-list all, each leg in
// its own subshell, as the legs share nothing but the bundle and the tree).
func allSplitLists(t *testing.T, env []string) (string, string) {
	t.Helper()
	return splitList(t, env, "all")
}

func splitList(t *testing.T, env []string, shard string) (string, string) {
	t.Helper()
	out, errs, err := checkGo(t, env, "test-shard-split-list", shard, g2Count)
	if err != nil {
		t.Fatalf("test-shard-split-list %s %s: %v\n%s", shard, g2Count, err, errs)
	}
	return out, errs
}

func TestALegPlansTheValidatedSplitPackageFromItsShares(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	total := 0.0
	for _, r := range rows {
		total += float64(atoi(r[1]))
	}
	dir, sha := g2Bundle(t, key, rows, total, true)
	plain, digest := g2Bundle(t, key, rows, total, false)
	shares, errs := allSplitLists(t, bundleEnv(dir, sha))
	committed, _ := allSplitLists(t, bundleEnv(plain, digest))
	if !strings.Contains(errs, key+"\tartifact\tstreak 3 age 0") {
		t.Fatalf("no split-source row `%s artifact` in stderr:\n%s", key, errs)
	}
	if lines := g2Lines(errs); len(lines) == 0 || !strings.HasPrefix(lines[0], "shard-weights g2 shares ") {
		t.Fatalf("g2 receipts %q, want a `shard-weights g2 shares` line", lines)
	}
	if shares == committed {
		t.Errorf("the split parts of %s are where the committed rows put them: the shares did not cut the package", key)
	}
	if got, want := strings.Count(shares, "TEST-SPLIT-RUN "+key+" "), strings.Count(committed, "TEST-SPLIT-RUN "+key+" "); got != want {
		t.Errorf("the legs run %d test names of %s with the shares, %d with the committed rows: a name is lost or doubled", got, key, want)
	}
}

func TestG2IsTheSameForEveryLegOfOneBundle(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	total := 0.0
	for _, r := range rows {
		total += float64(atoi(r[1]))
	}
	dir, sha := g2Bundle(t, key, rows, total, true)
	all, errs := allSplitLists(t, bundleEnv(dir, sha))
	lines := g2Lines(errs)
	if len(lines) != 1 {
		t.Fatalf("the in-process legs: g2 receipts %q, want exactly one", lines)
	}
	// Two legs in processes of their own, one with another leg's job, attempt and temp directory: the same receipt (the decision,
	// both maxima and the sha12 of the chosen split table).
	for _, leg := range []struct {
		shard string
		extra []string
	}{{"1", nil}, {g2Count, []string{"GITHUB_JOB=other-leg", "GITHUB_RUN_ATTEMPT=2", "TMPDIR=" + t.TempDir()}}} {
		_, errs := splitList(t, append(bundleEnv(dir, sha), leg.extra...), leg.shard)
		got := g2Lines(errs)
		if len(got) != 1 {
			t.Fatalf("leg %s: g2 receipts %q, want exactly one", leg.shard, got)
		}
		lines = append(lines, got[0])
	}
	for _, l := range lines {
		if l != lines[0] {
			t.Fatalf("the legs of one bundle reached different G2 receipts:\n%s", strings.Join(lines, "\n"))
		}
	}
	names := map[string]int{}
	for _, l := range strings.Split(all, "\n") {
		if strings.HasPrefix(l, "TEST-SPLIT-RUN "+key+" ") {
			names[l]++
		}
	}
	for _, r := range rows {
		if n := names["TEST-SPLIT-RUN "+key+" "+r[0]]; n != 1 {
			t.Errorf("%s runs in %d legs, want exactly 1", r[0], n)
		}
	}
}

func TestALegFallsBackToCommittedSplitRowsWhenTheSharesPlanOver720(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	dir, sha := g2Bundle(t, key, rows, 20000, true)
	plain, digest := g2Bundle(t, key, rows, 20000, false)
	for _, shard := range []string{"1", "13"} {
		got, errs := splitList(t, bundleEnv(dir, sha), shard)
		want, _ := splitList(t, bundleEnv(plain, digest), shard)
		if lines := g2Lines(errs); len(lines) != 1 || !strings.HasPrefix(lines[0], "shard-weights g2 committed ") || !strings.Contains(lines[0], "a leg over 720 s") {
			t.Errorf("shard %s: g2 receipts %q, want one `committed ... a leg over 720 s` line", shard, lines)
		}
		if !strings.Contains(errs, "::warning title=ARTIFACT TEST ROWS NOT USED::") {
			t.Errorf("shard %s: no ARTIFACT TEST ROWS NOT USED warning", shard)
		}
		if got != want {
			t.Errorf("shard %s: the split parts after a G2 refusal differ from the plan of the same bundle without shares", shard)
		}
	}
}

func TestALegDiesOnAG2FileOfAnotherBundleOrCount(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	total := 0.0
	for _, r := range rows {
		total += float64(atoi(r[1]))
	}
	dir, sha := g2Bundle(t, key, rows, total, true)
	for name, text := range map[string]string{
		"another bundle":   "digest " + strings.Repeat("b", 64) + " count " + g2Count + "\nshares 1 1\n",
		"another count":    "digest " + sha + " count 4\nshares 1 1\n",
		"no decision line": "digest " + sha + " count " + g2Count + "\nmaybe\n",
	} {
		file := filepath.Join(t.TempDir(), "g2")
		if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		_, errs, err := checkGo(t, append(bundleEnv(dir, sha), "DEV_HEALTH_SHARD_WEIGHTS_G2_FILE="+file), "test-shard-split-list", "1", g2Count)
		if err == nil || !strings.Contains(errs, "shard-weights g2: ") {
			t.Errorf("%s: exit err %v, stderr %q; want the leg to fail on the g2 file", name, err, errs)
		}
	}
}

// A G2 error (a stand-in planner whose -walls plan fails) fails the leg; it never falls back to the committed rows on its own
// while the other legs of the run plan from the shares.
const wallsFailingPlanner = `#!/usr/bin/env bash
for a in "$@"; do [ "$a" != -walls ] || exit 2; done
exec "${REAL_SHARDPLAN}" "$@"
`

func TestALegDiesWhenG2CannotBeComputed(t *testing.T) {
	t.Parallel()
	key, rows := g2SplitPackage(t)
	total := 0.0
	for _, r := range rows {
		total += float64(atoi(r[1]))
	}
	dir, sha := g2Bundle(t, key, rows, total, false)
	tmp := t.TempDir()
	if _, errs, err := checkGo(t, append(bundleEnv(dir, sha), "TMPDIR="+tmp), "test-shard-plan", "1", g2Count); err != nil {
		t.Fatalf("build the planner: %v\n%s", err, errs)
	}
	built, _ := filepath.Glob(filepath.Join(tmp, "dev-health-shardplan-*"))
	realBin := ""
	for _, b := range built {
		if st, err := os.Stat(b); err == nil && !st.IsDir() && !strings.Contains(filepath.Base(b), ".") {
			realBin = b
		}
	}
	if realBin == "" {
		t.Fatalf("no built planner in %s (%v)", tmp, built)
	}
	// check_go.sh builds the planner into TMPDIR under a key of its sources and reuses it: the stand-in takes that name.
	moved := filepath.Join(t.TempDir(), "shardplan")
	if err := os.Rename(realBin, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(realBin, []byte(wallsFailingPlanner), 0o755); err != nil {
		t.Fatal(err)
	}
	dir, sha = g2Bundle(t, key, rows, total, true)
	_, errs, err := checkGo(t, append(bundleEnv(dir, sha), "TMPDIR="+tmp, "REAL_SHARDPLAN="+moved), "test-shard-split-list", "1", g2Count)
	if err == nil || !strings.Contains(errs, "shard-weights g2: the -walls plan with the shares failed") {
		t.Errorf("exit err %v, stderr %q; want the leg to fail and name the -walls plan", err, errs)
	}
	if strings.Contains(errs, "shard-weights g2 committed") {
		t.Errorf("the leg fell back to the committed rows on its own: %q", errs)
	}
}
