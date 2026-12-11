package testshard_test

import (
	"os"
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
	dir := t.TempDir()
	stub := filepath.Join(dir, "fetch.sh")
	if err := os.WriteFile(stub, []byte(bundleFetchStub), 0o755); err != nil {
		t.Fatal(err)
	}
	bundleDir, outFile := filepath.Join(dir, "bundle"), filepath.Join(dir, "github_output")
	_, errs, err := run(t, []string{"SHARD_WEIGHTS_FETCH=" + stub, "STUB_SRC=" + artifactDir(t, pkgRows), "GITHUB_OUTPUT=" + outFile, "TMPDIR=" + dir},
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

func TestAMissingShardWeightsBundleLeavesTheCommittedTablesInChargeWithAWarning(t *testing.T) {
	t.Parallel()
	want := firstPackageOfShardOne(t, nil)
	for name, dir := range map[string]string{"an empty bundle directory": t.TempDir(), "no bundle directory": filepath.Join(t.TempDir(), "absent")} {
		noPins := filepath.Join(t.TempDir(), "pins.tsv")
		if err := os.WriteFile(noPins, []byte("# no pin\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, errs, err := checkGo(t, append(bundleEnv(dir, strings.Repeat("a", 64)), "GO_TEST_PINS="+noPins), "test-shard-plan", "1", "2")
		if err != nil {
			t.Fatalf("%s: the leg failed: %v\n%s", name, err, errs)
		}
		if !strings.Contains(errs, "::warning") || !strings.Contains(errs, "committed") {
			t.Errorf("%s: no ::warning:: that names the committed tables: %q", name, errs)
		}
		if got := firstPackageOfShardOne(t, bundleEnv(dir, strings.Repeat("a", 64))); got != want {
			t.Errorf("%s: shard 1/2 starts with %s, want %s (the committed plan)", name, got, want)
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
