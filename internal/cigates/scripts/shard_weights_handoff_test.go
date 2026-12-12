package scripts_test

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-15209 S3b: ci/shard_weights_handoff.sh packs the shard-weights tables the readers use into one bundle file
// (OUT_DIR/shard-weights.gz) and two step outputs, sha256 and receipt (pack, plan job; the plan job uploads the file as the run
// artifact shard-weights-handoff), and unpacks the bundle a leg downloaded behind a sha256 check (unpack, leg). A miss or an error
// of the fetch packs nothing and never fails the job. The fetch is a stub (SHARD_WEIGHTS_FETCH); every name and sha here is
// synthetic.

const handoffFetchStub = `#!/usr/bin/env bash
set -eu
if [ "${STUB_RC:-0}" != 0 ]; then echo "shard-weights: stub failure" >&2; exit "${STUB_RC}"; fi
mkdir -p "$2"
cp -R "${STUB_SRC}/." "$2/"
printf 'shard-weights %s 4242\n' "$1"
`

var handoffTables = map[string]string{
	"test-packages.tsv": "# header\nx\t5\t0\t5.00\ny\t7\t0\t7.00\n",
	"test-tests.tsv":    "# header\ns\tTestA\t9\t0\t9.00\n",
	"race-tests.tsv":    "# header\nr\tTestR\t6\t0\t6.00\n",
	"race-packages.tsv": "# header\nr\t6\t0\t6.00\n",
}

func handoffArtifact(t *testing.T, drop string, extra map[string]string) string {
	t.Helper()
	src := filepath.Join(t.TempDir(), "art")
	if err := os.MkdirAll(filepath.Join(src, "v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, text := range handoffTables {
		if name == drop {
			continue
		}
		if v, ok := extra[name]; ok {
			text = v
		}
		if err := os.WriteFile(filepath.Join(src, "v1", name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return src
}

type handoffRun struct {
	code           int
	stdout, stderr string
	out            map[string]string
}

func runHandoff(t *testing.T, env []string, args ...string) handoffRun {
	t.Helper()
	cmd := exec.Command("bash", append([]string{scriptPath(t, "ci/shard_weights_handoff.sh")}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	var so, se strings.Builder
	cmd.Stdout, cmd.Stderr = &so, &se
	err := cmd.Run()
	r := handoffRun{stdout: so.String(), stderr: se.String()}
	if ee, ok := err.(*exec.ExitError); ok {
		r.code = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return r
}

// pack runs the pack mode against the stub fetch and returns the step outputs it wrote.
func pack(t *testing.T, src, rc string) (handoffRun, map[string]string, string) {
	t.Helper()
	dir := t.TempDir()
	bundleDir := filepath.Join(dir, "bundle")
	stub := filepath.Join(dir, "fetch.sh")
	if err := os.WriteFile(stub, []byte(handoffFetchStub), 0o755); err != nil {
		t.Fatal(err)
	}
	outFile := filepath.Join(dir, "github_output")
	r := runHandoff(t, []string{"SHARD_WEIGHTS_FETCH=" + stub, "STUB_SRC=" + src, "STUB_RC=" + rc, "GITHUB_OUTPUT=" + outFile, "TMPDIR=" + dir}, "pack", "0123456789abcdef0123456789abcdef01234567", bundleDir)
	got := map[string]string{}
	b, _ := os.ReadFile(outFile)
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			got[k] = v
		}
	}
	return r, got, bundleDir
}

func unpackEnv(bundleDir string, o map[string]string) []string {
	return []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + bundleDir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + o["sha256"], "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]}
}

func TestShardWeightsHandoffPackUnpackRoundTripsThePackageTableOnly(t *testing.T) {
	t.Parallel()
	r, o, bundleDir := pack(t, handoffArtifact(t, "", nil), "0")
	if r.code != 0 || len(o["sha256"]) != 64 || o["receipt"] != "shard-weights 0123456789abcdef0123456789abcdef01234567 4242" {
		t.Fatalf("pack: exit %d, outputs %v, stderr %q", r.code, o, r.stderr)
	}
	if _, ok := o["table"]; ok {
		t.Errorf("pack wrote a table output %q: the tables travel as the bundle file, not as a job output", o["table"])
	}
	if st, err := os.Stat(filepath.Join(bundleDir, "shard-weights.gz")); err != nil || st.Size() == 0 {
		t.Fatalf("pack wrote no bundle %s/shard-weights.gz (%v)", bundleDir, err)
	}
	out := filepath.Join(t.TempDir(), "unpacked")
	u := runHandoff(t, unpackEnv(bundleDir, o), "unpack", out)
	if u.code != 0 || u.stdout != o["receipt"]+" "+o["sha256"][:12]+"\n" {
		t.Fatalf("unpack: exit %d, stdout %q, stderr %q", u.code, u.stdout, u.stderr)
	}
	got, err := os.ReadFile(filepath.Join(out, "v1", "test-packages.tsv"))
	if err != nil || string(got) != handoffTables["test-packages.tsv"] {
		t.Errorf("test-packages.tsv: %q (%v), want %q", got, err, handoffTables["test-packages.tsv"])
	}
	for _, name := range []string{"test-tests.tsv", "race-tests.tsv", "race-packages.tsv"} {
		if _, err := os.Stat(filepath.Join(out, "v1", name)); err == nil {
			t.Errorf("%s was handed to the legs: the hand-off carries the package table only (SPLIT-WALLS.md: the test rows broke test-6-of-13)", name)
		}
	}
}

func TestShardWeightsHandoffUnpackFailsOnAChangedByteOrDigest(t *testing.T) {
	t.Parallel()
	_, o, bundleDir := pack(t, handoffArtifact(t, "", nil), "0")
	if len(o["sha256"]) != 64 {
		t.Fatalf("pack wrote no digest: %v", o)
	}
	last := "0"
	if o["sha256"][63] == '0' {
		last = "1"
	}
	flipped := o["sha256"][:63] + last
	bundle := filepath.Join(bundleDir, "shard-weights.gz")
	orig, err := os.ReadFile(bundle)
	if err != nil {
		t.Fatalf("pack wrote no bundle: %v", err)
	}
	changed := append([]byte(nil), orig...)
	changed[len(changed)/2] ^= 0x01
	otherDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(otherDir, "shard-weights.gz"), changed, 0o644); err != nil {
		t.Fatal(err)
	}
	for name, env := range map[string][]string{
		"a changed digest": {"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + bundleDir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + flipped, "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]},
		"a changed bundle": {"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + otherDir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + o["sha256"], "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]},
	} {
		out := filepath.Join(t.TempDir(), "unpacked")
		u := runHandoff(t, env, "unpack", out)
		if u.code != 1 || !strings.Contains(u.stderr, "digest") {
			t.Errorf("%s: exit %d, stderr %q; want exit 1 and a message that names the digest", name, u.code, u.stderr)
		}
		if _, err := os.Stat(out); err == nil {
			t.Errorf("%s: the failed unpack left %s", name, out)
		}
	}
}

// A bundle that holds a second table (a leg must never plan from artifact test rows) is refused even behind a matching digest.
func TestShardWeightsHandoffUnpackOfABundleWithASecondTableExitsOne(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	if _, err := w.Write([]byte("@@table v1/test-packages.tsv\n" + handoffTables["test-packages.tsv"] + "@@table v1/test-tests.tsv\n" + handoffTables["test-tests.tsv"])); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "shard-weights.gz"), gz.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(gz.Bytes())
	out := filepath.Join(t.TempDir(), "unpacked")
	u := runHandoff(t, []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + dir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + hex.EncodeToString(sum[:]), "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=shard-weights x 1"}, "unpack", out)
	if u.code != 1 || !strings.Contains(u.stderr, "not a shard-weights table") {
		t.Errorf("exit %d, stderr %q; want exit 1 and the file named as no hand-off table", u.code, u.stderr)
	}
	if _, err := os.Stat(out); err == nil {
		t.Errorf("the refused bundle left %s", out)
	}
}

func TestShardWeightsHandoffUnpackOfAMissingBundleExitsThreeAndWritesNothing(t *testing.T) {
	t.Parallel()
	out := filepath.Join(t.TempDir(), "unpacked")
	empty := t.TempDir()
	for name, dir := range map[string]string{"an empty bundle directory": empty, "no bundle directory": filepath.Join(empty, "absent")} {
		u := runHandoff(t, []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + dir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + strings.Repeat("a", 64)}, "unpack", out)
		if u.code != 3 || !strings.Contains(u.stderr, "no bundle") {
			t.Errorf("%s: exit %d, stderr %q; want exit 3 and 'no bundle' (the leg then plans from the committed tables)", name, u.code, u.stderr)
		}
		if _, err := os.Stat(out); err == nil {
			t.Errorf("%s: unpack left %s", name, out)
		}
	}
}

func TestShardWeightsHandoffPackOfAMissOrAnErrorWritesNoBundleAndEmptyOutputs(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		rc  string
		src string
		why string
	}{
		"a miss (exit 3)":         {"3", handoffArtifact(t, "", nil), "stub failure"},
		"an error (exit 4)":       {"4", handoffArtifact(t, "", nil), "exited 4"},
		"a missing package table": {"0", handoffArtifact(t, "test-packages.tsv", nil), "test-packages.tsv"},
	} {
		r, o, bundleDir := pack(t, c.src, c.rc)
		if r.code != 0 || o["sha256"] != "" || o["receipt"] != "" {
			t.Errorf("%s: exit %d, outputs %v; want exit 0 and empty outputs", name, r.code, o)
		}
		if _, err := os.Stat(filepath.Join(bundleDir, "shard-weights.gz")); err == nil {
			t.Errorf("%s: pack left a bundle: the upload step must find none", name)
		}
		if !strings.Contains(r.stdout+r.stderr, "::warning") || !strings.Contains(r.stdout+r.stderr, c.why) {
			t.Errorf("%s: no ::warning:: naming %q: stdout %q stderr %q", name, c.why, r.stdout, r.stderr)
		}
	}
}

// The real table of a main push is 5075 test rows (about 166 K base64 characters): a job output carried at most 90000. As a bundle file
// there is no size cap; pack only reports the size.
func TestShardWeightsHandoffPackHandsOverATableOfTheRealSize(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	rnd := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 6000; i++ {
		fmt.Fprintf(&b, "pkg/%016x%016x\t%d\t0\t%d.00\n", rnd.Uint64(), rnd.Uint64(), 1+i%90, 1+i%90)
	}
	r, o, bundleDir := pack(t, handoffArtifact(t, "", map[string]string{"test-packages.tsv": "# header\n" + b.String()}), "0")
	if r.code != 0 || len(o["sha256"]) != 64 {
		t.Fatalf("pack: exit %d, outputs %v, stderr %q: a table of this size must be handed over", r.code, o, r.stderr)
	}
	if st, err := os.Stat(filepath.Join(bundleDir, "shard-weights.gz")); err != nil || st.Size() < 90000*3/4 {
		t.Fatalf("bundle %v (%v): want a file larger than the old 90000-character output limit allowed", st, err)
	}
	if !strings.Contains(r.stdout+r.stderr, "::notice") || !strings.Contains(r.stdout+r.stderr, "bytes") {
		t.Errorf("no ::notice:: with the bundle size: stdout %q stderr %q", r.stdout, r.stderr)
	}
	out := filepath.Join(t.TempDir(), "unpacked")
	if u := runHandoff(t, unpackEnv(bundleDir, o), "unpack", out); u.code != 0 {
		t.Errorf("unpack of the large bundle: exit %d, stderr %q", u.code, u.stderr)
	}
}

// CHAOS-15209 S3c PR3b: the v2 test tables (the validated shares) travel as a pair beside v1/test-packages.tsv; an artifact with one of
// them hands over neither, and a bundle with one of them fails the leg.
var handoffV2 = map[string]string{
	"test-shares.tsv":     "# header\ns\tTestA\t9\t0\t9.00\n",
	"test-validation.tsv": "# header\ns\tyes\t3\t0\t1.00\n",
}

func handoffArtifactWithV2(t *testing.T, v2 map[string]string) string {
	t.Helper()
	src := handoffArtifact(t, "", nil)
	if err := os.MkdirAll(filepath.Join(src, "v2"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, text := range v2 {
		if err := os.WriteFile(filepath.Join(src, "v2", name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return src
}

func TestShardWeightsHandoffPacksTheV2TestTablesAsAPair(t *testing.T) {
	t.Parallel()
	r, o, bundleDir := pack(t, handoffArtifactWithV2(t, handoffV2), "0")
	if r.code != 0 || len(o["sha256"]) != 64 {
		t.Fatalf("pack: exit %d, outputs %v, stderr %q", r.code, o, r.stderr)
	}
	out := filepath.Join(t.TempDir(), "unpacked")
	if u := runHandoff(t, unpackEnv(bundleDir, o), "unpack", out); u.code != 0 {
		t.Fatalf("unpack: exit %d, stderr %q", u.code, u.stderr)
	}
	for name, want := range map[string]string{"v1/test-packages.tsv": handoffTables["test-packages.tsv"], "v2/test-shares.tsv": handoffV2["test-shares.tsv"], "v2/test-validation.tsv": handoffV2["test-validation.tsv"]} {
		if got, err := os.ReadFile(filepath.Join(out, name)); err != nil || string(got) != want {
			t.Errorf("%s: %q (%v), want %q", name, got, err, want)
		}
	}
	for _, name := range []string{"v1/test-tests.tsv", "v1/race-tests.tsv", "v2/race-shares.tsv"} {
		if _, err := os.Stat(filepath.Join(out, name)); err == nil {
			t.Errorf("%s was handed to the legs", name)
		}
	}
}

func TestShardWeightsHandoffPacksNeitherV2TableWhenTheArtifactHasOne(t *testing.T) {
	t.Parallel()
	r, o, bundleDir := pack(t, handoffArtifactWithV2(t, map[string]string{"test-shares.tsv": handoffV2["test-shares.tsv"]}), "0")
	if r.code != 0 || len(o["sha256"]) != 64 || !strings.Contains(r.stdout+r.stderr, "::warning") {
		t.Fatalf("pack: exit %d, outputs %v, stdout %q, stderr %q; want the package table and a ::warning::", r.code, o, r.stdout, r.stderr)
	}
	out := filepath.Join(t.TempDir(), "unpacked")
	if u := runHandoff(t, unpackEnv(bundleDir, o), "unpack", out); u.code != 0 {
		t.Fatalf("unpack: exit %d, stderr %q", u.code, u.stderr)
	}
	if _, err := os.Stat(filepath.Join(out, "v2")); err == nil {
		t.Errorf("a v2 directory was handed over from half a pair")
	}
}

func TestShardWeightsHandoffUnpackRefusesOneV2TableWithoutTheOther(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	if _, err := w.Write([]byte("@@table v1/test-packages.tsv\n" + handoffTables["test-packages.tsv"] + "@@table v2/test-shares.tsv\n" + handoffV2["test-shares.tsv"])); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "shard-weights.gz"), gz.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(gz.Bytes())
	out := filepath.Join(t.TempDir(), "unpacked")
	u := runHandoff(t, []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR=" + dir, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + hex.EncodeToString(sum[:]), "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=shard-weights x 1"}, "unpack", out)
	if u.code != 1 || !strings.Contains(u.stderr, "both v2 test tables or neither") {
		t.Errorf("exit %d, stderr %q; want exit 1 and the pair rule", u.code, u.stderr)
	}
	if _, err := os.Stat(out); err == nil {
		t.Errorf("the refused bundle left %s", out)
	}
}
