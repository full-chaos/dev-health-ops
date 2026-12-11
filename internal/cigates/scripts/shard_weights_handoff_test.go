package scripts_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-15209 S3b: ci/shard_weights_handoff.sh packs the shard-weights tables the readers use into one job output (pack,
// plan job) and unpacks them behind a sha256 check (unpack, leg). A miss or an error of the fetch packs nothing and never
// fails the job. The fetch is a stub (SHARD_WEIGHTS_FETCH); every name and sha here is synthetic.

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
func pack(t *testing.T, src, rc string) (handoffRun, map[string]string) {
	t.Helper()
	dir := t.TempDir()
	stub := filepath.Join(dir, "fetch.sh")
	if err := os.WriteFile(stub, []byte(handoffFetchStub), 0o755); err != nil {
		t.Fatal(err)
	}
	outFile := filepath.Join(dir, "github_output")
	r := runHandoff(t, []string{"SHARD_WEIGHTS_FETCH=" + stub, "STUB_SRC=" + src, "STUB_RC=" + rc, "GITHUB_OUTPUT=" + outFile, "TMPDIR=" + dir}, "pack", "0123456789abcdef0123456789abcdef01234567")
	got := map[string]string{}
	b, _ := os.ReadFile(outFile)
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			got[k] = v
		}
	}
	return r, got
}

func unpackEnv(o map[string]string) []string {
	return []string{"DEV_HEALTH_SHARD_WEIGHTS_B64=" + o["table"], "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + o["sha256"], "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]}
}

func TestShardWeightsHandoffPackUnpackRoundTripsTheThreeTables(t *testing.T) {
	t.Parallel()
	r, o := pack(t, handoffArtifact(t, "", nil), "0")
	if r.code != 0 || o["table"] == "" || len(o["sha256"]) != 64 || o["receipt"] != "shard-weights 0123456789abcdef0123456789abcdef01234567 4242" {
		t.Fatalf("pack: exit %d, outputs %v, stderr %q", r.code, o, r.stderr)
	}
	out := filepath.Join(t.TempDir(), "unpacked")
	u := runHandoff(t, unpackEnv(o), "unpack", out)
	if u.code != 0 || u.stdout != o["receipt"]+" "+o["sha256"][:12]+"\n" {
		t.Fatalf("unpack: exit %d, stdout %q, stderr %q", u.code, u.stdout, u.stderr)
	}
	for _, name := range []string{"test-packages.tsv", "test-tests.tsv", "race-tests.tsv"} {
		got, err := os.ReadFile(filepath.Join(out, "v1", name))
		if err != nil || string(got) != handoffTables[name] {
			t.Errorf("%s: %q (%v), want %q", name, got, err, handoffTables[name])
		}
	}
	if _, err := os.Stat(filepath.Join(out, "v1", "race-packages.tsv")); err == nil {
		t.Errorf("race-packages.tsv was handed to the legs: S3b reads no race package table")
	}
}

func TestShardWeightsHandoffUnpackFailsOnAChangedByte(t *testing.T) {
	t.Parallel()
	_, o := pack(t, handoffArtifact(t, "", nil), "0")
	if len(o["sha256"]) != 64 {
		t.Fatalf("pack wrote no digest: %v", o)
	}
	last := "0"
	if o["sha256"][63] == '0' {
		last = "1"
	}
	flipped := o["sha256"][:63] + last
	longer := o["table"] + "AAAA"
	for name, env := range map[string][]string{
		"a changed digest": {"DEV_HEALTH_SHARD_WEIGHTS_B64=" + o["table"], "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + flipped, "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]},
		"a changed table":  {"DEV_HEALTH_SHARD_WEIGHTS_B64=" + longer, "DEV_HEALTH_SHARD_WEIGHTS_SHA256=" + o["sha256"], "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT=" + o["receipt"]},
	} {
		out := filepath.Join(t.TempDir(), "unpacked")
		u := runHandoff(t, env, "unpack", out)
		if u.code == 0 || !strings.Contains(u.stderr, "digest") {
			t.Errorf("%s: exit %d, stderr %q; want a failure that names the digest", name, u.code, u.stderr)
		}
		if _, err := os.Stat(out); err == nil {
			t.Errorf("%s: the failed unpack left %s", name, out)
		}
	}
}

func TestShardWeightsHandoffPackOfAMissOrAnErrorWritesEmptyOutputs(t *testing.T) {
	t.Parallel()
	big := map[string]string{"test-packages.tsv": "# header\n"}
	var b strings.Builder
	for i := 0; i < 20000; i++ {
		b.WriteString("pkg")
		b.WriteString(strings.Repeat("x", i%7))
		b.WriteString(strings.Repeat(string(rune('a'+i%26)), 1+i%9))
		b.WriteString("\t")
		b.WriteString(strings.Repeat(string(rune('0'+(i*7)%10)), 1+i%5))
		b.WriteString("\t0\t1.00\n")
	}
	big["test-packages.tsv"] += b.String()
	for name, c := range map[string]struct {
		rc  string
		src string
		why string
	}{
		"a miss (exit 3)":              {"3", handoffArtifact(t, "", nil), "stub failure"},
		"an error (exit 4)":            {"4", handoffArtifact(t, "", nil), "exited 4"},
		"a table the legs cannot read": {"0", handoffArtifact(t, "race-tests.tsv", nil), "race-tests.tsv"},
		"a table over the size cap":    {"0", handoffArtifact(t, "", big), "too large"},
	} {
		r, o := pack(t, c.src, c.rc)
		if r.code != 0 || o["table"] != "" || o["sha256"] != "" || o["receipt"] != "" {
			t.Errorf("%s: exit %d, outputs %v; want exit 0 and empty outputs", name, r.code, o)
		}
		if !strings.Contains(r.stdout+r.stderr, "::warning") || !strings.Contains(r.stdout+r.stderr, c.why) {
			t.Errorf("%s: no ::warning:: naming %q: stdout %q stderr %q", name, c.why, r.stdout, r.stderr)
		}
	}
}
