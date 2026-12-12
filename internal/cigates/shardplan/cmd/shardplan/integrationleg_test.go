package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func integrationFlagArgs(manifest string) []string {
	return []string{
		"-manifest", manifest, "-isolated", " ", "-target", "providersync=internal/providersync", "-target", "daily=internal/jobs/metrics/daily",
		"-target", "workerservice=internal/workerservice", "-target", "queryapiserver=internal/queryapi/server", "-target", "remaining=internal/jobs/metrics/remaining",
	}
}

func TestTheIntegrationVerbsReadTheirFilesAndAppendToGithubOutput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	manifest := filepath.Join(dir, "manifest")
	if err := os.Mkdir(manifest, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, manifest, "_shards.tsv", "shards\t2\n")
	writeFile(t, manifest, "internal__a.tsv", "internal/a\t10\nsplit-by-test\t2\n")
	writeFile(t, manifest, "internal__b.tsv", "internal/b\t20\n")
	writeFile(t, manifest, ".internal__c.tsv", "this dot file is not a manifest file\n")
	writeFile(t, manifest, "README.md", "nor is this\n")
	packages := ".\t./internal/a\n.\t./internal/b\n"
	names := writeFile(t, dir, "names.tsv", "internal/a\tTestB\ninternal/a\tTestA\n")
	state := filepath.Join(dir, "state.tsv")

	stdout, stderr, code := runVerb(t, packages, append([]string{"integration-check"}, integrationFlagArgs(manifest)...)...)
	if code != 0 || stdout != ".\t./internal/a\tinternal/a\n" || stderr != "" {
		t.Errorf("integration-check: %q %q %d", stdout, stderr, code)
	}
	plan := append(integrationFlagArgs(manifest), "-names", names, "-state", state)
	stdout, stderr, code = runVerb(t, packages, append([]string{"integration-plan"}, plan...)...)
	if code != 0 || stderr != "" || !strings.HasPrefix(stdout, "integration split package internal/a: 2 test(s) in 2 part(s)") {
		t.Errorf("integration-plan: %q %q %d", stdout, stderr, code)
	}
	if text, err := os.ReadFile(state); err != nil || !strings.HasPrefix(string(text), "integration-plan-state\t1") {
		t.Errorf("state file: %q %v", text, err)
	}

	gho := writeFile(t, dir, "github-output", "kept=1\n")
	matrix := []string{"integration-matrix", "-state", state, "-github-output", gho, "-split", "providersync=1"}
	for i := 0; i < 2; i++ {
		stdout, stderr, code = runVerb(t, "", matrix...)
		if code != 0 || stderr != "" || !strings.Contains(stdout, "integration shard legs: 3\n") {
			t.Errorf("integration-matrix: %q %q %d", stdout, stderr, code)
		}
	}
	if text, _ := os.ReadFile(gho); !strings.HasPrefix(string(text), "kept=1\nmatrix=") || strings.Count(string(text), "legs=3\n") != 2 {
		t.Errorf("GITHUB_OUTPUT is appended to, not rewritten: %q", text)
	}

	selection := writeFile(t, dir, "selection", "NONE\n")
	stdout, _, code = runVerb(t, "", append(matrix, "-selection", selection)...)
	if code != 0 || !strings.Contains(stdout, "integration affected selection: NONE") || !strings.Contains(stdout, "integration shard legs: 0\n") {
		t.Errorf("a selection file: %q %d", stdout, code)
	}
}

func TestTheIntegrationVerbsRefuseAWrongCall(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	manifest := writeFile(t, dir, "m.tsv", "shards\t2\ninternal/a\t1\ninternal/b\t1\n")
	state := writeFile(t, dir, "state.tsv", "integration-plan-state\t1\nshards\t2\n")
	flags := integrationFlagArgs(manifest)
	cases := []struct {
		name  string
		stdin string
		args  []string
		want  string
	}{
		{"a target without its key", ".\t./internal/a\n", []string{"integration-check", "-manifest", manifest}, "-target providersync=KEY is required"},
		{"a package record with no tab", "internal/a\n", append([]string{"integration-check"}, flags...), "a package record is not module<TAB>package"},
		{"no state file", "", []string{"integration-matrix", "-state", filepath.Join(dir, "none")}, "no such file"},
		{"a bad shard count", "", []string{"integration-matrix", "-state", state, "-split", "daily=x"}, "is not a shard count"},
		{"a file that is not a state file", "", []string{"integration-matrix", "-state", manifest}, "does not start with"},
		{"a manifest the planner refuses", ".\t./internal/a\n", append([]string{"integration-check"}, flags...), "ERROR: integration shard manifest names undiscovered or denylisted package 'internal/b'"},
	}
	for _, c := range cases {
		_, stderr, code := runVerb(t, c.stdin, c.args...)
		if code != 2 || !strings.Contains(stderr, c.want) {
			t.Errorf("%s: exit %d, stderr %q, want exit 2 and %q", c.name, code, stderr, c.want)
		}
	}
}
