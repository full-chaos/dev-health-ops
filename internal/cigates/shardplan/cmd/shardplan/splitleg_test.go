package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// split-manifest prints the shard count of a manifest and refuses a path that is no regular file; split-plan prints what
// SplitPlan returns and writes the assignment only when the plan succeeds; a wrong call exits 2.
func TestTheSplitVerbsReadTheirFilesAndWriteTheAssignmentOnSuccess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	manifest := writeFile(t, dir, "daily.tsv", "shards\t2\nintegration-test-weight\t100\nordinary-test-weight\t1\n")
	out, errs, code := runVerb(t, "", "split-manifest", "-target", "daily", "-manifest", manifest)
	if code != 0 || out != "2\n" || errs != "" {
		t.Errorf("split-manifest: exit %d, %q %q", code, out, errs)
	}
	for _, path := range []string{filepath.Join(dir, "no-such.tsv"), dir} {
		_, errs, code = runVerb(t, "", "split-manifest", "-target", "daily", "-manifest", path)
		if code != 2 || errs != "ERROR: daily test shard manifest not found: "+path+"\n" {
			t.Errorf("split-manifest %s: exit %d, %q", path, code, errs)
		}
	}
	recs := "TestA\tintegration\nTestB\tintegration\nTestP\tordinary\n"
	rows := shardplan.Table{Path: manifest, Text: "shards\t2\nintegration-test-weight\t100\nordinary-test-weight\t1\n"}
	weights := writeFile(t, dir, "w.tsv", "TestA\t3\n")
	tgt := shardplan.SplitTarget{Target: "daily", Prefix: "DAILY", Manifest: rows, ManifestFound: true}
	tgt.Weights, tgt.WeightsFound, tgt.Budget = shardplan.Table{Path: weights, Text: "TestA\t3\n"}, true, 99000
	want, wantAssign := shardplan.SplitPlan(tgt, recs)
	assign := filepath.Join(dir, "assign.tsv")
	out, errs, code = runVerb(t, recs, "split-plan", "-target", "daily", "-prefix", "DAILY", "-manifest", manifest, "-weights", weights,
		"-budget", "99000", "-assign", assign)
	got, err := os.ReadFile(assign)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 || out != want.Stdout || errs != "" || string(got) != wantAssign || !strings.HasPrefix(wantAssign, shardplan.SplitAssignFrame+"2\n") {
		t.Errorf("split-plan: exit %d, %q %q, assignment %q", code, out, errs, got)
	}
	three := writeFile(t, dir, "three.tsv", "shards\t3\nintegration-test-weight\t100\nordinary-test-weight\t1\n")
	failed := filepath.Join(dir, "failed.tsv")
	if _, _, code = runVerb(t, recs, "split-plan", "-target", "daily", "-prefix", "DAILY", "-manifest", three, "-weights", weights, "-budget", "99000",
		"-assign", failed); code != 2 {
		t.Errorf("a shard with no test: exit %d", code)
	}
	if _, err := os.Stat(failed); !os.IsNotExist(err) {
		t.Errorf("a failed plan wrote its assignment: %v", err)
	}
	for _, args := range [][]string{
		{"split-manifest", "-manifest", manifest},
		{"split-plan", "-target", "daily", "-manifest", manifest},
		{"split-plan", "-target", "providersync", "-prefix", "PROVIDER", "-manifest", manifest, "-budget", "99000"},
		{"split-plan", "-target", "providersync", "-prefix", "PROVIDER", "-manifest", manifest, "-weights", weights},
		{"split-plan", "-target", "providersync", "-prefix", "PROVIDER", "-manifest", manifest, "-weights", weights, "-budget", "9.9"},
		{"split-plan", "-target", "daily", "-prefix", "DAILY", "-manifest", manifest, "-budget", "99000"},
		{"split-plan", "-target", "daily", "-prefix", "DAILY", "-manifest", manifest, "-weights", weights},
		{"split-plan", "-target", "daily", "-prefix", "DAILY", "-manifest", manifest, "-weights", weights, "-budget", "99000", "extra"},
	} {
		if _, errs, code := runVerb(t, recs, args...); code != 2 || errs == "" {
			t.Errorf("%q: exit %d, stderr %q; want exit 2 and a message", args, code, errs)
		}
	}
}
