package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// splitTable is a file a split verb reads and whether it is a regular file, as the bash's [ -f FILE ] tests it.
func splitTable(path string) (shardplan.Table, bool) {
	info, err := os.Stat(path)
	if path == "" || err != nil || !info.Mode().IsRegular() {
		return shardplan.Table{Path: path}, false
	}
	return readTable(path), true
}

func splitFlags(fs *flag.FlagSet) (target, manifest *string) {
	target = fs.String("target", "", "providersync, or a split target (daily, workerservice, queryapiserver, remaining)")
	manifest = fs.String("manifest", "", "the target's test shard manifest")
	return target, manifest
}

func runSplitManifest(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	target, manifest := splitFlags(fs)
	if !parse(fs, args, stderr) {
		return 2
	}
	if *target == "" {
		fmt.Fprintln(stderr, "shardplan split-manifest: -target is required")
		return 2
	}
	t := shardplan.SplitTarget{Target: *target}
	t.Manifest, t.ManifestFound = splitTable(*manifest)
	rows, r := shardplan.SplitManifest(t)
	if r.Code == 0 {
		r.Stdout = strconv.FormatInt(rows.Shards, 10) + "\n"
	}
	return emit(r, stdout, stderr)
}

func runSplitPlan(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	target, manifest := splitFlags(fs)
	prefix := fs.String("prefix", "", "the variable prefix of the target's rows (PROVIDER, DAILY, ...)")
	weights := fs.String("weights", "", "providersync and daily: the measured test weights")
	budget := fs.String("budget", "", "providersync and daily: the shard budget in 10 ms units")
	unfiltered := fs.String("unfiltered", "", "the tag-only hook of the package, empty when it has none")
	assign := fs.String("assign", "", "a file the assignment is written to when the plan succeeds")
	if !parse(fs, args, stderr) {
		return 2
	}
	if *target == "" || *prefix == "" {
		fmt.Fprintln(stderr, "shardplan split-plan: -target and -prefix are required")
		return 2
	}
	t := shardplan.SplitTarget{Target: *target, Prefix: *prefix, Unfiltered: *unfiltered}
	t.Manifest, t.ManifestFound = splitTable(*manifest)
	if t.Measured() {
		n, err := strconv.ParseInt(*budget, 10, 64)
		if *weights == "" || err != nil {
			fmt.Fprintln(stderr, "shardplan split-plan: "+*target+" needs -weights and a whole -budget")
			return 2
		}
		t.Budget = n
		t.Weights, t.WeightsFound = splitTable(*weights)
	}
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	r, text := shardplan.SplitPlan(t, input)
	if r.Code == 0 && *assign != "" {
		if err := os.WriteFile(*assign, []byte(text), 0o644); err != nil {
			fmt.Fprintln(stderr, "shardplan split-plan:", err)
			return 2
		}
	}
	return emit(r, stdout, stderr)
}
