package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

func runTestPlan(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var c shardplan.TestPlanConfig
	fs.StringVar(&c.Shard, "shard", "", "the shard, 1-based")
	fs.StringVar(&c.Count, "count", "", "the number of shards")
	fs.StringVar(&c.Serial, "serial", "", "the import path of the package that runs alone, after the rest")
	fs.StringVar(&c.Defw, "defw", "", "the weight of a root-module package with no row (TEST_DEFW; default 1)")
	filtered := fs.String("filtered", "0", "1 when the go-quality selection filtered the package lists (QUALITY_FILTER_ACTIVE)")
	walls := fs.String("walls", "0", "1 prints the modelled wall seconds of every leg instead of the shard's packages")
	decimal := fs.String("decimal-tests", "0", "1 accepts -tests rows of decimal seconds (the unrounded v2 shares)")
	tables := map[string]*string{}
	for _, name := range []string{"weights", "pin", "splits", "tests", "tapart"} {
		tables[name] = fs.String(name, "", "the file of the awk variable "+name)
	}
	if !parse(fs, args, stderr) {
		return 2
	}
	switch *filtered {
	case "0", "1":
	default:
		fmt.Fprintf(stderr, "shardplan test-plan: -filtered must be 0 or 1, got %q\n", *filtered)
		return 2
	}
	c.Filtered = *filtered == "1"
	switch *walls {
	case "0", "1":
	default:
		fmt.Fprintf(stderr, "shardplan test-plan: -walls must be 0 or 1, got %q\n", *walls)
		return 2
	}
	c.Walls = *walls == "1"
	if !zeroOrOne("shardplan test-plan", "-decimal-tests", *decimal, stderr) {
		return 2
	}
	c.DecimalTests = *decimal == "1"
	c.Weights = readTable(*tables["weights"])
	c.Pin = readTable(*tables["pin"])
	c.Splits = readTable(*tables["splits"])
	c.Tests = readTable(*tables["tests"])
	c.Tapart = readTable(*tables["tapart"])
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	return emit(shardplan.TestPlan(c, input), stdout, stderr)
}

func runTestSplitRows(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	module := fs.String("module", "", "the module directory whose split-package parts are selected")
	fresh := fs.String("fresh", "", "a file of the import paths of the security -count=1 list")
	label := fs.String("freshlabel", "", "the name of the security -count=1 list in messages")
	if !parse(fs, args, stderr) {
		return 2
	}
	if *module == "" {
		fmt.Fprintln(stderr, "shardplan test-split-rows: -module is required")
		return 2
	}
	var set []string
	if *fresh != "" {
		// An unreadable set would let a fresh security package be split: it fails here, where a table reads as empty.
		b, err := os.ReadFile(*fresh)
		if err != nil {
			fmt.Fprintln(stderr, "shardplan test-split-rows:", err)
			return 2
		}
		set = strings.Split(string(b), "\n")
	}
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	return emit(shardplan.TestSplitRows(input, *module, set, *label), stdout, stderr)
}

func runTestUnweightedSlow(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	var c shardplan.TestSlowConfig
	fs.StringVar(&c.Thresh, "thresh", "", "the warn threshold in seconds (default 30)")
	fs.StringVar(&c.Failthresh, "failthresh", "", "the fail threshold in whole seconds (default 45)")
	fs.StringVar(&c.Label, "label", "", "the name of the weights in messages (default the weights path)")
	fs.StringVar(&c.Partial, "partial", "", "1 when the leg's go test run failed and its log is cut short")
	fs.StringVar(&c.Warnonly, "warnonly", "", "1 when the shard-weights artifact was read: a root-module package at the fail threshold warns (unmeasured)")
	weights := fs.String("weights", "", "the weights file")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 2 {
		fmt.Fprintln(stderr, "shardplan test-unweighted-slow: want the shard plan file and the go test log file")
		return 2
	}
	var text [2]string
	for i := range text {
		b, err := os.ReadFile(fs.Arg(i))
		if err != nil {
			fmt.Fprintln(stderr, "shardplan test-unweighted-slow:", err)
			return 2
		}
		text[i] = string(b)
	}
	c.Weights = readTable(*weights)
	return emit(shardplan.TestUnweightedSlow(c, text[0], text[1]), stdout, stderr)
}
