// Command shardplan runs the shard planners of internal/cigates/shardplan, one verb per former awk script, with flags
// named like the script's awk variables:
//
//	shardplan plan [flags] < packages              ci/go_race_shard.awk (names mode too, with -cutkey)
//	shardplan cut -cutkey K -cutparts N [flags] < names
//	shardplan providersync [flags] < test names    ci/go_providersync_race_shard.awk
//	shardplan missing-rows -mod M -weights F < packages
//	shardplan unweighted-slow [flags] JSON         ci/go_race_unweighted_slow.awk
//	shardplan weights-merge [flags]                the shard-weights artifact of a push to main (CHAOS-15209)
//	shardplan run-guard -shares F -committed F     the run guard G2 of the share hand-off (CHAOS-15209 S3c)
//	shardplan g2-compare -want LEG,... FILE...     the go-quality fan-in compares the <leg>.g2 receipts of the test legs (CHAOS-15424)
//	shardplan test-plan [flags] < framed packages  check_test_shard_plan of ci/check_go.sh
//	shardplan test-split-rows -module D [flags] < test plan
//	shardplan test-unweighted-slow [flags] PLAN LOG ci/go_test_unweighted_slow.awk
//	shardplan split-manifest -target T -manifest F  load_*_test_shard_manifest of ci/check_go.sh
//	shardplan split-plan [flags] < tests          plan_providersync_test_shards / plan_split_test_shards
//	shardplan integration-check [flags] < packages    the checks of plan_integration_shards and plan_integration_split_units
//	shardplan integration-plan [flags] < packages     the split units, placement and print of plan_integration_shards
//	shardplan integration-matrix [flags]              emit_integration_shard_matrix and load_affected_selection
//	shardplan job-timeout -min N -cap C -start S -now T -ci 0|1   job_go_test_timeout of ci/check_go.sh
//	shardplan auth-race-timeout -weights F -packages LIST         auth_race_timeout_min of ci/check_go.sh
//
// A table flag names a file; a missing file reads as empty, as awk's getline reads it. The program imports the standard
// library and shardplan only (TestTheProgramImportsTheStandardLibraryAndShardplanOnly).
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

const usage = "usage: shardplan plan|cut|providersync|missing-rows|unweighted-slow|weights-merge|weights-effective|test-plan|test-split-rows|test-unweighted-slow|split-manifest|split-plan|run-guard|g2-compare|integration-check|integration-plan|integration-matrix|job-timeout|auth-race-timeout [flags]"

// readTable is the table a flag names: its text, or empty when the file cannot be read.
func readTable(path string) shardplan.Table {
	if path == "" {
		return shardplan.Table{}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return shardplan.Table{Path: path}
	}
	return shardplan.Table{Path: path, Text: string(b)}
}

func emit(r shardplan.Result, stdout, stderr io.Writer) int {
	if _, err := io.WriteString(stdout, r.Stdout); err != nil {
		fmt.Fprintln(stderr, "shardplan:", err)
		return 2
	}
	if _, err := io.WriteString(stderr, r.Stderr); err != nil {
		return 2
	}
	return r.Code
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	verb := args[0]
	fs := flag.NewFlagSet("shardplan "+verb, flag.ContinueOnError)
	fs.SetOutput(stderr)
	switch verb {
	case "plan", "cut":
		return runPlan(verb, fs, args[1:], stdin, stdout, stderr)
	case "providersync":
		return runProvidersync(fs, args[1:], stdin, stdout, stderr)
	case "missing-rows":
		return runMissingRows(fs, args[1:], stdin, stdout, stderr)
	case "unweighted-slow":
		return runUnweightedSlow(fs, args[1:], stdout, stderr)
	case "weights-merge":
		return runWeightsMerge(fs, args[1:], stdout, stderr)
	case "test-plan":
		return runTestPlan(fs, args[1:], stdin, stdout, stderr)
	case "test-split-rows":
		return runTestSplitRows(fs, args[1:], stdin, stdout, stderr)
	case "test-unweighted-slow":
		return runTestUnweightedSlow(fs, args[1:], stdout, stderr)
	case "g2-compare":
		return runG2Compare(fs, args[1:], stdout, stderr)
	case "run-guard":
		return runRunGuard(fs, args[1:], stdout, stderr)
	case "weights-effective":
		return runWeightsEffective(fs, args[1:], stdout, stderr)
	case "split-manifest":
		return runSplitManifest(fs, args[1:], stdout, stderr)
	case "split-plan":
		return runSplitPlan(fs, args[1:], stdin, stdout, stderr)
	case "integration-check":
		return runIntegrationCheck(fs, args[1:], stdin, stdout, stderr)
	case "integration-plan":
		return runIntegrationPlan(fs, args[1:], stdin, stdout, stderr)
	case "integration-matrix":
		return runIntegrationMatrix(fs, args[1:], stdout, stderr)
	case "job-timeout":
		return runJobTimeout(fs, args[1:], stdout, stderr)
	case "auth-race-timeout":
		return runAuthRaceTimeout(fs, args[1:], stdout, stderr)
	}
	fmt.Fprintf(stderr, "shardplan: unknown verb %q\n%s\n", verb, usage)
	return 2
}

// parse parses the flags of a verb that reads stdin: no argument may follow them.
func parse(fs *flag.FlagSet, args []string, stderr io.Writer) bool {
	if err := fs.Parse(args); err != nil {
		return false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "%s: unexpected argument %q\n", fs.Name(), fs.Arg(0))
		return false
	}
	return true
}

func readInput(stdin io.Reader, stderr io.Writer) (string, bool) {
	b, err := io.ReadAll(stdin)
	if err != nil {
		fmt.Fprintln(stderr, "shardplan: stdin:", err)
		return "", false
	}
	return string(b), true
}

func runPlan(verb string, fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var c shardplan.Config
	for _, v := range []struct {
		name string
		dst  *string
	}{
		{"mod", &c.Mod}, {"shard", &c.Shard}, {"count", &c.Count}, {"defw", &c.Defw}, {"part", &c.Part},
		{"serial", &c.Serial}, {"serialx", &c.Serialx}, {"chain", &c.Chain}, {"rserial", &c.Rserial}, {"rk", &c.Rk},
		{"rcap", &c.Rcap}, {"cutkey", &c.Cutkey}, {"cutparts", &c.Cutparts}, {"cutpart", &c.Cutpart}, {"restpart", &c.Restpart},
	} {
		fs.StringVar(v.dst, v.name, "", "the awk variable "+v.name)
	}
	tables := map[string]*string{}
	for _, name := range []string{"weights", "solo", "pin", "splits", "tests", "apart", "tapart", "lax-tests"} {
		tables[name] = fs.String(name, "", "the file of the awk variable "+name)
	}
	decimal := fs.String("decimal-tests", "0", "1 accepts -tests rows of decimal seconds (the unrounded v2 shares)")
	legs := fs.String("legs", "0", "1 prints the plan of every leg of -count, each line led by its leg number")
	if !parse(fs, args, stderr) {
		return 2
	}
	if !zeroOrOne("shardplan "+verb, "-decimal-tests", *decimal, stderr) || !zeroOrOne("shardplan "+verb, "-legs", *legs, stderr) {
		return 2
	}
	c.DecimalTests = *decimal == "1"
	c.Legs = *legs == "1"
	if verb == "cut" && c.Cutkey == "" {
		fmt.Fprintln(stderr, "shardplan cut: -cutkey is required")
		return 2
	}
	c.Weights = readTable(*tables["weights"])
	c.Solo = readTable(*tables["solo"])
	c.Pin = readTable(*tables["pin"])
	c.Splits = readTable(*tables["splits"])
	c.Tests = readTable(*tables["tests"])
	c.Apart = readTable(*tables["apart"])
	c.Tapart = readTable(*tables["tapart"])
	c.LaxTests = readTable(*tables["lax-tests"])
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	return emit(shardplan.Plan(c, input), stdout, stderr)
}

func runProvidersync(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var c shardplan.ProvidersyncConfig
	fs.StringVar(&c.Shard, "shard", "", "the shard, 1-based")
	fs.StringVar(&c.Count, "count", "", "the number of shards")
	fs.StringVar(&c.Defw, "defw", "", "the weight of a test with no row (default 20)")
	weights := fs.String("weights", "", "the weights file")
	if !parse(fs, args, stderr) {
		return 2
	}
	c.Weights = readTable(*weights)
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	return emit(shardplan.Providersync(c, input), stdout, stderr)
}

func runMissingRows(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	mod := fs.String("mod", "", "the module path")
	weights := fs.String("weights", "", "the weights file")
	if !parse(fs, args, stderr) {
		return 2
	}
	input, ok := readInput(stdin, stderr)
	if !ok {
		return 2
	}
	return emit(shardplan.MissingRows(*mod, readTable(*weights), input), stdout, stderr)
}

func runUnweightedSlow(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	var c shardplan.SlowConfig
	fs.StringVar(&c.Thresh, "thresh", "", "the warn threshold in seconds (default 30)")
	fs.StringVar(&c.Failthresh, "failthresh", "", "the fail threshold in whole seconds (default 45)")
	fs.StringVar(&c.Label, "label", "", "the name of the weights in messages (default the weights path)")
	fs.StringVar(&c.Rowprefix, "rowprefix", "", "the text before the test name in a suggested row")
	fs.StringVar(&c.Rowunit, "rowunit", "", "ms (default) or s")
	weights := fs.String("weights", "", "the weights file")
	summary := fs.String("summary", "", "a file the warnings are appended to")
	warnOnly := fs.String("warn-only", "", "1: a test with no row at the fail threshold warns (unmeasured) and does not fail")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "shardplan unweighted-slow: want one go test -json file")
		return 2
	}
	stream, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		fmt.Fprintln(stderr, "shardplan unweighted-slow:", err)
		return 2
	}
	c.Weights = readTable(*weights)
	c.WarnOnly = *warnOnly == "1"
	r, text := shardplan.UnweightedSlow(c, string(stream))
	if *summary != "" && text != "" {
		if err := appendFile(*summary, text); err != nil {
			fmt.Fprintln(stderr, "shardplan unweighted-slow:", err)
			return 2
		}
	}
	return emit(r, stdout, stderr)
}

// runWeightsMerge (CHAOS-15209) reads the legs' <leg>.tsv and <leg>.outcome files of -legs and the v1/ and v2/ tables of -prev
// (a missing directory or table reads as empty) and writes the shard-weights tables under v1/ and v2/ (S3c) of -out.
func runWeightsMerge(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	var c shardplan.WeightsConfig
	fs.StringVar(&c.Mod, "mod", "", "the root module path")
	splits := fs.String("splits", "", "the test split table (ci/go_test_splits.tsv)")
	rsplits := fs.String("rsplits", "", "the race split table (ci/go_race_splits.tsv)")
	packages := fs.String("packages", "", "the root module's package list (go list ./... at the root)")
	prev := fs.String("prev", "", "the previous shard-weights artifact directory")
	legs := fs.String("legs", "", "the directory of the legs' timings")
	out := fs.String("out", "", "the directory the tables are written to")
	if !parse(fs, args, stderr) {
		return 2
	}
	if c.Mod == "" || *packages == "" || *legs == "" || *out == "" {
		fmt.Fprintln(stderr, "shardplan weights-merge: -mod, -packages, -legs and -out are required")
		return 2
	}
	c.Splits = readTable(*splits)
	c.Rsplits = readTable(*rsplits)
	c.Packages = readTable(*packages)
	c.Prev = map[string]string{}
	if *prev != "" {
		for _, set := range weightsSets {
			for _, name := range set.tables {
				if b, err := os.ReadFile(filepath.Join(*prev, set.dir, name)); err == nil {
					c.Prev[name] = string(b)
				}
			}
		}
	}
	entries, err := os.ReadDir(*legs)
	if err != nil {
		fmt.Fprintln(stderr, "shardplan weights-merge:", err)
		return 2
	}
	for _, e := range entries {
		leg, ok := strings.CutSuffix(e.Name(), ".tsv")
		if !ok || e.IsDir() {
			continue
		}
		rows, err := os.ReadFile(filepath.Join(*legs, e.Name()))
		if err != nil {
			fmt.Fprintln(stderr, "shardplan weights-merge:", err)
			return 2
		}
		outcome, _ := os.ReadFile(filepath.Join(*legs, leg+".outcome"))
		c.Legs = append(c.Legs, shardplan.WeightsLeg{Name: leg, Outcome: strings.TrimSpace(string(outcome)), Rows: string(rows)})
	}
	tables, r := shardplan.WeightsMerge(c)
	if r.Code == 0 {
		for _, set := range weightsSets {
			dir := filepath.Join(*out, set.dir)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				fmt.Fprintln(stderr, "shardplan weights-merge:", err)
				return 2
			}
			for _, name := range set.tables {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(tables[name]), 0o644); err != nil {
					fmt.Fprintln(stderr, "shardplan weights-merge:", err)
					return 2
				}
			}
		}
	}
	return emit(r, stdout, stderr)
}

// weightsSets is each directory of the shard-weights artifact and its tables.
var weightsSets = []struct {
	dir    string
	tables []string
}{{"v1", shardplan.WeightsTables}, {"v2", shardplan.SharesTables}}

// runWeightsEffective (CHAOS-15209) reads the v1/ tables of -artifact (and with -shares 1 its v2/ shares and validation) and
// the committed tables and writes the effective tables the planner reads (WeightsEffective) into -out. An artifact that
// does not read exits 2 and writes nothing.
func runWeightsEffective(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	var c shardplan.EffectiveConfig
	artifact := fs.String("artifact", "", "the shard-weights artifact directory (v1/ inside)")
	testWeights := fs.String("test-weights", "", "the committed test weights (ci/go_test_weights.tsv)")
	testSplit := fs.String("test-split-weights", "", "the committed test split weights (ci/go_test_split_weights.tsv)")
	raceSplit := fs.String("race-split-weights", "", "the committed race split weights (ci/go_race_split_weights.tsv)")
	splits := fs.String("splits", "", "the test split table (ci/go_test_splits.tsv)")
	rsplits := fs.String("rsplits", "", "the race split table (ci/go_race_splits.tsv)")
	out := fs.String("out", "", "the directory the effective tables are written to")
	shares := fs.String("shares", "0", "1 takes the v2 shares of a validated split package for its test split rows")
	if !parse(fs, args, stderr) {
		return 2
	}
	if *artifact == "" || *out == "" {
		fmt.Fprintln(stderr, "shardplan weights-effective: -artifact and -out are required")
		return 2
	}
	switch *shares {
	case "0", "1":
	default:
		fmt.Fprintf(stderr, "shardplan weights-effective: -shares must be 0 or 1, got %q\n", *shares)
		return 2
	}
	c.Shares = *shares == "1"
	c.Artifact = map[string]string{}
	for _, name := range []string{shardplan.TestPackagesTable, shardplan.TestTestsTable, shardplan.RaceTestsTable} {
		if b, err := os.ReadFile(filepath.Join(*artifact, "v1", name)); err == nil {
			c.Artifact[name] = string(b)
		}
	}
	if c.Shares {
		c.V2 = map[string]string{}
		for _, name := range []string{shardplan.TestSharesTable, shardplan.TestValidationTable} {
			if b, err := os.ReadFile(filepath.Join(*artifact, "v2", name)); err == nil {
				c.V2[name] = string(b)
			}
		}
	}
	c.TestWeights = readTable(*testWeights)
	c.TestSplitWeights = readTable(*testSplit)
	c.RaceSplitWeights = readTable(*raceSplit)
	c.Splits = readTable(*splits)
	c.Rsplits = readTable(*rsplits)
	tables, r := shardplan.WeightsEffective(c)
	if r.Code == 0 {
		if err := os.MkdirAll(*out, 0o755); err != nil {
			fmt.Fprintln(stderr, "shardplan weights-effective:", err)
			return 2
		}
		for _, name := range shardplan.EffectiveTables {
			if err := os.WriteFile(filepath.Join(*out, name), []byte(tables[name]), 0o644); err != nil {
				fmt.Fprintln(stderr, "shardplan weights-effective:", err)
				return 2
			}
		}
	}
	return emit(r, stdout, stderr)
}

func appendFile(path, text string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(text); err != nil {
		return errors.Join(err, f.Close())
	}
	return f.Close()
}

// zeroOrOne refuses a 0/1 flag value other than 0 or 1.
func zeroOrOne(verb, flagName, value string, stderr io.Writer) bool {
	if value == "0" || value == "1" {
		return true
	}
	fmt.Fprintf(stderr, "%s: %s must be 0 or 1, got %q\n", verb, flagName, value)
	return false
}

// runG2Compare (CHAOS-15424) reads one <leg>.g2 receipt file per test leg and prints G2Compare's verdict: exit 0 all equal, exit 1 a
// leg missing, extra or different, exit 2 a call that does not read.
func runG2Compare(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	want := fs.String("want", "", "the expected test legs, comma separated")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var legs []string
	if *want != "" {
		legs = strings.Split(*want, ",")
	}
	var receipts []shardplan.G2Receipt
	for _, path := range fs.Args() {
		leg, ok := strings.CutSuffix(filepath.Base(path), ".g2")
		if !ok {
			fmt.Fprintln(stderr, "shardplan g2-compare:", path, "is not a <leg>.g2 file")
			return 2
		}
		b, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintln(stderr, "shardplan g2-compare:", err)
			return 2
		}
		receipts = append(receipts, shardplan.G2Receipt{Leg: leg, Text: string(b)})
	}
	return emit(shardplan.G2Compare(legs, receipts), stdout, stderr)
}

// runRunGuard (CHAOS-15209 S3c) reads two test-plan -walls outputs and prints RunGuard's decision: exit 0 keeps the shares,
// exit 1 falls back to the committed split rows, exit 2 is a walls file that does not read.
func runRunGuard(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	shares := fs.String("shares", "", "the test-plan -walls output of the plan with the v2 shares")
	committed := fs.String("committed", "", "the test-plan -walls output of the plan with the committed split rows")
	if !parse(fs, args, stderr) {
		return 2
	}
	if *shares == "" || *committed == "" {
		fmt.Fprintln(stderr, "shardplan run-guard: -shares and -committed are required")
		return 2
	}
	var text [2]string
	for i, path := range []string{*shares, *committed} {
		b, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintln(stderr, "shardplan run-guard:", err)
			return 2
		}
		text[i] = string(b)
	}
	return emit(shardplan.RunGuard(text[0], text[1]), stdout, stderr)
}

// runJobTimeout prints JobTimeout's -timeout, or its refusal line with exit 2.
func runJobTimeout(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	constMin := fs.String("min", "", "the constant -timeout of the call, in minutes")
	capMin := fs.String("cap", "", "the job cap in minutes (CHECK_GO_JOB_CAP_MIN); empty: no cap")
	start := fs.String("start", "", "the job start in epoch seconds (CHECK_GO_JOB_START)")
	now := fs.String("now", "", "the time now in epoch seconds")
	ci := fs.String("ci", "", "1 in CI (GITHUB_ACTIONS=true), where no cap refuses; else 0")
	if !parse(fs, args, stderr) || !zeroOrOne("shardplan job-timeout", "-ci", *ci, stderr) {
		return 2
	}
	nowSet := false
	fs.Visit(func(f *flag.Flag) { nowSet = nowSet || f.Name == "now" })
	if !nowSet {
		fmt.Fprintln(stderr, "shardplan job-timeout: -now is required")
		return 2
	}
	tmo, err := shardplan.JobTimeout(*constMin, *capMin, *start, *now, *ci == "1")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	fmt.Fprintln(stdout, tmo)
	return 0
}

// runAuthRaceTimeout prints AuthRaceTimeoutMin's minutes for the rows of -weights, or its refusal as die of check_go.sh prints
// it, with exit 2.
func runAuthRaceTimeout(fs *flag.FlagSet, args []string, stdout, stderr io.Writer) int {
	weights := fs.String("weights", "", "the race weight rows (key<TAB>seconds), as race_weights_rows prints them")
	packages := fs.String("packages", "", "the AUTH_PACKAGES entries, space separated")
	if !parse(fs, args, stderr) {
		return 2
	}
	rows, err := os.ReadFile(*weights)
	if err != nil {
		fmt.Fprintln(stderr, "shardplan auth-race-timeout:", err)
		return 2
	}
	m, err := shardplan.AuthRaceTimeoutMin(strings.NewReader(string(rows)), strings.Fields(*packages))
	if err != nil {
		fmt.Fprintln(stderr, "ERROR:", err)
		return 2
	}
	fmt.Fprintln(stdout, m)
	return 0
}
