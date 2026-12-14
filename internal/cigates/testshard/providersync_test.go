package testshard_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-8166: internal/providersync runs in every race leg, one weight-balanced test-name shard each. Go port of section 7 of
// tests/tooling/test_go_quality_legs.py. Each guard has a `...Planted...` companion that feeds it a planted defect.

// providersyncSliceFailed is the die message of ci/check_go.sh when the slicer of a providersync shard fails.
const providersyncSliceFailed = "shardplan providersync failed"

func providersyncWeights(t *testing.T) string {
	t.Helper()
	return filepath.Join(repoRoot(t), "ci", "go_providersync_race_weights.tsv")
}

func providersyncWrite(t *testing.T, name, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// providersyncNames: the Test* names of the real providersync race listing (produced once).
func providersyncNames(t *testing.T) []string {
	t.Helper()
	b := providersyncRaceListing(t)
	var names []string
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "Test") {
			names = append(names, l)
		}
	}
	if len(names) == 0 {
		t.Fatal("go test -list reported no providersync test")
	}
	return names
}

// providersyncSlicing cuts the providersync test names into count race slices and returns slice shard: the slicer
// check_go.sh builds (shardplan providersync) or a planted awk program.
type providersyncSlicing func(t *testing.T, weights string, names []string, shard, count int) ([]string, error)

// providersyncPlanner is shardplan.Providersync; a test with no row weighs defw ("" = its default, 20).
func providersyncPlanner(defw string) providersyncSlicing {
	return func(t *testing.T, weights string, names []string, shard, count int) ([]string, error) {
		t.Helper()
		r := shardplan.Providersync(shardplan.ProvidersyncConfig{Shard: strconv.Itoa(shard), Count: strconv.Itoa(count), Defw: defw,
			Weights: planTable(weights)}, strings.Join(names, "\n")+"\n")
		if err := planErr(r); err != nil {
			return nil, err
		}
		return strings.Fields(r.Stdout), nil
	}
}

// providersyncAwk is a planted slicer: the awk program in file awk, with shard, count and weights as its variables.
func providersyncAwk(awk string) providersyncSlicing {
	return func(t *testing.T, weights string, names []string, shard, count int) ([]string, error) {
		t.Helper()
		cmd := exec.Command("awk", "-v", "shard="+strconv.Itoa(shard), "-v", "count="+strconv.Itoa(count), "-v", "weights="+weights, "-f", awk)
		cmd.Stdin = strings.NewReader(strings.Join(names, "\n") + "\n")
		out, err := cmd.Output()
		return strings.Fields(string(out)), err
	}
}

func providersyncSorted(s []string) []string {
	c := append([]string(nil), s...)
	sort.Strings(c)
	return c
}

// providersyncPartitionProblem returns "" when the shards for counts 2..4 are an exact, non-empty partition of names.
func providersyncPartitionProblem(t *testing.T, slicer providersyncSlicing, weights string, names []string) string {
	t.Helper()
	for count := 2; count <= 4; count++ {
		var got []string
		for shard := 1; shard <= count; shard++ {
			part, err := slicer(t, weights, names, shard, count)
			if err != nil {
				return fmt.Sprintf("shard %d/%d: the slicer failed: %v", shard, count, err)
			}
			if len(part) == 0 {
				return fmt.Sprintf("providersync race shard %d/%d is empty", shard, count)
			}
			got = append(got, part...)
		}
		if strings.Join(providersyncSorted(got), "\n") != strings.Join(providersyncSorted(names), "\n") {
			return fmt.Sprintf("count %d: not an exact partition", count)
		}
	}
	return ""
}

func providersyncParseWeights(t *testing.T, path string) (keys []string, weights map[string]int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	weights = map[string]int{}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(l) == "" || strings.HasPrefix(l, "#") {
			continue
		}
		f := strings.Split(l, "\t")
		n, err := strconv.Atoi(f[1])
		if err != nil {
			t.Fatalf("bad weight row %q", l)
		}
		keys = append(keys, f[0])
		weights[f[0]] = n
	}
	return keys, weights
}

// providersyncWeightsProblem returns "" when the weights are sorted, unique, name real tests and balance 3 shards.
func providersyncWeightsProblem(t *testing.T, slicer providersyncSlicing, weightsPath string, names []string) string {
	t.Helper()
	keys, weights := providersyncParseWeights(t, weightsPath)
	if !sort.StringsAreSorted(keys) {
		return "weight keys are not sorted"
	}
	seen := map[string]bool{}
	real := map[string]bool{}
	for _, n := range names {
		real[n] = true
	}
	maxW := 0
	for _, k := range keys {
		if seen[k] {
			return "duplicate weight key " + k
		}
		seen[k] = true
		if !real[k] {
			return "a weight names a missing test: " + k
		}
		if weights[k] > maxW {
			maxW = weights[k]
		}
	}
	var totals []int
	sum, max := 0, 0
	for shard := 1; shard <= 3; shard++ {
		part, err := slicer(t, weightsPath, names, shard, 3)
		if err != nil {
			return "the slicer failed: " + err.Error()
		}
		tot := 0
		for _, n := range part {
			w, ok := weights[n]
			if !ok {
				w = 20
			}
			tot += w
		}
		totals = append(totals, tot)
		sum += tot
		if tot > max {
			max = tot
		}
	}
	// Graham's bound for longest-first packing: no shard above the mean plus (m-1)/m of the heaviest single test.
	if float64(max) > float64(sum)/3+float64(maxW)*2/3 {
		return fmt.Sprintf("shards do not balance: %v", totals)
	}
	return ""
}

func TestProvidersyncEveryTestIsInExactlyOneRaceShard(t *testing.T) {
	t.Parallel()
	if p := providersyncPartitionProblem(t, providersyncPlanner(""), providersyncWeights(t), providersyncNames(t)); p != "" {
		t.Fatal(p)
	}
}

func TestProvidersyncPlantedPartitionGuardFailsOnLostDuplicatedOrEmptyShard(t *testing.T) {
	t.Parallel()
	weights := providersyncWeights(t)
	names := providersyncNames(t)
	mutants := map[string]string{
		"loses a test":      "$0 ~ /^Test/ && NR > 1 && (++n - 1) % count + 1 == shard { print }\n",
		"duplicates a test": "NR == 1 { first = $0 }\n$0 ~ /^Test/ { n++; if ((n - 1) % count + 1 == shard) print }\nEND { if (shard == 1 && count > 1) print first }\n",
		"empty last shard":  "$0 ~ /^Test/ && shard < count { print }\n",
	}
	for name, body := range mutants {
		if providersyncPartitionProblem(t, providersyncAwk(providersyncWrite(t, "m.awk", body)), weights, names) == "" {
			t.Errorf("partition guard accepted a slicer that %s", name)
		}
	}
}

func TestProvidersyncRaceWeightsNameRealTestsAndBalance(t *testing.T) {
	t.Parallel()
	if p := providersyncWeightsProblem(t, providersyncPlanner(""), providersyncWeights(t), providersyncNames(t)); p != "" {
		t.Fatal(p)
	}
}

func TestProvidersyncPlantedWeightsGuardFailsOnUnsortedMissingDuplicateAndUnbalanced(t *testing.T) {
	t.Parallel()
	weights := providersyncWeights(t)
	names := providersyncNames(t)
	keys, _ := providersyncParseWeights(t, weights)
	if len(keys) < 2 {
		t.Fatal("real weights table has fewer than two rows")
	}
	row := func(k string, w int) string { return k + "\t" + strconv.Itoa(w) + "\n" }
	cases := map[string]string{
		"unsorted":  row(keys[1], 1000) + row(keys[0], 1000),
		"missing":   row(keys[0], 1000) + row("TestNoSuchProvidersyncTest", 5),
		"duplicate": row(keys[0], 1000) + row(keys[0], 1000),
	}
	for name, body := range cases {
		if providersyncWeightsProblem(t, providersyncPlanner(""), providersyncWrite(t, "w.tsv", body), names) == "" {
			t.Errorf("weights guard accepted a %s table", name)
		}
	}
	// A slicer that puts every test in shard 1 is a lopsided split the balance bound must refuse.
	lopsided := providersyncAwk(providersyncWrite(t, "lop.awk", "$0 ~ /^Test/ && shard == 1 { print }\n"))
	if providersyncWeightsProblem(t, lopsided, weights, names) == "" {
		t.Error("weights guard accepted an unbalanced split")
	}
}

func providersyncCalls(calls []string) []string {
	var r []string
	for _, c := range calls {
		if strings.HasSuffix(c, "./internal/providersync") {
			r = append(r, c)
		}
	}
	return r
}

// providersyncSlicer writes a planted slicer for GO_PROVIDERSYNC_RACE_SHARD_CMD: a program that takes the flags of
// `shardplan providersync` (-shard K -count N -weights W) and runs the planted awk with them as its variables.
func providersyncSlicer(t *testing.T, awk string) string {
	t.Helper()
	script := "#!/usr/bin/env bash\nargs=()\nwhile [ \"$#\" -gt 1 ]; do args+=(-v \"${1#-}=$2\"); shift 2; done\nexec awk \"${args[@]}\" -f '" + awk + "'\n"
	p := filepath.Join(t.TempDir(), "slicer")
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// providersyncFixedSlicer writes a planted slicer for GO_PROVIDERSYNC_RACE_SHARD_CMD that prints the real slices of the
// leg's 3 race slices (shardplan providersync over the real weights and listing), less the names of drop.
func providersyncFixedSlicer(t *testing.T, drop ...string) string {
	t.Helper()
	weights, names := providersyncWeights(t), providersyncNames(t)
	gone := map[string]bool{}
	for _, n := range drop {
		gone[n] = true
	}
	dir := t.TempDir()
	for shard := 1; shard <= 3; shard++ {
		part, err := providersyncPlanner("")(t, weights, names, shard, 3)
		if err != nil {
			t.Fatal(err)
		}
		var keep []string
		for _, n := range part {
			if !gone[n] {
				keep = append(keep, n+"\n")
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "slice-"+strconv.Itoa(shard)), []byte(strings.Join(keep, "")), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	script := "#!/usr/bin/env bash\ncat >/dev/null\nshard=\ncount=\nwhile [ \"$#\" -gt 1 ]; do\n\tcase \"$1\" in -shard) shard=$2 ;; -count) count=$2 ;; esac\n\tshift 2\ndone\n" +
		"[ \"${count}\" = 3 ] || exit 2\nexec cat '" + dir + "'/slice-\"${shard}\"\n"
	p := filepath.Join(dir, "slicer")
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func providersyncRunLeg(t *testing.T, env ...string) legRun {
	t.Helper()
	return runCheckGo(t, env, false, "ci-leg", "race", "1", "3")
}

func TestProvidersyncRaceLegWhoseShardsDoNotPartitionFailsBeforeAnyTestRuns(t *testing.T) {
	t.Parallel()
	empty := providersyncWrite(t, "empty.tsv", "# no rows\n")
	r := providersyncRunLeg(t, "GO_PROVIDERSYNC_RACE_WEIGHTS="+empty)
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if !strings.Contains(r.Stderr, providersyncSliceFailed) {
		t.Errorf("missing slicer failure message: %s", r.Stderr)
	}
	if len(providersyncCalls(r.Calls)) != 0 {
		t.Errorf("a providersync test ran: %v", r.Calls)
	}
}

func TestProvidersyncPlantedRaceLegWithRealWeightsPassesTheShardCheck(t *testing.T) {
	t.Parallel()
	r := providersyncRunLeg(t)
	if r.Err != nil {
		t.Fatalf("clean leg failed: %v\n%s%s", r.Err, r.Stderr, r.Stdout)
	}
	if strings.Contains(r.Stderr, providersyncSliceFailed) || len(providersyncCalls(r.Calls)) != 1 {
		t.Errorf("clean leg shows the planted failure or no slice run: %s %v", r.Stderr, r.Calls)
	}
}

// providersyncRunNames: the test names of the -run regex of a recorded providersync call.
func providersyncRunNames(t *testing.T, call string) []string {
	t.Helper()
	w := strings.Fields(call)
	for i, x := range w {
		if x == "-run" && i+1 < len(w) {
			re := w[i+1]
			if !strings.HasPrefix(re, "^(") || !strings.HasSuffix(re, ")$") {
				t.Fatalf("unexpected -run regex %q", re)
			}
			return strings.Split(re[2:len(re)-2], "|")
		}
	}
	t.Fatalf("no -run in %q", call)
	return nil
}

func providersyncAssertListingCall(t *testing.T, r legRun) {
	t.Helper()
	var calls []string
	for _, c := range r.ListCalls {
		if strings.HasSuffix(c, "./internal/providersync") {
			calls = append(calls, c)
		}
	}
	if len(calls) == 0 {
		t.Fatal("the providersync listing was never requested")
	}
	for _, c := range calls {
		if !strings.Contains(" "+c+" ", " -race ") {
			t.Errorf("listing is not the race build's: %s", c)
		}
		if !strings.Contains(" "+c+" ", " -list .* ") {
			t.Errorf("listing is not of every name: %s", c)
		}
	}
}

func TestProvidersyncEachRaceLegRunsExactlyItsOwnSlice(t *testing.T) {
	t.Parallel()
	weights := providersyncWeights(t)
	names := providersyncNames(t)
	var union []string
	for shard := 1; shard <= 3; shard++ {
		r := runCheckGo(t, nil, false, "ci-leg", "race", strconv.Itoa(shard), "3")
		if r.Err != nil {
			t.Fatalf("leg %d: %v\n%s%s", shard, r.Err, r.Stderr, r.Stdout)
		}
		calls := providersyncCalls(r.Calls)
		if len(calls) != 1 {
			t.Fatalf("leg %d: want one providersync call, got %v", shard, calls)
		}
		ran := providersyncRunNames(t, calls[0])
		want, err := providersyncPlanner("")(t, weights, names, shard, 3)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(providersyncSorted(ran), "\n") != strings.Join(providersyncSorted(want), "\n") {
			t.Errorf("leg %d does not run its own slice", shard)
		}
		union = append(union, ran...)
		providersyncAssertListingCall(t, r)
	}
	if strings.Join(providersyncSorted(union), "\n") != strings.Join(providersyncSorted(names), "\n") {
		t.Error("the legs' slices are not the listed set")
	}
}

func TestProvidersyncPlantedLegSliceDiffersFromTheExpectedSliceUnderAnotherSlicer(t *testing.T) {
	t.Parallel()
	// A valid partition with another assignment: leg 1 runs a different slice, so the own-slice comparison must see it.
	weights := providersyncWeights(t)
	names := providersyncNames(t)
	rr := providersyncWrite(t, "rr.awk", "$0 ~ /^Test/ { n++; if ((n - 1) % count + 1 == shard) print }\n")
	r := providersyncRunLeg(t, "GO_PROVIDERSYNC_RACE_SHARD_CMD="+providersyncSlicer(t, rr))
	if r.Err != nil {
		t.Fatalf("round-robin partition leg failed: %v\n%s", r.Err, r.Stderr)
	}
	calls := providersyncCalls(r.Calls)
	if len(calls) != 1 {
		t.Fatalf("want one providersync call: %v", calls)
	}
	ran := providersyncRunNames(t, calls[0])
	want, _ := providersyncPlanner("")(t, weights, names, 1, 3)
	if strings.Join(providersyncSorted(ran), "\n") == strings.Join(providersyncSorted(want), "\n") {
		t.Error("the planted slicer produced the same slice; the own-slice guard could not fail")
	}
}

func TestProvidersyncSlicerThatLosesATestFailsTheLegAtThePartitionCheck(t *testing.T) {
	t.Parallel()
	// Every shard stays non-empty, so only the exact-partition comparison can catch the lost test.
	broken := providersyncFixedSlicer(t, providersyncNames(t)[0])
	r := providersyncRunLeg(t, "GO_PROVIDERSYNC_RACE_SHARD_CMD="+broken)
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if !strings.Contains(r.Stderr, "not an exact partition") {
		t.Errorf("missing partition message: %s", r.Stderr)
	}
	if len(providersyncCalls(r.Calls)) != 0 {
		t.Errorf("a providersync test ran: %v", r.Calls)
	}
}

func TestProvidersyncPlantedLostTestSlicerIsTheOnlyDifferenceFromTheRealSlicer(t *testing.T) {
	t.Parallel()
	// The same fixed slicer with no name dropped: the leg passes, so the failure above comes from the lost test alone.
	same := providersyncFixedSlicer(t)
	r := providersyncRunLeg(t, "GO_PROVIDERSYNC_RACE_SHARD_CMD="+same)
	if r.Err != nil || strings.Contains(r.Stderr, "not an exact partition") {
		t.Fatalf("unmutated copy failed: %v\n%s", r.Err, r.Stderr)
	}
}

func TestProvidersyncFailingSliceFailsTheLegAndStopsIt(t *testing.T) {
	t.Parallel()
	// The stand-in fails ONLY the providersync slice, so `|| true` on that call would be visible.
	r := providersyncRunLeg(t, "FAKE_GO_FAIL_ONLY=providersync")
	if len(providersyncCalls(r.Calls)) == 0 {
		t.Fatal("the providersync slice was never run")
	}
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if strings.Contains(r.Stdout, "ci-leg race: OK") || strings.Contains(r.Stdout, "<== stage race 1/3 done") {
		t.Errorf("leg reported success: %s", r.Stdout)
	}
	if len(r.Calls) != len(providersyncCalls(r.Calls)) {
		t.Errorf("the leg went on to the package run after a failed slice: %v", r.Calls)
	}
}

func TestProvidersyncFailingPackageRaceRunFailsTheLegAfterAGreenSlice(t *testing.T) {
	t.Parallel()
	r := providersyncRunLeg(t, "FAKE_GO_FAIL_ONLY=packages")
	if len(providersyncCalls(r.Calls)) == 0 {
		t.Fatal("the providersync slice was never run")
	}
	if len(r.Calls) == len(providersyncCalls(r.Calls)) {
		t.Fatal("the package run was never reached")
	}
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if strings.Contains(r.Stdout, "<== stage race 1/3 done") || strings.Contains(r.Stdout, "ci-leg race: OK") {
		t.Errorf("leg reported success: %s", r.Stdout)
	}
}

func TestProvidersyncPlantedFailureGuardsSeeAGreenLegWhenNothingFails(t *testing.T) {
	t.Parallel()
	// Without FAKE_GO_FAIL_ONLY the same leg ends OK, so the two failure tests above assert a real difference.
	r := providersyncRunLeg(t)
	if r.Err != nil {
		t.Fatalf("clean leg failed: %v\n%s", r.Err, r.Stderr)
	}
	if !strings.Contains(r.Stdout, "ci-leg race: OK") || !strings.Contains(r.Stdout, "<== stage race 1/3 done") {
		t.Errorf("clean leg lacks the OK/done lines: %s", r.Stdout)
	}
	if len(r.Calls) == len(providersyncCalls(r.Calls)) {
		t.Error("clean leg did not reach the package run")
	}
}

func TestProvidersyncNonTestNameInTheRaceListingFailsBeforeAnyTestRuns(t *testing.T) {
	t.Parallel()
	r := providersyncRunLeg(t, "FAKE_GO_LIST_EXTRA=FuzzSomething")
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if !strings.Contains(r.Stderr, "FuzzSomething") || !strings.Contains(r.Stderr, "no race shard would run") {
		t.Errorf("missing non-Test message: %s", r.Stderr)
	}
	providersyncAssertListingCall(t, r)
	if len(providersyncCalls(r.Calls)) != 0 {
		t.Errorf("a providersync test ran: %v", r.Calls)
	}
}

func TestProvidersyncPlantedListingWithoutExtraNameIsAccepted(t *testing.T) {
	t.Parallel()
	r := providersyncRunLeg(t)
	if r.Err != nil || strings.Contains(r.Stderr, "no race shard would run") {
		t.Fatalf("clean listing rejected: %v\n%s", r.Err, r.Stderr)
	}
	providersyncAssertListingCall(t, r)
}

func providersyncSwapAwk(t *testing.T) string {
	return providersyncWrite(t, "swap.awk",
		"NR == 1 { first = $0 }\n"+
			"$0 ~ /^Test/ { n++; if ((n - 1) % count + 1 == shard) {"+
			" if (shard == 2 && !done) { done = 1; print first } else print } }\n")
}

func TestProvidersyncSlicerThatSwapsATestFailsAtTheSetCompare(t *testing.T) {
	t.Parallel()
	// Shard 2 runs the first test instead of its own first one: every shard non-empty, count unchanged, so only the
	// sorted-set comparison can catch "one test twice, one test lost".
	r := providersyncRunLeg(t, "GO_PROVIDERSYNC_RACE_SHARD_CMD="+providersyncSlicer(t, providersyncSwapAwk(t)))
	if r.Err == nil {
		t.Fatalf("leg passed: %s", r.Stdout)
	}
	if !strings.Contains(r.Stderr, "not an exact partition") {
		t.Errorf("missing partition message: %s", r.Stderr)
	}
	if len(providersyncCalls(r.Calls)) != 0 {
		t.Errorf("a providersync test ran: %v", r.Calls)
	}
}

func TestProvidersyncPlantedSwapSlicerKeepsEveryShardNonEmptyAndTheCount(t *testing.T) {
	t.Parallel()
	// Proves the swap mutant evades the cheap checks (non-empty shards, same total), so the set compare is the only catch.
	names := providersyncNames(t)
	weights := providersyncWeights(t)
	swap := providersyncAwk(providersyncSwapAwk(t))
	total := 0
	for shard := 1; shard <= 3; shard++ {
		part, err := swap(t, weights, names, shard, 3)
		if err != nil || len(part) == 0 {
			t.Fatalf("shard %d empty or failed: %v", shard, err)
		}
		total += len(part)
	}
	if total != len(names) {
		t.Errorf("swap mutant changes the count: %d vs %d", total, len(names))
	}
	if providersyncPartitionProblem(t, swap, weights, names) == "" {
		t.Error("the partition guard did not catch the swap mutant")
	}
}

func providersyncBalanceSizes(t *testing.T, slicer providersyncSlicing) []int {
	t.Helper()
	// One heavy listed test and six unlisted ones over three shards.
	weights := providersyncWrite(t, "w.tsv", "TestHeavy\t1000\n")
	names := []string{"TestHeavy"}
	for _, c := range "ABCDEF" {
		names = append(names, "Test"+string(c))
	}
	var sizes []int
	for shard := 1; shard <= 3; shard++ {
		part, err := slicer(t, weights, names, shard, 3)
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, len(part))
		if shard == 1 && (len(part) != 1 || part[0] != "TestHeavy") {
			sizes = append(sizes, -1) // heavy test not alone: flagged by the caller
		}
	}
	return sizes
}

func TestProvidersyncSlicerBalancesByWeightAndWeighsAnUnlistedTest(t *testing.T) {
	t.Parallel()
	// By weight the heavy test sits alone and the six unlisted tests (default weight > 0) split 3/3.
	got := providersyncBalanceSizes(t, providersyncPlanner(""))
	if fmt.Sprint(got) != "[1 3 3]" {
		t.Fatalf("sizes %v, want [1 3 3]", got)
	}
}

func TestProvidersyncPlantedSlicerIgnoringWeightsOrWeighingUnlistedZeroIsCaught(t *testing.T) {
	t.Parallel()
	rr := providersyncAwk(providersyncWrite(t, "rr.awk", "$0 ~ /^Test/ { n++; if ((n - 1) % count + 1 == shard) print }\n"))
	if got := fmt.Sprint(providersyncBalanceSizes(t, rr)); got == "[1 3 3]" {
		t.Errorf("a slicer ignoring weights was not caught: %s", got)
	}
	if got := fmt.Sprint(providersyncBalanceSizes(t, providersyncPlanner("0"))); got == "[1 3 3]" {
		t.Errorf("a slicer weighing unlisted tests 0 was not caught: %s", got)
	}
}

// providersyncOffPackages: the race split packages of ci/go_race_providersync_off.tsv, whose part legs run no providersync slice.
func providersyncOffPackages(t *testing.T) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "ci", "go_race_providersync_off.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	off := map[string]bool{}
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			off[l] = true
		}
	}
	return off
}

// providersyncSliceLegs: the race legs of a race plan (legs[k] = the plan rows of leg k of count) that run a providersync slice:
// the legs with no part of a package of ci/go_race_providersync_off.tsv, or every leg when fewer than 5 are left.
func providersyncSliceLegs(t *testing.T, legs map[int][]string, count int) map[int]bool {
	t.Helper()
	off := providersyncOffPackages(t)
	on := map[int]bool{}
	n := 0
	for k := 1; k <= count; k++ {
		on[k] = true
		for _, row := range legs[k] {
			if f := strings.Split(row, "\t"); len(f) == 5 && f[0] == "." && off[f[2]] {
				on[k] = false
			}
		}
		if on[k] {
			n++
		}
	}
	if n < 5 {
		for k := 1; k <= count; k++ {
			on[k] = true
		}
	}
	return on
}

// providersyncOffLeg is one race leg of the off-leg cell: whether it ran a part of the listed package, and the test names of
// each providersync -run it made.
type providersyncOffLeg struct {
	listedPart bool
	slices     [][]string
}

// providersyncOffLegCount: the 3 parts of the listed package leave at least 5 of the legs free.
const providersyncOffLegCount = 8

// providersyncOffLegDefects: a leg that ran a part of a listed package ran no providersync slice, every other leg ran one, the
// slices hold every listed name once and no other name, and the legs hold at least 1 listed-part leg and 5 other legs.
func providersyncOffLegDefects(legs []providersyncOffLeg, names []string) []string {
	var defects []string
	seen := map[string]int{}
	off, on := 0, 0
	for i, l := range legs {
		switch {
		case l.listedPart && len(l.slices) != 0:
			defects = append(defects, fmt.Sprintf("leg %d ran a part of a listed package and %d providersync slice(s), want 0", i+1, len(l.slices)))
		case !l.listedPart && len(l.slices) != 1:
			defects = append(defects, fmt.Sprintf("leg %d ran no part of a listed package and %d providersync slice(s), want 1", i+1, len(l.slices)))
		}
		if l.listedPart {
			off++
		} else {
			on++
		}
		for _, s := range l.slices {
			for _, n := range s {
				seen[n]++
			}
		}
	}
	if off == 0 || on < 5 {
		defects = append(defects, fmt.Sprintf("%d leg(s) ran a part of a listed package and %d did not: the cell needs at least 1 and 5", off, on))
	}
	for _, n := range names {
		if seen[n] != 1 {
			defects = append(defects, fmt.Sprintf("providersync test %s is in %d slice(s), want 1", n, seen[n]))
		}
		delete(seen, n)
	}
	for n := range seen {
		defects = append(defects, "providersync slice name "+n+" is not a listed test")
	}
	sort.Strings(defects)
	return defects
}

// providersyncOffLegRuns runs ci-leg race K of providersyncOffLegCount for every leg K, side by side, with env.
func providersyncOffLegRuns(t *testing.T, env ...string) []providersyncOffLeg {
	t.Helper()
	legs := make([]providersyncOffLeg, providersyncOffLegCount)
	t.Run("legs", func(t *testing.T) {
		for k := 1; k <= providersyncOffLegCount; k++ {
			t.Run(strconv.Itoa(k), func(t *testing.T) {
				t.Parallel()
				r := runCheckGo(t, env, false, "ci-leg", "race", strconv.Itoa(k), strconv.Itoa(providersyncOffLegCount))
				if r.Err != nil {
					t.Fatalf("leg %d: %v\n%s%s", k, r.Err, r.Stderr, r.Stdout)
				}
				leg := providersyncOffLeg{listedPart: strings.Contains(r.Stdout, " of internal/cigates/affected, alone: ")}
				for _, c := range providersyncCalls(r.Calls) {
					leg.slices = append(leg.slices, providersyncRunNames(t, c))
				}
				legs[k-1] = leg
			})
		}
	})
	return legs
}

// A race leg that runs a part of a package of the providersync off table runs no providersync slice; every other leg runs one
// (a part leg of an unlisted package too), and the slices hold every providersync test once.
func TestProvidersyncLegsOfAListedPartRunNoSliceAndTheOtherLegsRunEveryTestOnce(t *testing.T) {
	t.Parallel()
	off := providersyncWrite(t, "off.tsv", "# the cell's table\ninternal/cigates/affected\n")
	legs := providersyncOffLegRuns(t, "GO_RACE_PROVIDERSYNC_OFF="+off)
	for _, d := range providersyncOffLegDefects(legs, providersyncNames(t)) {
		t.Error(d)
	}
}

func TestProvidersyncPlantedOffLegDefectsAreSeen(t *testing.T) {
	t.Parallel()
	names := []string{"TestA", "TestB", "TestC", "TestD", "TestE", "TestF"}
	clean := func() []providersyncOffLeg {
		legs := []providersyncOffLeg{{listedPart: true}}
		for _, n := range names[:5] {
			legs = append(legs, providersyncOffLeg{slices: [][]string{{n}}})
		}
		legs[5].slices[0] = append(legs[5].slices[0], names[5])
		return legs
	}
	if d := providersyncOffLegDefects(clean(), names); len(d) != 0 {
		t.Fatalf("the clean legs show defects: %v", d)
	}
	for _, c := range []struct {
		name  string
		plant func(legs []providersyncOffLeg) []providersyncOffLeg
		want  string
	}{
		{"the listed-part leg still slices", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[0].slices = [][]string{{names[5]}}
			l[5].slices[0] = l[5].slices[0][:1]
			return l
		}, "leg 1 ran a part of a listed package and 1 providersync slice(s), want 0"},
		{"a slice leg runs none", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[2].slices = nil
			return l
		}, "leg 3 ran no part of a listed package and 0 providersync slice(s), want 1"},
		{"a test in no slice", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[5].slices[0] = l[5].slices[0][:1]
			return l
		}, "providersync test TestF is in 0 slice(s), want 1"},
		{"a test in two slices", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[1].slices[0] = append(l[1].slices[0], names[1])
			return l
		}, "providersync test TestB is in 2 slice(s), want 1"},
		{"a name that is no listed test", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[1].slices[0] = append(l[1].slices[0], "TestZz")
			return l
		}, "providersync slice name TestZz is not a listed test"},
		{"no listed-part leg", func(l []providersyncOffLeg) []providersyncOffLeg {
			l[0].listedPart = false
			l[0].slices = [][]string{{names[5]}}
			l[5].slices[0] = l[5].slices[0][:1]
			return l
		}, "0 leg(s) ran a part of a listed package and 6 did not"},
	} {
		found := false
		for _, d := range providersyncOffLegDefects(c.plant(clean()), names) {
			found = found || strings.Contains(d, c.want)
		}
		if !found {
			t.Errorf("%s: no defect %q", c.name, c.want)
		}
	}
}

// The providersync off table holds race split packages, one per row, sorted, with no repeat: the race plan refuses any other row.
func TestTheProvidersyncOffTableHoldsSortedRaceSplitPackagesOnce(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, rows, want string }{
		{"shipped", "", ""},
		{"not sorted", "internal/cigates/docs\ninternal/cigates/affected\n", "internal/cigates/affected after internal/cigates/docs"},
		{"repeat", "internal/cigates/affected\ninternal/cigates/affected\n", "internal/cigates/affected after internal/cigates/affected"},
		{"no split package", "internal/providersync\n", "internal/providersync is no race split package"},
		{"two fields", "internal/cigates/affected\t3\n", "bad row"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var env []string
			if c.rows != "" {
				env = []string{"GO_RACE_PROVIDERSYNC_OFF=" + providersyncWrite(t, "off.tsv", "# planted\n"+c.rows)}
			}
			_, errs, err := checkGo(t, env, "race-shard-plan", "1", strconv.Itoa(providersyncOffLegCount))
			switch {
			case c.want == "" && err != nil:
				t.Errorf("the shipped table: race-shard-plan 1 %d failed: %v\n%s", providersyncOffLegCount, err, errs)
			case c.want != "" && (err == nil || !strings.Contains(errs, c.want)):
				t.Errorf("race-shard-plan 1 %d: err=%v, want a refusal naming %q\n%s", providersyncOffLegCount, err, c.want, errs)
			}
		})
	}
}

// A bad row of the providersync off table fails every race leg call before any go test runs, also on a go-quality selection
// without internal/providersync, where no leg plans a providersync slice.
func TestABadProvidersyncOffRowFailsEveryRaceLegCallWhoseSelectionHasNoProvidersync(t *testing.T) {
	t.Parallel()
	count := strconv.Itoa(providersyncOffLegCount)
	selection := providersyncWrite(t, "selection.txt", "AFFECTED 1\ninternal/cigates/docs\n")
	t.Run("shipped", func(t *testing.T) {
		t.Parallel()
		out, errs, err := checkGo(t, []string{"GO_QUALITY_SELECTION_FILE=" + selection}, "race-shard-plan", "1", count)
		if err != nil {
			t.Fatalf("the shipped table: race-shard-plan 1 %s failed: %v\n%s", count, err, errs)
		}
		if strings.Contains(out, "\tinternal/providersync\n") {
			t.Errorf("race-shard-plan 1 %s planned internal/providersync on a selection without it:\n%s", count, out)
		}
	})
	for _, c := range []struct{ name, rows, want string }{
		{"not sorted", "internal/cigates/docs\ninternal/cigates/affected\n", "internal/cigates/affected after internal/cigates/docs"},
		{"repeat", "internal/cigates/affected\ninternal/cigates/affected\n", "internal/cigates/affected after internal/cigates/affected"},
		{"no split package", "internal/providersync\n", "internal/providersync is no race split package"},
		{"two fields", "internal/cigates/affected\t3\n", "bad row"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			env := []string{"GO_QUALITY_SELECTION_FILE=" + selection, "GO_RACE_PROVIDERSYNC_OFF=" + providersyncWrite(t, "off.tsv", "# planted\n"+c.rows)}
			if _, errs, err := checkGo(t, env, "race-shard-plan", "1", count); err == nil || !strings.Contains(errs, c.want) {
				t.Errorf("race-shard-plan 1 %s: err=%v, want a refusal naming %q\n%s", count, err, c.want, errs)
			}
			r := runCheckGo(t, env, false, "ci-leg", "race", "1", count)
			if r.Err == nil || !strings.Contains(r.Stderr, c.want) {
				t.Errorf("ci-leg race 1 %s: err=%v, want a refusal naming %q\n%s%s", count, r.Err, c.want, r.Stderr, r.Stdout)
			}
			if len(r.Calls) != 0 {
				t.Errorf("ci-leg race 1 %s ran go test before the refusal: %q", count, r.Calls)
			}
		})
	}
}

// planCountingPlanner stands for the built planner: it logs each plan call (one line) to PLAN_CALL_LOG, then runs the real one.
const planCountingPlanner = `#!/usr/bin/env bash
[ "${1:-}" != plan ] || printf '%s\n' "$*" >>"${PLAN_CALL_LOG}"
exec "${REAL_SHARDPLAN}" "$@"
`

// One race leg call (race-shard-plan and ci-leg race) makes as many shardplan plan calls at 16 legs as at 8: the providersync
// off-leg scan plans all legs in one call, so the cost of a leg does not grow with the leg count.
func TestARaceLegCallMakesAsManyPlanCallsAtSixteenLegsAsAtEight(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	if _, errs, err := checkGo(t, []string{"TMPDIR=" + tmp}, "race-shard-plan", "1", "1"); err != nil {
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
	if err := os.WriteFile(realBin, []byte(planCountingPlanner), 0o755); err != nil {
		t.Fatal(err)
	}
	off := providersyncWrite(t, "off.tsv", "# the cell's table\ninternal/cigates/affected\n")
	planCalls := func(verb string, count int) int {
		t.Helper()
		log := filepath.Join(t.TempDir(), "plan-calls")
		env := []string{"TMPDIR=" + tmp, "REAL_SHARDPLAN=" + moved, "PLAN_CALL_LOG=" + log, "GO_RACE_PROVIDERSYNC_OFF=" + off}
		n := strconv.Itoa(count)
		if verb == "race-shard-plan" {
			if _, errs, err := checkGo(t, env, "race-shard-plan", "1", n); err != nil {
				t.Fatalf("race-shard-plan 1 %d: %v\n%s", count, err, errs)
			}
		} else {
			// The stand-in go fails the leg's first go test; the off-leg scan runs before any go test of the leg.
			r := runCheckGo(t, env, true, "ci-leg", "race", "1", n)
			if len(r.Calls) == 0 {
				t.Fatalf("ci-leg race 1 %d ran no go test, so it stopped before the off-leg scan: %v\n%s", count, r.Err, tail(r.Stderr))
			}
		}
		b, err := os.ReadFile(log)
		if err != nil {
			t.Fatalf("%s 1 %d logged no plan call: %v", verb, count, err)
		}
		return strings.Count(string(b), "\n")
	}
	for _, verb := range []string{"race-shard-plan", "ci-leg race"} {
		if at8, at16 := planCalls(verb, 8), planCalls(verb, 16); at16 != at8 {
			t.Errorf("%s 1 N: %d plan calls at 8 legs, %d at 16: the plan calls of one leg grow with the leg count", verb, at8, at16)
		}
	}
}
