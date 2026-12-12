package shardplan

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
)

// TestPlanConfig holds the settings of check_test_shard_plan in ci/check_go.sh: the shard, the test tables, the import path of
// the serial package (SERIAL_HEAVY_TEST_PACKAGE) and whether the go-quality selection filtered the lists
// (QUALITY_FILTER_ACTIVE=1). Tapart and Defw (TEST_DEFW, the weight of a package with no row; "" is 1) are given to the root
// module (".") only: a nested module's package with no row weighs 1.
type TestPlanConfig struct {
	Shard        string
	Count        string
	Weights      Table
	Pin          Table
	Splits       Table
	Tests        Table
	Tapart       Table
	Serial       string
	Defw         string
	Filtered     bool
	Walls        bool
	DecimalTests bool
}

// ModuleFrame starts the packages of one module in the input of TestPlan: "#module<TAB>dir<TAB>module path". An import
// path holds no tab, so no package line can be read as a frame line.
const ModuleFrame = "#module\t"

const testPlanPrefix = "shardplan test-plan: "

type testModule struct {
	dir     string
	modpath string
	pkgs    strings.Builder
}

func testModules(in string) ([]*testModule, error) {
	var mods []*testModule
	for _, line := range lines(in) {
		if rest, ok := strings.CutPrefix(line, ModuleFrame); ok {
			f := strings.Split(rest, "\t")
			if len(f) != 2 || f[0] == "" || f[1] == "" {
				return nil, errors.New("a #module line needs a directory and a module path: " + strconv.Quote(line))
			}
			mods = append(mods, &testModule{dir: f[0], modpath: f[1]})
			continue
		}
		if line == "" {
			continue
		}
		if len(mods) == 0 {
			return nil, errors.New("a package line before the first #module line: " + strconv.Quote(line))
		}
		mods[len(mods)-1].pkgs.WriteString(line + "\n")
	}
	if len(mods) == 0 {
		return nil, errors.New("the input holds no #module line")
	}
	return mods, nil
}

// shellLines are the lines a bash loop reads from "$(cmd)" through a here-string: the command substitution drops the
// trailing newlines and the here-string adds one, so an empty text is one empty line.
func shellLines(s string) []string {
	return strings.Split(strings.TrimRight(s, "\n"), "\n")
}

// tabFields is bash's IFS=$'\t' read -r of line into n variables: a tab is IFS white space, so tabs at either end are dropped,
// a run of tabs is one separator, and the last variable takes the rest of the line.
func tabFields(line string, n int) []string {
	out := make([]string, n)
	s := strings.Trim(line, "\t")
	for i := 0; i < n-1 && s != ""; i++ {
		head, rest, _ := strings.Cut(s, "\t")
		out[i] = head
		s = strings.TrimLeft(rest, "\t")
	}
	out[n-1] = s
	return out
}

// TestPlan is check_test_shard_plan SHARD COUNT of ci/check_go.sh over in: for each module of in (a ModuleFrame line, then
// its import paths after the go-quality filter), one "module<TAB>package<TAB>key" line per package of the shard, or
// "module<TAB>package<TAB>key<TAB>part<TAB>parts" for a part of a split package, from Plan with chain 1 and default weight 1.
// A plan that fails names its module; a shard that selects no package fails unless the selection filtered the lists.
// CHAOS-15209 S3c: with c.Walls it prints "leg<TAB>seconds" for every leg instead: the modelled walls of the modules'
// plans summed per leg (check_test_shard runs the modules one after another), rounded up.
func TestPlan(c TestPlanConfig, in string) Result {
	mods, err := testModules(in)
	if err != nil {
		return refusal(testPlanPrefix, err)
	}
	var out, errs strings.Builder
	selected := 0
	var walls []float64
	for _, m := range mods {
		pc := Config{
			Mod: m.modpath, Shard: c.Shard, Count: c.Count, Weights: c.Weights, Pin: c.Pin, Splits: c.Splits, Tests: c.Tests,
			Serial: strings.TrimPrefix(c.Serial, m.modpath+"/"), Chain: "1", Defw: "1", Walls: c.Walls, DecimalTests: c.DecimalTests,
		}
		if m.dir == "." {
			pc.Tapart = c.Tapart
			if c.Defw != "" {
				pc.Defw = c.Defw
			}
		}
		r := Plan(pc, m.pkgs.String())
		errs.WriteString(r.Stderr)
		if r.Code != 0 {
			errs.WriteString("ERROR: test shard " + c.Shard + "/" + c.Count + ": the package list or its split (shardplan plan) failed in " + m.dir + "\n")
			return Result{Stdout: out.String(), Stderr: errs.String(), Code: 2}
		}
		if c.Walls {
			for _, line := range shellLines(r.Stdout) {
				f := tabFields(line, 2)
				leg, secs := int(Num(f[0])), Num(f[1])
				for len(walls) < leg {
					walls = append(walls, 0)
				}
				if leg > 0 {
					walls[leg-1] += secs
				}
			}
			continue
		}
		for _, line := range shellLines(r.Stdout) {
			f := tabFields(line, 3)
			if f[0] == "" {
				continue
			}
			row := m.dir + "\t" + f[0] + "\t" + keyOf(m.modpath, f[0])
			if f[1] != "" {
				row += "\t" + f[1] + "\t" + f[2]
			}
			out.WriteString(row + "\n")
			selected++
		}
	}
	if c.Walls {
		for i, w := range walls {
			leg := i + 1
			out.WriteString(itoa(leg) + "\t" + NumString(math.Ceil(w)) + "\n")
		}
		return Result{Stdout: out.String(), Stderr: errs.String()}
	}
	if selected == 0 && !c.Filtered {
		errs.WriteString("ERROR: test shard " + c.Shard + "/" + c.Count + " selected zero packages -- the matrix is wider than the package list, so this leg would read green while running nothing\n")
		return Result{Stdout: out.String(), Stderr: errs.String(), Code: 2}
	}
	return Result{Stdout: out.String(), Stderr: errs.String()}
}

// TestSplitRows is the row selection of test_shard_split_names in ci/check_go.sh: one "package<TAB>key<TAB>part<TAB>parts" line
// per split-package part of module of plan (TestPlan's output). A package of fresh (the import paths of the security
// -count=1 list, named freshLabel) cannot be split: it fails there, after the rows before it.
func TestSplitRows(plan, module string, fresh []string, freshLabel string) Result {
	var rows []string
	for _, line := range lines(plan) {
		if line == "" {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) == 5 && f[0] == module {
			rows = append(rows, strings.Join(f[1:], "\t"))
		}
	}
	if len(rows) == 0 {
		return Result{}
	}
	isFresh := map[string]bool{}
	for _, p := range fresh {
		isFresh[p] = true
	}
	var out strings.Builder
	for _, row := range shellLines(strings.Join(rows, "\n")) {
		f := tabFields(row, 4)
		if f[0] == "" {
			continue
		}
		if isFresh[f[0]] {
			return Result{Stdout: out.String(), Stderr: "ERROR: split package " + f[1] + " is a fresh security package (" + freshLabel + "); it cannot be split\n", Code: 2}
		}
		out.WriteString(f[0] + "\t" + f[1] + "\t" + f[2] + "\t" + f[3] + "\n")
	}
	return Result{Stdout: out.String()}
}

// TestSlowConfig holds the settings of the unweighted guard of the test legs (the awk variables of the former
// ci/go_test_unweighted_slow.awk, which CHAOS-15234 PR2 deleted).
type TestSlowConfig struct {
	Weights    Table
	Thresh     string
	Failthresh string
	Label      string
	Partial    string
	Warnonly   string
}

const testSlowPrefix = "go_test_unweighted_slow: "

// summaryStatus reports whether field is a go test summary status of statuses ("ok", "FAIL", "?") with trailing blanks.
func summaryStatus(field string, statuses ...string) bool {
	s := strings.TrimRight(field, " ")
	for _, st := range statuses {
		if s == st {
			return true
		}
	}
	return false
}

// awkFields is the record split at every tab, as awk with FS = "\t" splits it: an empty record has no field.
func awkFields(line string) []string {
	if line == "" {
		return nil
	}
	return strings.Split(line, "\t")
}

// seconds is the number of a go test duration field ("12.34s"), or false when the field is not one.
func seconds(field string) (float64, bool) {
	num, ok := strings.CutSuffix(field, "s")
	if !ok {
		return 0, false
	}
	whole, frac, dot := strings.Cut(num, ".")
	if !allDigits(whole) || (dot && !allDigits(frac)) {
		return 0, false
	}
	return Num(num), true
}

// TestUnweightedSlow is the unweighted guard of the test legs (the port of the former ci/go_test_unweighted_slow.awk) over plan
// (TestPlan's output) and log (the test leg's plain go test output): a package of the plan that ran c.Failthresh seconds or
// more with no row in c.Weights fails (exit 1) and prints the row to add, one from c.Thresh up to there warns; a package of a
// nested module is named with no row. With c.Warnonly (CHAOS-15209: the shard-weights artifact was read) a root-module package
// at or above the fail threshold only warns ("unmeasured:", once per package, exit stays 0); a nested-module one still fails. A
// log that cannot prove coverage of the plan fails closed (exit 2) unless c.Partial. The packages a truncated log misses are
// listed sorted (the awk listed them in its for-in order).
func TestUnweightedSlow(c TestSlowConfig, plan, log string) Result {
	if c.Weights.Path == "" {
		return Result{Stderr: testSlowPrefix + "weights file not given\n", Code: 2}
	}
	thresh := c.Thresh
	if thresh == "" {
		thresh = "30"
	}
	fail := c.Failthresh
	if fail == "" {
		fail = "45"
	}
	if !allDigits(fail) || Num(fail) < Num(thresh) {
		return Result{Stderr: testSlowPrefix + "the fail threshold '" + fail + "' must be a whole number of seconds >= the warn threshold " + thresh + "\n", Code: 2}
	}
	label := c.Label
	if label == "" {
		label = c.Weights.Path
	}
	have := map[string]bool{}
	for _, f := range rows(c.Weights) {
		have[f[0]] = true
	}
	if len(have) == 0 {
		return Result{Stderr: testSlowPrefix + "weights file holds no row: " + c.Weights.Path + "\n", Code: 2}
	}
	key := map[string]string{}
	modof := map[string]string{}
	for _, line := range lines(plan) {
		if f := awkFields(line); len(f) >= 3 {
			key[f[1]] = f[2]
			modof[f[1]] = f[0]
		}
	}
	var errs strings.Builder
	code := 0
	summaries := 0
	seen := map[string]bool{}
	warned := map[string]bool{}
	named := map[string]bool{}
	for _, line := range lines(log) {
		f := awkFields(line)
		f1, f2, f3, f4 := field(f, 0), field(f, 1), field(f, 2), field(f, 3)
		if summaryStatus(f1, "ok", "FAIL", "?") && len(f) >= 3 {
			summaries++
			seen[f2] = true
		}
		if f1 == "" && f2 != "" && strings.HasPrefix(f4, "coverage:") {
			summaries++
			seen[f2] = true
		}
		k, planned := key[f2]
		if !summaryStatus(f1, "ok", "FAIL") || !planned {
			continue
		}
		sec, ok := seconds(f3)
		if !ok || sec < Num(thresh) || have[k] || named[f2] {
			continue
		}
		took := NumString(sec)
		row := strconv.FormatInt(int64(sec+0.5), 10)
		if sec < Num(fail) {
			if warned[f2] {
				continue
			}
			warned[f2] = true
			if modof[f2] != "." {
				errs.WriteString("nested-module-slow-warning: " + f2 + " took " + took + "s (>= " + thresh + " s, < " + fail + " s) in module " + modof[f2] + " and has no row in " + label + "; no row can be added: the weights are keyed by root-module package only\n")
			} else {
				errs.WriteString("unweighted-slow-warning: " + f2 + " took " + took + "s (>= " + thresh + " s, < " + fail + " s) in this test leg and has no row in " + label + "; suggested row (measured seconds): " + k + "\t" + row + "\n")
			}
			continue
		}
		if Num(c.Warnonly) != 0 && modof[f2] == "." {
			if warned[f2] {
				continue
			}
			warned[f2] = true
			errs.WriteString("unmeasured: " + f2 + " took " + took + "s (>= " + fail + " s) in this test leg and has no row in " + label + "; the next main push measures it\n")
			continue
		}
		named[f2] = true
		code = 1
		if modof[f2] != "." {
			errs.WriteString("nested-module-slow-package: " + f2 + " took " + took + "s (>= " + thresh + " s) in module " + modof[f2] + " and has no row in " + label + "; no row can be added: the weights are keyed by root-module package only; move the test to the root module or extend the weights table to nested modules\n")
			continue
		}
		errs.WriteString("unweighted-slow-package: " + f2 + " took " + took + "s (>= " + thresh + " s) in this test leg and has no row in " + label + "; add this row (measured seconds):\n" + k + "\t" + row + "\n")
	}
	if len(key) == 0 {
		errs.WriteString(testSlowPrefix + "the shard plan is empty: the guard read no package\n")
		return Result{Stderr: errs.String(), Code: 2}
	}
	if Num(c.Partial) != 0 {
		return Result{Stderr: errs.String(), Code: code}
	}
	if summaries == 0 {
		errs.WriteString(testSlowPrefix + "the go test log holds no package summary line: the guard saw nothing\n")
		return Result{Stderr: errs.String(), Code: 2}
	}
	var missing []string
	for p := range key {
		if !seen[p] {
			missing = append(missing, p)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		more := ""
		if len(missing) > 5 {
			more = ", ..."
		}
		errs.WriteString(testSlowPrefix + "the go test log has no summary line for " + itoa(len(missing)) + " of " + itoa(len(key)) + " package(s) of the plan (truncated log?): " + strings.Join(missing[:min(len(missing), 5)], ", ") + more + "\n")
		code = 2
	}
	return Result{Stderr: errs.String(), Code: code}
}
