package shardplan

import (
	"math"
	"sort"
	"strconv"
	"strings"
)

// WeightsLeg is the go-test-timings artifact of one go-quality leg (CHAOS-15209): its name (test-K-of-N or race-K-of-N),
// the outcome of its leg step, and its rows package<TAB>test<TAB>action<TAB>elapsed seconds (test empty: the package's
// own event, whose elapsed is the wall of one go test of the package).
type WeightsLeg struct {
	Name    string
	Outcome string
	Rows    string
}

// WeightsConfig holds the inputs of one merge: the root module path, the split tables (only a test of a split package
// gets a test row), the root module's package list (go list ./... at the root: only its packages get rows, so a nested
// module below the root path and a gone package get none), the previous artifact's tables by file name (a missing one is
// empty) and the legs of one run.
type WeightsConfig struct {
	Mod      string
	Splits   Table
	Rsplits  Table
	Packages Table
	Prev     map[string]string
	Legs     []WeightsLeg
}

const (
	// WeightsWindow is how many measured values a row keeps, oldest first.
	WeightsWindow = 5
	// WeightsMaxAge is how many merges a row survives unmeasured: one more drops it (its package or test is gone).
	WeightsMaxAge = 10
)

// The tables of the shard-weights artifact, under its v1/ directory.
const (
	TestPackagesTable = "test-packages.tsv"
	TestTestsTable    = "test-tests.tsv"
	RacePackagesTable = "race-packages.tsv"
	RaceTestsTable    = "race-tests.tsv"
)

// WeightsTables is every table of the artifact, in the order WeightsMerge writes them.
var WeightsTables = []string{TestPackagesTable, TestTestsTable, RacePackagesTable, RaceTestsTable}

const weightsPrefix = "shardplan weights-merge: "

type weightsRow struct {
	values []float64
	age    int
}

type weightsKind struct {
	race    bool
	splits  map[string]bool
	pkg     map[string]float64
	test    map[string]float64
	spoiled map[string]bool
}

// WeightsMerge is one write of the shard-weights artifact: the timings of the legs that passed, merged into the previous
// tables. A key measured in this run appends its value to its window (the last WeightsWindow values); a key not measured
// keeps its window and ages by one, and is dropped past WeightsMaxAge. A test row's weight is the median of its window,
// rounded; a race row's is the largest value, rounded up; both at least 1. A leg whose outcome is not success (a red, a
// cancelled or a timed-out leg) adds nothing, and a package it ran is not measured in this run (the parts on the passed
// legs are not its wall time): it ages. A dropped leg's rows do not show every package it ran (the events of a red test
// leg's race-excluded split parts are lost, a race leg stops before its parts, a skipped leg has no rows), so a dropped leg
// of a kind also leaves every package of that kind's split table unmeasured in this run. Only the packages of the root module's list get rows. No package list, or no leg
// read, is an error (exit 2): the previous artifact stays the newest.
func WeightsMerge(c WeightsConfig) (map[string]string, Result) {
	if c.Mod == "" {
		return nil, Result{Stderr: weightsPrefix + "the module path is not given\n", Code: 2}
	}
	root := map[string]bool{}
	for _, f := range rows(c.Packages) {
		root[keyOf(c.Mod, f[0])] = true
	}
	if len(root) == 0 {
		return nil, Result{Stderr: weightsPrefix + "the root module's package list is empty or not given\n", Code: 2}
	}
	kinds := map[string]*weightsKind{
		"test": {splits: splitKeys(c.Splits), pkg: map[string]float64{}, test: map[string]float64{}, spoiled: map[string]bool{}},
		"race": {race: true, splits: splitKeys(c.Rsplits), pkg: map[string]float64{}, test: map[string]float64{}, spoiled: map[string]bool{}},
	}
	read, skipped := 0, 0
	var dropped []string
	for _, leg := range c.Legs {
		kind := kinds[strings.SplitN(leg.Name, "-", 2)[0]]
		if kind == nil {
			continue
		}
		if leg.Outcome != "success" {
			outcome := leg.Outcome
			if outcome == "" {
				outcome = "none"
			}
			dropped = append(dropped, leg.Name+" "+outcome)
			kind.spoil(c.Mod, root, leg.Rows)
			for key := range kind.splits {
				if root[key] {
					kind.spoiled[key] = true
				}
			}
			continue
		}
		read++
		skipped += kind.measure(c.Mod, root, leg.Rows)
	}
	if read == 0 {
		return nil, Result{Stderr: weightsPrefix + "no leg passed (" + strings.Join(dropped, ", ") + "): nothing measured, the previous artifact stays the newest\n", Code: 2}
	}
	unmeasured := 0
	for _, k := range kinds {
		for key := range k.spoiled {
			unmeasured++
			delete(k.pkg, key)
			for tk := range k.test {
				if strings.HasPrefix(tk, key+"\t") {
					delete(k.test, tk)
				}
			}
		}
	}
	out := map[string]string{}
	counts := make([]string, 0, len(WeightsTables))
	stale, gone := 0, 0
	for _, name := range WeightsTables {
		k := kinds[strings.SplitN(name, "-", 2)[0]]
		tests := strings.HasSuffix(name, "-tests.tsv")
		measured := k.pkg
		if tests {
			measured = k.test
		}
		prev, bad := parseWeightsTable(c.Prev[name], tests)
		stale += bad
		merged := map[string]weightsRow{}
		for key, r := range prev {
			if !root[strings.SplitN(key, "\t", 2)[0]] {
				gone++
				continue
			}
			if _, ok := measured[key]; ok {
				continue
			}
			if r.age+1 > WeightsMaxAge {
				continue
			}
			merged[key] = weightsRow{values: r.values, age: r.age + 1}
		}
		for key, v := range measured {
			values := append(append([]float64(nil), prev[key].values...), round2(v))
			if len(values) > WeightsWindow {
				values = values[len(values)-WeightsWindow:]
			}
			merged[key] = weightsRow{values: values}
		}
		out[name] = writeWeightsTable(name, merged, k.race, tests)
		counts = append(counts, name+" "+itoa(len(merged)))
	}
	msg := weightsPrefix + itoa(read) + " leg(s) read"
	if len(dropped) > 0 {
		msg += ", " + itoa(len(dropped)) + " dropped (" + strings.Join(dropped, ", ") + ")"
	}
	msg += "; " + itoa(unmeasured) + " package(s) not measured (a dropped leg ran them too); " + itoa(skipped) + " timing row(s) and " +
		itoa(stale) + " previous row(s) unreadable; " + itoa(gone) + " previous row(s) of packages not in the root list dropped; " +
		strings.Join(counts, ", ") + "\n"
	return out, Result{Stderr: msg}
}

func splitKeys(t Table) map[string]bool {
	keys := map[string]bool{}
	for _, f := range rows(t) {
		keys[f[0]] = true
	}
	return keys
}

// measure adds the rows of one passed leg: the package events summed per package (a split package's parts and a package
// run in chunks add up to the package), the top-level tests of a split package at their largest value. It returns how many
// rows it could not read.
func (k *weightsKind) measure(mod string, root map[string]bool, text string) int {
	bad := 0
	for _, line := range lines(text) {
		f := strings.Split(line, "\t")
		if len(f) != 4 {
			bad++
			continue
		}
		if f[2] != "pass" && f[2] != "fail" {
			continue
		}
		sec, err := strconv.ParseFloat(f[3], 64)
		if err != nil || sec < 0 || math.IsInf(sec, 0) || math.IsNaN(sec) {
			bad++
			continue
		}
		key := keyOf(mod, f[0])
		if !root[key] {
			continue
		}
		switch {
		case f[1] == "":
			k.pkg[key] += sec
		case k.splits[key] && !strings.Contains(f[1], "/"):
			tk := key + "\t" + f[1]
			if sec > k.test[tk] {
				k.test[tk] = sec
			} else if _, ok := k.test[tk]; !ok {
				k.test[tk] = sec
			}
		}
	}
	return bad
}

// spoil marks the root packages that a dropped leg ran: their parts or chunks on the passed legs are not their wall time.
func (k *weightsKind) spoil(mod string, root map[string]bool, text string) {
	for _, line := range lines(text) {
		f := strings.Split(line, "\t")
		if len(f) != 4 {
			continue
		}
		if key := keyOf(mod, f[0]); root[key] {
			k.spoiled[key] = true
		}
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

// parseWeightsTable reads a table WeightsMerge wrote; a row it cannot read is dropped and counted.
func parseWeightsTable(text string, tests bool) (map[string]weightsRow, int) {
	keyFields := 1
	if tests {
		keyFields = 2
	}
	out := map[string]weightsRow{}
	bad := 0
	for _, line := range lines(text) {
		if skipRow(line) {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != keyFields+3 || f[0] == "" || f[keyFields-1] == "" || !allDigits(f[keyFields+1]) {
			bad++
			continue
		}
		age, err := strconv.Atoi(f[keyFields+1])
		ok := err == nil
		var values []float64
		for _, s := range strings.Split(f[keyFields+2], ",") {
			v, verr := strconv.ParseFloat(s, 64)
			if verr != nil || v < 0 || math.IsInf(v, 0) || math.IsNaN(v) {
				ok = false
				break
			}
			values = append(values, v)
		}
		key := strings.Join(f[:keyFields], "\t")
		if _, dup := out[key]; !ok || dup || len(values) == 0 || len(values) > WeightsWindow {
			bad++
			continue
		}
		out[key] = weightsRow{values: values, age: age}
	}
	return out, bad
}

// weightOf is a row's weight: the median of its window rounded (test) or its largest value rounded up (race), at least 1.
func weightOf(values []float64, race bool) int {
	var w float64
	if race {
		for _, v := range values {
			w = math.Max(w, v)
		}
		w = math.Ceil(w)
	} else {
		s := append([]float64(nil), values...)
		sort.Float64s(s)
		n := len(s)
		w = s[n/2]
		if n%2 == 0 {
			w = (s[n/2-1] + s[n/2]) / 2
		}
		w = math.Floor(w + 0.5)
	}
	if w < 1 {
		return 1
	}
	return int(w)
}

func writeWeightsTable(name string, rows map[string]weightsRow, race, tests bool) string {
	var b strings.Builder
	key := "package"
	if tests {
		key = "package<TAB>test"
	}
	rule := "the median of the values, rounded"
	if race {
		rule = "the largest value, rounded up"
	}
	b.WriteString("# shard-weights v1 " + name + " (CHAOS-15209, shardplan weights-merge): " + key +
		"<TAB>weight<TAB>age<TAB>values; weight = " + rule + ", at least 1; age = merges since the last measurement; values = the last " +
		itoa(WeightsWindow) + " measured seconds, oldest first.\n")
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		r := rows[k]
		vals := make([]string, len(r.values))
		for i, v := range r.values {
			vals[i] = strconv.FormatFloat(v, 'f', 2, 64)
		}
		b.WriteString(k + "\t" + itoa(weightOf(r.values, race)) + "\t" + itoa(r.age) + "\t" + strings.Join(vals, ",") + "\n")
	}
	return b.String()
}
