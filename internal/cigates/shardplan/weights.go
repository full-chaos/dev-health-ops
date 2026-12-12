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

// The v2 tables of the shard-weights artifact (CHAOS-15209 S3c), under its v2/ directory: each top-level test of a split
// package as its share of the wall of its go test, and the check of the previous shares against this run's walls. They
// have their own names and directory, so no reader mixes them with the raw v1 rows.
const (
	TestSharesTable     = "test-shares.tsv"
	TestValidationTable = "test-validation.tsv"
	RaceSharesTable     = "race-shares.tsv"
	RaceValidationTable = "race-validation.tsv"
)

// SharesTables is every v2 table, in the order WeightsMerge writes them.
var SharesTables = []string{TestSharesTable, TestValidationTable, RaceSharesTable, RaceValidationTable}

// The check of a split package's previous shares against one passed leg's part of it (CHAOS-15209 S3c, gate G1).
const (
	// ValidationLow and ValidationHigh bound the measured wall of a part against its predicted wall: with the share form,
	// most parts of run 48867620892 fell in 0.66..1.45 (the raw v1 rows: 0.01..89).
	ValidationLow  = 0.5
	ValidationHigh = 1.5
	// ValidationSlackSeconds widens the band on both sides, so a part of a few seconds does not flap.
	ValidationSlackSeconds = 60.0
	// ValidationMissSeconds and ValidationMissShare bound the wall of the tests with no previous share row: past both,
	// the previous table did not know the part.
	ValidationMissSeconds = 5.0
	ValidationMissShare   = 0.05
	// ValidationMinStreak is how many measured merges in a row must pass before the shares may plan: one clean run can be luck.
	ValidationMinStreak = 3
	// ValidationMaxAge is the oldest a passed check may be: one red main run keeps the shares, two put the plan back on the
	// committed rows.
	ValidationMaxAge = 1
	// ValidationRatioNone is the ratio written when the previous shares predicted nothing for a part that ran.
	ValidationRatioNone = 999.99
)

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
	share   map[string]float64
	parts   []map[string]*legPart
	spoiled map[string]bool
}

// legPart is what one passed leg measured of one split package: w, the summed package events (its go test calls on the
// leg), and e, per top-level test the largest elapsed of the test and its subtests.
type legPart struct {
	w float64
	e map[string]float64
}

// names is the part's top-level tests in name order: every float sum over them runs in this order, so one input rounds the
// same way on every merge.
func (lp *legPart) names() []string {
	names := make([]string, 0, len(lp.e))
	for name := range lp.e {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// shares is each test's share of w: w * e / E, E the summed e in name order. Tests that all read 0 s share w evenly.
func (lp *legPart) shares() map[string]float64 {
	sum := 0.0
	for _, name := range lp.names() {
		sum += lp.e[name]
	}
	out := make(map[string]float64, len(lp.e))
	for name, e := range lp.e {
		if sum > 0 {
			out[name] = lp.w * e / sum
		} else {
			out[name] = lp.w / float64(len(lp.e))
		}
	}
	return out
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
//
// CHAOS-15209 S3c: the v2 tables (SharesTables) beside them. A share row is a top-level test of a split package as its share
// of the wall of its go test on its leg, w * e / E: e is the largest elapsed of the test and its subtests (Go ends a
// parent's elapsed before its t.Parallel subtests run), E the summed e and w the package seconds of that leg; its window
// and weight follow the v1 test or race row. A validation row checks the previous shares against each passed leg's part of
// a measured split package (ValidationLow .. ValidationSlackSeconds) and counts the merges in a row that passed.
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
		"test": {splits: splitKeys(c.Splits), pkg: map[string]float64{}, test: map[string]float64{}, share: map[string]float64{}, spoiled: map[string]bool{}},
		"race": {race: true, splits: splitKeys(c.Rsplits), pkg: map[string]float64{}, test: map[string]float64{}, share: map[string]float64{}, spoiled: map[string]bool{}},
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
			for _, m := range []map[string]float64{k.test, k.share} {
				for tk := range m {
					if strings.HasPrefix(tk, key+"\t") {
						delete(m, tk)
					}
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
		merged, g, bad := mergeRows(c.Prev[name], tests, measured, root)
		stale += bad
		gone += g
		out[name] = writeWeightsTable(name, merged, k.race, tests)
		counts = append(counts, name+" "+itoa(len(merged)))
	}
	checked, passed := 0, 0
	for _, v := range []struct {
		kind          string
		shares, valid string
	}{{"test", TestSharesTable, TestValidationTable}, {"race", RaceSharesTable, RaceValidationTable}} {
		k := kinds[v.kind]
		prevShares, _ := parseWeightsTable(c.Prev[v.shares], true)
		vrows, nc, np, bad := k.validate(prevShares, c.Prev[v.valid], root)
		checked += nc
		passed += np
		stale += bad
		merged, g, bad := mergeRows(c.Prev[v.shares], true, k.share, root)
		stale += bad
		gone += g
		out[v.shares] = writeShareTable(v.shares, merged, k.race)
		out[v.valid] = writeValidationTable(v.valid, vrows)
		counts = append(counts, "v2/"+v.shares+" "+itoa(len(merged)), "v2/"+v.valid+" "+itoa(len(vrows)))
	}
	msg := weightsPrefix + itoa(read) + " leg(s) read"
	if len(dropped) > 0 {
		msg += ", " + itoa(len(dropped)) + " dropped (" + strings.Join(dropped, ", ") + ")"
	}
	msg += "; " + itoa(unmeasured) + " package(s) not measured (a dropped leg ran them too); " + itoa(skipped) + " timing row(s) and " +
		itoa(stale) + " previous row(s) unreadable; " + itoa(gone) + " previous row(s) of packages not in the root list dropped; " +
		strings.Join(counts, ", ") + "; " + itoa(passed) + " of " + itoa(checked) + " measured split package(s) in the share band\n"
	return out, Result{Stderr: msg}
}

// mergeRows merges one table: a measured key appends its value to its window, an unmeasured one ages by one and is dropped
// past WeightsMaxAge; a previous row of a package not in root is dropped and counted (gone), an unreadable one counted (bad).
func mergeRows(prevText string, tests bool, measured map[string]float64, root map[string]bool) (map[string]weightsRow, int, int) {
	prev, bad := parseWeightsTable(prevText, tests)
	gone := 0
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
	return merged, gone, bad
}

type validationRow struct {
	streak int
	age    int
	ratios []float64
}

// validate checks the previous shares of each measured split package against every passed leg's part of it: predicted =
// the summed previous share weights of the part's tests, missed = this run's shares of its tests with no previous row. A
// part passes when missed <= max(ValidationMissSeconds, ValidationMissShare * w) and w is within ValidationLow * predicted -
// ValidationSlackSeconds .. ValidationHigh * predicted + ValidationSlackSeconds. All parts pass: the streak grows by one;
// else it is 0. The worst ratio w / predicted joins the window. A split package this run did not measure keeps its row
// and ages by one. It returns the rows, how many packages it checked and passed, and how many previous rows it could not read.
func (k *weightsKind) validate(prevShares map[string]weightsRow, prevText string, root map[string]bool) (map[string]validationRow, int, int, int) {
	prev, bad := parseValidationTable(prevText)
	rows := map[string]validationRow{}
	for key, r := range prev {
		if root[key] && k.splits[key] && r.age+1 <= WeightsMaxAge {
			rows[key] = validationRow{streak: r.streak, age: r.age + 1, ratios: r.ratios}
		}
	}
	checked, passed := 0, 0
	for key := range k.splits {
		if !root[key] || k.spoiled[key] {
			continue
		}
		pass, measured, worst, dist := true, false, 0.0, -1.0
		for _, leg := range k.parts {
			lp, ok := leg[key]
			if !ok {
				continue
			}
			measured = true
			predicted, missed := 0.0, 0.0
			shares := lp.shares()
			for _, name := range lp.names() {
				if r, ok := prevShares[key+"\t"+name]; ok {
					predicted += float64(weightOf(r.values, k.race))
				} else {
					missed += shares[name]
				}
			}
			if missed > math.Max(ValidationMissSeconds, ValidationMissShare*lp.w) ||
				lp.w < ValidationLow*predicted-ValidationSlackSeconds || lp.w > ValidationHigh*predicted+ValidationSlackSeconds {
				pass = false
			}
			ratio := ValidationRatioNone
			if predicted > 0 {
				ratio = math.Min(lp.w/predicted, ValidationRatioNone)
			}
			if d := math.Abs(math.Log(math.Max(ratio, 0.01))); d > dist {
				worst, dist = ratio, d
			}
		}
		if !measured {
			continue
		}
		checked++
		r := validationRow{ratios: append(append([]float64(nil), prev[key].ratios...), round2(worst))}
		if len(r.ratios) > WeightsWindow {
			r.ratios = r.ratios[len(r.ratios)-WeightsWindow:]
		}
		if pass {
			passed++
			r.streak = prev[key].streak + 1
		}
		rows[key] = r
	}
	return rows, checked, passed, bad
}

func parseValidationTable(text string) (map[string]validationRow, int) {
	out := map[string]validationRow{}
	bad := 0
	for _, line := range lines(text) {
		if skipRow(line) {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 5 || f[0] == "" || (f[1] != "yes" && f[1] != "no") || !allDigits(f[2]) || !allDigits(f[3]) {
			bad++
			continue
		}
		streak, serr := strconv.Atoi(f[2])
		age, aerr := strconv.Atoi(f[3])
		ok := serr == nil && aerr == nil
		var ratios []float64
		for _, s := range strings.Split(f[4], ",") {
			v, err := strconv.ParseFloat(s, 64)
			if err != nil || v < 0 || math.IsInf(v, 0) || math.IsNaN(v) {
				ok = false
				break
			}
			ratios = append(ratios, v)
		}
		if _, dup := out[f[0]]; !ok || dup || len(ratios) == 0 || len(ratios) > WeightsWindow {
			bad++
			continue
		}
		out[f[0]] = validationRow{streak: streak, age: age, ratios: ratios}
	}
	return out, bad
}

func writeValidationTable(name string, rows map[string]validationRow) string {
	var b strings.Builder
	b.WriteString("# shard-weights v2 " + name + " of CHAOS-15209 S3c, written by shardplan weights-merge; columns: package<TAB>ok<TAB>streak<TAB>age<TAB>ratios; " +
		"streak = measured merges in a row whose every leg part fell in the share band; ok = yes when streak >= " + itoa(ValidationMinStreak) +
		" and age <= " + itoa(ValidationMaxAge) + "; age = merges since the last check; ratios = the worst measured/predicted wall of a part " +
		"in each of the last " + itoa(WeightsWindow) + " checks, oldest first (" + strconv.FormatFloat(ValidationRatioNone, 'f', 2, 64) + " = nothing predicted).\n")
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		r := rows[k]
		ok := "no"
		if r.streak >= ValidationMinStreak && r.age <= ValidationMaxAge {
			ok = "yes"
		}
		vals := make([]string, len(r.ratios))
		for i, v := range r.ratios {
			vals[i] = strconv.FormatFloat(v, 'f', 2, 64)
		}
		b.WriteString(k + "\t" + ok + "\t" + itoa(r.streak) + "\t" + itoa(r.age) + "\t" + strings.Join(vals, ",") + "\n")
	}
	return b.String()
}

func splitKeys(t Table) map[string]bool {
	keys := map[string]bool{}
	for _, f := range rows(t) {
		keys[f[0]] = true
	}
	return keys
}

// measure adds the rows of one passed leg: the package events summed per package (a split package's parts and a package
// run in chunks add up to the package), the top-level tests of a split package at their largest value, and the leg's part
// of each split package (its shares). It returns how many rows it could not read.
func (k *weightsKind) measure(mod string, root map[string]bool, text string) int {
	bad := 0
	parts := map[string]*legPart{}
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
		if k.splits[key] {
			lp := parts[key]
			if lp == nil {
				lp = &legPart{e: map[string]float64{}}
				parts[key] = lp
			}
			if f[1] == "" {
				lp.w += sec
			} else {
				top, _, _ := strings.Cut(f[1], "/")
				lp.e[top] = math.Max(lp.e[top], sec)
			}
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
	for key, lp := range parts {
		for name, s := range lp.shares() {
			tk := key + "\t" + name
			if v, ok := k.share[tk]; !ok || s > v {
				k.share[tk] = s
			}
		}
	}
	k.parts = append(k.parts, parts)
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

func weightRule(race bool) string {
	if race {
		return "the largest value, rounded up"
	}
	return "the median of the values, rounded"
}

func writeWeightsTable(name string, rows map[string]weightsRow, race, tests bool) string {
	key := "package"
	if tests {
		key = "package<TAB>test"
	}
	return writeRows("# shard-weights v1 "+name+" (CHAOS-15209, shardplan weights-merge): "+key+
		"<TAB>weight<TAB>age<TAB>values; weight = "+weightRule(race)+", at least 1; age = merges since the last measurement; values = the last "+
		itoa(WeightsWindow)+" measured seconds, oldest first.\n", rows, race)
}

func writeShareTable(name string, rows map[string]weightsRow, race bool) string {
	return writeRows("# shard-weights v2 "+name+" of CHAOS-15209 S3c, written by shardplan weights-merge; columns: package<TAB>test<TAB>weight<TAB>age<TAB>values; "+
		"value = the test's share of the wall of its go test on its leg, w * e / E (e = the largest elapsed of the test and its subtests, "+
		"E = the summed e of the leg's tests of the package, w = the package's seconds on the leg); weight = "+weightRule(race)+
		", at least 1; age = merges since the last measurement; values = the last "+itoa(WeightsWindow)+" values, oldest first.\n", rows, race)
}

func writeRows(header string, rows map[string]weightsRow, race bool) string {
	var b strings.Builder
	b.WriteString(header)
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
