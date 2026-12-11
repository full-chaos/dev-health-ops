package shardplan

import (
	"math"
	"regexp"
	"sort"
	"strings"
)

// ProvidersyncConfig holds the settings of ci/go_providersync_race_shard.awk.
type ProvidersyncConfig struct {
	Shard   string
	Count   string
	Defw    string
	Weights Table
}

const providersyncPrefix = "go_providersync_race_shard: "

// ProvidersyncOwners is the shard (1-based) of each test name of input, by longest-processing-time over weights (a name
// with no row weighs defw): names sorted by (weight desc, name asc), each to the lightest shard (ties: the lowest index).
func ProvidersyncOwners(names []string, weights map[string]float64, defw float64, count int) []int {
	weight := make([]float64, len(names))
	order := make([]int, len(names))
	for i, name := range names {
		order[i] = i
		weight[i] = defw
		if v, ok := weights[name]; ok {
			weight[i] = v
		}
	}
	sort.SliceStable(order, func(a, b int) bool {
		x := order[a]
		y := order[b]
		if weight[x] != weight[y] {
			return weight[x] > weight[y]
		}
		return names[x] < names[y]
	})
	load := make([]float64, count+2)
	owner := make([]int, len(names))
	for _, k := range order {
		best := 1
		for s := 2; s <= count; s++ {
			if load[s] < load[best] {
				best = s
			}
		}
		load[best] += weight[k]
		owner[k] = best
	}
	return owner
}

// Providersync is one run of ci/go_providersync_race_shard.awk: the Test names of input (one per line) of shard c.Shard
// of c.Count, in input order.
func Providersync(c ProvidersyncConfig, input string) Result {
	if c.Weights.Path == "" {
		return Result{Stderr: providersyncPrefix + "weights file not given\n", Code: 2}
	}
	defw := 20.0
	if c.Defw != "" {
		defw = Num(c.Defw)
	}
	weights := map[string]float64{}
	n := 0
	for _, f := range rows(c.Weights) {
		weights[f[0]] = Num(field(f, 1))
		n++
	}
	if n == 0 {
		return Result{Stderr: providersyncPrefix + "weights file holds no row: " + c.Weights.Path + "\n", Code: 2}
	}
	var names []string
	for _, line := range lines(input) {
		if strings.HasPrefix(line, "Test") {
			names = append(names, line)
		}
	}
	count := int(Num(c.Count))
	if count < 0 {
		count = 0
	}
	shard := Num(c.Shard)
	var out strings.Builder
	for i, owner := range ProvidersyncOwners(names, weights, defw, count) {
		if float64(owner) == shard {
			out.WriteString(names[i] + "\n")
		}
	}
	return Result{Stdout: out.String()}
}

const missingPrefix = "go_race_missing_rows: "

// MissingRows is one run of ci/go_race_missing_rows.awk: the weights key of every package of input (import paths of
// module mod, one per line) that has no row in weights.
func MissingRows(mod string, weights Table, input string) Result {
	if weights.Path == "" {
		return Result{Stderr: missingPrefix + "weights file not given\n", Code: 2}
	}
	have := map[string]bool{}
	for _, f := range rows(weights) {
		have[f[0]] = true
	}
	if len(rows(weights)) == 0 {
		return Result{Stderr: missingPrefix + "weights file holds no row: " + weights.Path + "\n", Code: 2}
	}
	var out strings.Builder
	n := 0
	for _, line := range lines(input) {
		if line == "" {
			continue
		}
		n++
		if key := keyOf(mod, line); !have[key] {
			out.WriteString(key + "\n")
		}
	}
	if n == 0 {
		return Result{Stdout: out.String(), Stderr: missingPrefix + "the package list is empty\n", Code: 2}
	}
	return Result{Stdout: out.String()}
}

// SlowConfig holds the settings of ci/go_race_unweighted_slow.awk.
type SlowConfig struct {
	Weights    Table
	Thresh     string
	Failthresh string
	Label      string
	Rowprefix  string
	Rowunit    string
	WarnOnly   bool
}

const slowPrefix = "go_race_unweighted_slow: "

var (
	eventLine   = regexp.MustCompile(`^\{("Time":"[^"]*",)?"Action":"(run|pass|fail|skip)"`)
	elapsedText = regexp.MustCompile(`"Elapsed":[0-9.eE+-]+`)
	testField   = regexp.MustCompile(`"Test":"[^"]*"`)
	actionField = regexp.MustCompile(`"Action":"[^"]*"`)
)

// jsonField is the value of the first "key":"value" pair the pattern finds in line, as the script's field() reads it.
func jsonField(re *regexp.Regexp, key, line string) string {
	m := re.FindString(line)
	if m == "" {
		return ""
	}
	return m[len(key)+4 : len(m)-1]
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// UnweightedSlow is one run of ci/go_race_unweighted_slow.awk over a go test -json stream: a top-level test of
// c.Failthresh seconds or more with no row fails (exit 1), one from c.Thresh up to there warns, a test that began and
// never ended fails. It returns the text the script appends to its summary file too. Known difference: the script prints
// each group in awk's for-in order, which the awks do not fix; this prints each group sorted by test name.
func UnweightedSlow(c SlowConfig, stream string) (Result, string) {
	if c.Weights.Path == "" {
		return Result{Stderr: slowPrefix + "weights file not given\n", Code: 2}, ""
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
		return Result{Stderr: slowPrefix + "the fail threshold '" + fail + "' must be a whole number of seconds >= the warn threshold " + thresh + "\n", Code: 2}, ""
	}
	unit := c.Rowunit
	if unit == "" {
		unit = "ms"
	}
	label := c.Label
	if label == "" {
		label = c.Weights.Path
	}
	have := map[string]bool{}
	for _, f := range rows(c.Weights) {
		have[f[0]] = true
	}
	if len(rows(c.Weights)) == 0 {
		return Result{Stderr: slowPrefix + "weights file holds no row: " + c.Weights.Path + "\n", Code: 2}, ""
	}
	running := map[string]string{}
	slow := map[string]string{}
	warn := map[string]string{}
	results := 0
	for _, line := range lines(stream) {
		if !eventLine.MatchString(line) {
			continue
		}
		test := jsonField(testField, "Test", line)
		if test == "" || strings.Contains(test, "/") {
			continue
		}
		action := jsonField(actionField, "Action", line)
		if action == "run" {
			running[test] = ""
			continue
		}
		delete(running, test)
		results++
		if action == "skip" {
			continue
		}
		m := elapsedText.FindString(line)
		if m == "" {
			continue
		}
		sec := m[len(`"Elapsed":`):]
		switch {
		case Num(sec) >= Num(fail) && !have[test]:
			slow[test] = sec
		case Num(sec) >= Num(thresh) && !have[test]:
			warn[test] = sec
		}
	}
	if results == 0 && len(running) == 0 {
		return Result{Stderr: slowPrefix + "the go test -json stream holds no top-level test result: the guard saw nothing\n", Code: 2}, ""
	}
	var errs, summary strings.Builder
	code := 0
	how := "measured ms"
	if unit == "s" {
		how = "measured seconds, rounded up"
	}
	for _, t := range sortedKeys(warn) {
		sec := warn[t]
		v := math.Trunc(Num(sec)*1000 + 0.5)
		if unit == "s" {
			v = math.Trunc(Num(sec))
			if NumString(v) < sec {
				v++
			}
			if v < 1 {
				v = 1
			}
		}
		row := c.Rowprefix + t + "\t" + NumString(v)
		errs.WriteString("::warning::unweighted-slow-warning: " + t + " took " + sec + "s (>= " + thresh + " s, < " + fail + " s) and has no row in " + label + "; add this row (" + how + "):\n" + row + "\n")
		summary.WriteString("unweighted-slow warning (add the row in a pull request): " + t + " took " + sec + "s (>= " + thresh + " s, < " + fail + " s), no row in " + label + "; add this row:\n" + row + "\n")
	}
	if c.WarnOnly {
		for _, t := range sortedKeys(slow) {
			errs.WriteString("::warning::unmeasured: " + t + " took " + slow[t] + "s (>= " + fail + " s) and has no row in " + label + "; the next main push measures it\n")
			summary.WriteString("unmeasured: " + t + " took " + slow[t] + "s, no row in " + label + "; the next main push measures it\n")
		}
		slow = map[string]string{}
	}
	for _, t := range sortedKeys(slow) {
		errs.WriteString("unweighted-slow-test: " + t + " took " + slow[t] + "s (>= " + thresh + " s) and has no row in " + label + ": add a row to ci/go_providersync_race_weights.tsv (median ms of 3 race runs)\n")
		code = 1
	}
	for _, t := range sortedKeys(running) {
		note := ""
		if !have[t] {
			note = "; it has no row in " + label
		}
		errs.WriteString("unfinished-test: " + t + " began and never ended (timeout or hang)" + note + "\n")
		code = 1
	}
	return Result{Stderr: errs.String(), Code: code}, summary.String()
}
