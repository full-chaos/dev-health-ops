package shardplan

import (
	"errors"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// SplitTarget is one name-partitioned integration target of ci/check_go.sh: providersync (plan_providersync_test_shards) or a
// split target of SPLIT_TEST_TARGETS (plan_split_test_shards: daily, workerservice, queryapiserver, remaining). Prefix is the
// variable prefix of its rows (PROVIDER, DAILY, ...). Only providersync and daily read Weights (their measured per-test
// seconds) and Budget (DEV_HEALTH_GO_PROVIDER_SHARD_BUDGET or DEV_HEALTH_GO_DAILY_SHARD_BUDGET, 10 ms units). Unfiltered is
// the tag-only hook of the package
// (split_package_hook), empty when it has none. A Found flag is false when the file is not a regular file.
type SplitTarget struct {
	Target        string
	Prefix        string
	Manifest      Table
	ManifestFound bool
	Weights       Table
	WeightsFound  bool
	Budget        int64
	Unfiltered    string
}

// SplitManifestRows are the three rows of a target's test shard manifest.
type SplitManifestRows struct {
	Shards      int64
	Integration int64
	Ordinary    int64
}

// SplitAssignFrame starts the assignment SplitPlan returns: "#shards<TAB>N", then one "name<TAB>shard" line per planned test.
const SplitAssignFrame = "#shards\t"

const splitPlanPrefix = "shardplan split-plan: "

const providersyncTarget = "providersync"

const dailyTarget = "daily"

var splitSeconds = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,2})?$`)

func dieResult(stdout, msg string) Result {
	return Result{Stdout: stdout, Stderr: "ERROR: " + msg + "\n", Code: 2}
}

// Measured reports whether the target weighs its tests by its measured seconds (Weights, Budget).
func (t SplitTarget) Measured() bool {
	return t.Target == providersyncTarget || t.Target == dailyTarget
}

// manifestLabel is the name the manifest messages give the target: "provider" for providersync.
func (t SplitTarget) manifestLabel() string {
	if t.Target == providersyncTarget {
		return "provider"
	}
	return t.Target
}

// readLines are the lines bash's while read loop reads: a final line with no newline ends the loop unread.
func readLines(text string) []string {
	all := strings.Split(text, "\n")
	return all[:len(all)-1]
}

// ifsWhite is bash's IFS=$'\t ' read -r key value extra of line: tabs and spaces at either end are dropped, a run of them is
// one separator, and extra takes the rest.
func ifsWhite(line string) (key, value, extra string) {
	white := func(r rune) bool { return r == ' ' || r == '\t' }
	next := func(s string) (string, string) {
		s = strings.TrimLeftFunc(s, white)
		i := strings.IndexFunc(s, white)
		if i < 0 {
			return s, ""
		}
		return s[:i], s[i:]
	}
	key, rest := next(line)
	value, rest = next(rest)
	extra = strings.TrimFunc(rest, white)
	return key, value, extra
}

// manifestValue is a row value as the loader checks it. Known differences, failure only (pm ruling): bash reads a value with
// a leading zero ("08") as a number in its tests and breaks later in its arithmetic (octal), with no ERROR line, and a value
// past int64 fails its test without an ERROR line; this refuses both with the non-numeric text. A value of zeros only ("00")
// is the zero the bash refuses as not positive.
func manifestValue(value string) (int64, string) {
	if value == "" || !allDigits(value) {
		return 0, "non-numeric"
	}
	if strings.Trim(value, "0") == "" {
		return 0, "positive"
	}
	if value[0] == '0' {
		return 0, "non-numeric"
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, "non-numeric"
	}
	return n, ""
}

// SplitManifest reads a target's test shard manifest, as the bash loaders of ci/check_go.sh read it before CHAOS-15237: the
// shards, integration-test-weight and ordinary-test-weight rows, once each, positive, two shards or more.
func SplitManifest(t SplitTarget) (SplitManifestRows, Result) {
	label := t.manifestLabel()
	path := t.Manifest.Path
	var rows SplitManifestRows
	if !t.ManifestFound {
		return rows, dieResult("", label+" test shard manifest not found: "+path)
	}
	seen := map[string]bool{}
	for i, line := range readLines(t.Manifest.Text) {
		at := label + " test shard manifest " + path + ":" + strconv.Itoa(i+1)
		key, value, extra := ifsWhite(line)
		if key == "" || strings.HasPrefix(key, "#") {
			continue
		}
		if extra != "" {
			return rows, dieResult("", at+" must contain exactly two fields")
		}
		n, bad := manifestValue(value)
		switch bad {
		case "non-numeric":
			return rows, dieResult("", at+" has non-numeric value '"+value+"'")
		case "positive":
			return rows, dieResult("", at+" values must be positive")
		}
		var dst *int64
		switch key {
		case "shards":
			dst = &rows.Shards
		case "integration-test-weight":
			dst = &rows.Integration
		case "ordinary-test-weight":
			dst = &rows.Ordinary
		default:
			return rows, dieResult("", at+" has unknown key '"+key+"'")
		}
		if seen[key] {
			return rows, dieResult("", label+" test shard manifest declares '"+key+"' more than once")
		}
		seen[key] = true
		*dst = n
	}
	for _, key := range []string{"shards", "integration-test-weight", "ordinary-test-weight"} {
		if !seen[key] {
			return rows, dieResult("", label+" test shard manifest must declare one '"+key+"' row")
		}
	}
	if rows.Shards < 2 {
		return rows, dieResult("", label+" test shard manifest must declare at least two shards")
	}
	return rows, Result{}
}

// GoTestNameOK is go_test_name_ok of ci/check_go.sh: "Test" and then only ASCII letters, digits, '_' or bytes of a non-ASCII
// character, so the name is safe inside a -run alternation.
func GoTestNameOK(name string) bool {
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c < 0x80 && c != '_' && !('a' <= c && c <= 'z') && !('A' <= c && c <= 'Z') && !('0' <= c && c <= '9') {
			return false
		}
	}
	return true
}

type measuredRow struct {
	name   string
	centis int64
}

// measuredWeights reads the measured weights of providersync or daily: "TestName<TAB>seconds" rows (a final line with no
// newline is read too), each a top-level test name once with a positive number of at most two decimals, read in 10 ms units,
// none over the shard budget.
func (t SplitTarget) measuredWeights() ([]measuredRow, Result) {
	path := t.Weights.Path
	if !t.WeightsFound {
		return nil, dieResult("", t.manifestLabel()+" test weights file not found: "+path)
	}
	text := strings.Split(t.Weights.Text, "\n")
	if text[len(text)-1] == "" {
		text = text[:len(text)-1]
	}
	var rows []measuredRow
	seen := map[string]bool{}
	for i, line := range text {
		at := t.manifestLabel() + " test weights " + path + ":" + strconv.Itoa(i+1)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, secs, ok := strings.Cut(line, "\t")
		if !ok || strings.Contains(secs, "\t") {
			return nil, dieResult("", at+" must contain exactly two tab-separated fields")
		}
		if !strings.HasPrefix(name, "Test") {
			return nil, dieResult("", at+" name '"+name+"' is not a top-level Test function")
		}
		if !GoTestNameOK(name) {
			return nil, dieResult("", at+" has unsupported test name '"+name+"'")
		}
		if !splitSeconds.MatchString(secs) {
			return nil, dieResult("", at+" seconds '"+secs+"' must be a positive number with at most two decimals")
		}
		centis := awkCentis(secs)
		if centis <= 0 {
			return nil, dieResult("", at+" seconds must be positive")
		}
		if seen[name] {
			return nil, dieResult("", at+" lists '"+name+"' more than once")
		}
		seen[name] = true
		rows = append(rows, measuredRow{name, centis})
		if centis > t.Budget {
			budget := strconv.FormatInt(t.Budget/100, 10)
			return nil, dieResult("", t.Target+" test '"+name+"' measures "+secs+" s, over the shard budget of "+budget+
				" s (75% of the go test timeout); one test cannot be split, so speed it up")
		}
	}
	return rows, Result{}
}

// awkCentis is awk's printf "%d", s * 100 + 0.5: the seconds in 10 ms units, rounded half up. Past int64, GNU awk and mawk (as
// on CI) print a count bash's [ -gt 0 ] cannot read, so the loader refuses the row as not positive: 0 here.
func awkCentis(secs string) int64 {
	f, _ := strconv.ParseFloat(secs, 64)
	v := f*100 + 0.5
	if v >= 0x1p63 {
		return 0
	}
	return int64(v)
}

type splitTest struct {
	name        string
	integration bool
}

// splitRecords reads the discovered tests: one "name<TAB>class" line each, class integration or ordinary, sorted by name
// (C order) as discover_*_tests sorts them.
func splitRecords(in string) ([]splitTest, error) {
	var tests []splitTest
	seen := map[string]bool{}
	for _, line := range lines(in) {
		if line == "" {
			continue
		}
		name, cls, ok := strings.Cut(line, "\t")
		if !ok || name == "" || (cls != "integration" && cls != "ordinary") {
			return nil, errors.New("a record is not name<TAB>integration|ordinary: " + strconv.Quote(line))
		}
		if seen[name] {
			return nil, errors.New("test " + strconv.Quote(name) + " is listed twice")
		}
		seen[name] = true
		tests = append(tests, splitTest{name, cls == "integration"})
	}
	if len(tests) == 0 {
		return nil, errors.New("no test is listed")
	}
	sort.Slice(tests, func(i, j int) bool { return tests[i].name < tests[j].name })
	return tests, nil
}

func class(integration bool) string {
	if integration {
		return "integration"
	}
	return "ordinary"
}

// SplitPlan is plan_providersync_test_shards or plan_split_test_shards TARGET of ci/check_go.sh after discovery: records are
// the target's discovered tests (splitRecords). A test runs in a shard when it is integration-tagged or the package has a
// tag-only hook (Unfiltered); each such test weighs its class weight of the manifest (providersync and daily: its measured
// weight when it has one) and goes, heaviest first and by name on a tie, to the shard of least total weight (the lowest
// number on a tie). It returns what the bash prints and the assignment (SplitAssignFrame) the runners read. Known
// difference, failure only: the bash checks the measured rows in its hash order; this checks them in file order, so with two
// bad rows or more it can name another row first.
func SplitPlan(t SplitTarget, records string) (Result, string) {
	rows, r := SplitManifest(t)
	if r.Code != 0 {
		return r, ""
	}
	tests, err := splitRecords(records)
	if err != nil {
		return refusal(splitPlanPrefix, err), ""
	}
	provider := t.Target == providersyncTarget
	measured := t.Measured()
	byName := map[string]splitTest{}
	weight := map[string]int64{}
	tagged := 0
	for _, x := range tests {
		byName[x.name] = x
		weight[x.name] = rows.Ordinary
		if x.integration {
			weight[x.name] = rows.Integration
			tagged++
		}
	}
	runsHere := func(x splitTest) bool { return x.integration || t.Unfiltered != "" }
	if measured {
		measuredRows, r := t.measuredWeights()
		if r.Code != 0 {
			return r, ""
		}
		for _, m := range measuredRows {
			weight[m.name] = m.centis
		}
		for _, m := range measuredRows {
			x, ok := byName[m.name]
			if !ok {
				return dieResult("", t.Target+" test weights name '"+m.name+"', which is not a discovered top-level test: remove or rename the row in "+t.Weights.Path), ""
			}
			if !runsHere(x) {
				return dieResult("", t.Target+" test weights name '"+m.name+"', an untagged test: ordinary tests do not run in shards (the go-quality test and race legs run them), so remove the row in "+t.Weights.Path), ""
			}
		}
	}
	var order []splitTest
	for _, x := range tests {
		if runsHere(x) {
			order = append(order, x)
		}
	}
	sort.SliceStable(order, func(i, j int) bool {
		if weight[order[i].name] != weight[order[j].name] {
			return weight[order[i].name] > weight[order[j].name]
		}
		return order[i].name < order[j].name
	})
	count := int(rows.Shards)
	totals := make([]int64, count+1)
	counts := make([]int, count+1)
	ints := make([]int, count+1)
	shardOf := map[string]int{}
	for _, x := range order {
		best := 1
		for s := 2; s <= count; s++ {
			if totals[s] < totals[best] {
				best = s
			}
		}
		shardOf[x.name] = best
		totals[best] += weight[x.name]
		counts[best]++
		if x.integration {
			ints[best]++
		}
	}
	if measured {
		for s := 1; s <= count; s++ {
			if totals[s] > t.Budget {
				planned, budget := strconv.FormatInt(totals[s]/100, 10), strconv.FormatInt(t.Budget/100, 10)
				return dieResult("", t.Target+" test shard "+strconv.Itoa(s)+" plans "+planned+" s, over the shard budget of "+budget+
					" s (75% of the 22 min go test timeout): raise the shard count in "+t.Manifest.Path+" or refresh "+t.Weights.Path), ""
			}
		}
	}
	var out strings.Builder
	n := strconv.Itoa
	if t.Unfiltered != "" {
		out.WriteString(t.Target + " test plan: UNFILTERED " + t.Unfiltered + ": a tag-only hook changes the process of the untagged tests, so all " + n(len(tests)) + " test(s) run here\n")
	} else {
		out.WriteString(t.Target + " test plan: " + n(len(tests)-tagged) + " untagged test(s) run in the go-quality test and race legs, not here\n")
	}
	for s := 1; s <= count; s++ {
		if counts[s] == 0 {
			return dieResult(out.String(), t.Target+" test shard "+n(s)+" plans zero tests: the manifest declares more shards than there are "+t.Target+" tests that run in a shard"), ""
		}
	}
	out.WriteString(t.Target + " test plan: " + n(count) + " shard(s), " + n(len(tests)) + " top-level test(s), " + n(tagged) + " integration-tagged\n")
	var assign strings.Builder
	assign.WriteString(SplitAssignFrame + n(count) + "\n")
	for s := 1; s <= count; s++ {
		total := strconv.FormatInt(totals[s], 10)
		if provider {
			out.WriteString("providersync test shard " + n(s) + ": relative weight " + total + ", " + n(counts[s]) + " test(s), " + n(ints[s]) + " integration-tagged\n")
		} else {
			out.WriteString(t.Target + " test shard " + n(s) + ": relative weight " + total + ", " + n(counts[s]) + " test(s)\n")
		}
		for _, x := range tests {
			if shardOf[x.name] != s {
				continue
			}
			if provider {
				out.WriteString("  PROVIDER-SHARD " + n(s) + " " + x.name + " weight=" + strconv.FormatInt(weight[x.name], 10) + " class=" + class(x.integration) + "\n")
			} else {
				out.WriteString("  " + t.Prefix + "-SHARD " + n(s) + " " + x.name + " class=" + class(x.integration) + "\n")
			}
		}
	}
	for _, x := range tests {
		if s, ok := shardOf[x.name]; ok {
			assign.WriteString(x.name + "\t" + n(s) + "\n")
		}
	}
	return Result{Stdout: out.String()}, assign.String()
}
