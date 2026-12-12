package shardplan

import (
	"math"
	"sort"
	"strconv"
	"strings"
)

// The files weights-effective writes: the three tables the planner reads (the shapes of the committed tables) and the
// artifact-origin test rows of the two split tables, which -lax-tests may drop when a listed test is gone.
const (
	EffectiveTestWeights       = "test-weights.tsv"
	EffectiveTestSplitWeights  = "test-split-weights.tsv"
	EffectiveRaceSplitWeights  = "race-split-weights.tsv"
	EffectiveTestArtifactTests = "test-artifact-tests.tsv"
	EffectiveRaceArtifactTests = "race-artifact-tests.tsv"
	// EffectiveSplitSource names, per test split package, where its split rows came from and why (CHAOS-15209 S3c).
	EffectiveSplitSource = "split-source.tsv"
)

// The checks a split package's v2 shares pass, beside its validation row, before they plan it (CHAOS-15209 S3c, -shares 1).
const (
	// SharesSumLow and SharesSumHigh bound the summed share weights of a package against its package weight: the medians
	// of the rows do not add up to the median of the package exactly, and 25 % still catches a unit or form fault.
	SharesSumLow  = 0.8
	SharesSumHigh = 1.25
	// SharesCoverSeconds is the committed split row a package's shares must also hold: the measured-row floor of the
	// committed cold rows (CHAOS-13800).
	SharesCoverSeconds = 10
)

// EffectiveTables is every file of WeightsEffective, in the order the verb writes them.
var EffectiveTables = []string{EffectiveTestWeights, EffectiveTestSplitWeights, EffectiveRaceSplitWeights, EffectiveTestArtifactTests, EffectiveRaceArtifactTests, EffectiveSplitSource}

// EffectiveConfig holds the inputs of WeightsEffective (CHAOS-15209): the shard-weights artifact's tables by file name
// (TestPackagesTable, TestTestsTable, RaceTestsTable), the three committed tables and the two split tables.
type EffectiveConfig struct {
	Artifact         map[string]string
	TestWeights      Table
	TestSplitWeights Table
	RaceSplitWeights Table
	Splits           Table
	Rsplits          Table
	// Shares reads the v2 shares (V2: TestSharesTable, TestValidationTable) for the test split rows (-shares 1).
	Shares bool
	V2     map[string]string
}

const effectivePrefix = "shardplan weights-effective: "

// WeightsEffective overlays the artifact on the committed tables: a key with an artifact row takes the artifact's weight,
// a key without one keeps its committed row. Test rows of a package that is not in the split table are dropped. The
// result has the 2 and 3 column shape the planner reads. The package table is required; the two test tables are optional
// (the hand-off of CHAOS-15209 S3b carries the package table only): one that is absent or empty reads no artifact test row,
// its effective split table is the committed table byte for byte and its artifact-origin table is empty. A table that is
// required and missing, or present with a row that does not parse, is an error (exit 2) and nothing is written: the caller
// falls back to the committed tables whole.
//
// CHAOS-15209 S3c: with c.Shares the test split rows come from the v2 shares (c.V2) instead, per test split package, and
// only for a package whose shares pass pickShares; the v1 test-tests table is not read, so the raw v1 form and the share
// form never mix. EffectiveSplitSource names the source of every test split package and why (without c.Shares: "off").
func WeightsEffective(c EffectiveConfig) (map[string]string, Result) {
	type src struct {
		name  string
		tests bool
		race  bool
	}
	parsed := map[string]map[string]weightsRow{}
	for _, s := range []src{{TestPackagesTable, false, false}, {TestTestsTable, true, false}, {RaceTestsTable, true, true}} {
		text := c.Artifact[s.name]
		if s.tests && c.Shares && s.name == TestTestsTable {
			continue
		}
		if text == "" && s.tests {
			continue
		}
		if text == "" {
			return nil, Result{Stderr: effectivePrefix + "the artifact table " + s.name + " is missing or empty\n", Code: 2}
		}
		keyFields := 1
		if s.tests {
			keyFields = 2
		}
		badWeight := 0
		for _, f := range rows(Table{Path: s.name, Text: text}) {
			if len(f) > keyFields && (!allDigits(f[keyFields]) || Num(f[keyFields]) < 1) {
				badWeight++
			}
		}
		if badWeight > 0 {
			return nil, Result{Stderr: effectivePrefix + itoa(badWeight) + " row(s) of " + s.name + " have no weight of at least 1\n", Code: 2}
		}
		parsedRows, bad := parseWeightsTable(text, s.tests)
		if bad > 0 {
			return nil, Result{Stderr: effectivePrefix + itoa(bad) + " row(s) of " + s.name + " do not parse\n", Code: 2}
		}
		for k := range parsedRows {
			if strings.Contains(k, "#") {
				return nil, Result{Stderr: effectivePrefix + "a key of " + s.name + " holds '#': " + k + "\n", Code: 2}
			}
		}
		parsed[s.name] = parsedRows
	}
	out := map[string]string{}
	out[EffectiveTestWeights] = overlay(c.TestWeights, 1, parsed[TestPackagesTable], wholeWeight(false), nil)
	var artTest, artRace strings.Builder
	sources := map[string]string{}
	for key := range splitKeys(c.Splits) {
		sources[key] = "committed\toff"
	}
	testRows, testSplit := parsed[TestTestsTable], splitKeys(c.Splits)
	if c.Shares {
		var r Result
		if testRows, testSplit, r = c.pickShares(parsed[TestPackagesTable], sources); r.Code != 0 {
			return nil, r
		}
	}
	out[EffectiveTestSplitWeights] = c.TestSplitWeights.Text
	overlayTests, testWeight := testRows != nil, wholeWeight(false)
	if c.Shares {
		overlayTests, testWeight = len(testSplit) > 0, shareWeight
	}
	if overlayTests {
		out[EffectiveTestSplitWeights] = overlay(c.TestSplitWeights, 2, testRows, testWeight, testSplit)
	}
	out[EffectiveRaceSplitWeights] = c.RaceSplitWeights.Text
	if _, ok := parsed[RaceTestsTable]; ok {
		out[EffectiveRaceSplitWeights] = overlay(c.RaceSplitWeights, 2, parsed[RaceTestsTable], wholeWeight(true), splitKeys(c.Rsplits))
	}
	artifactOnly(&artTest, testRows, testWeight, testSplit, committedKeys(c.TestSplitWeights, 2))
	artifactOnly(&artRace, parsed[RaceTestsTable], wholeWeight(true), splitKeys(c.Rsplits), committedKeys(c.RaceSplitWeights, 2))
	out[EffectiveTestArtifactTests] = artTest.String()
	out[EffectiveRaceArtifactTests] = artRace.String()
	out[EffectiveSplitSource] = writeSplitSource(sources)
	return out, Result{}
}

// pickShares reads the v2 shares and their validation rows and sets the source of each test split package in sources: the
// shares plan a package only when its validation row has a streak of ValidationMinStreak and an age of ValidationMaxAge
// at most, its unrounded share values (shareValue) sum to SharesSumLow .. SharesSumHigh of its package weight (the artifact
// row, else the committed row; both ends included, compared in hundredths as the sum is), and every committed split row of
// SharesCoverSeconds or more names a test that has a share. The first
// check that fails is the reason. Every v2 table that is present is read first: a row that does not read is an error
// (exit 2), also when the other table is missing; then a table that is missing or has no row (WeightsMerge always writes
// its header) makes every package no-v2. It returns the share rows and the packages they plan.
func (c EffectiveConfig) pickShares(pkgRows map[string]weightsRow, sources map[string]string) (map[string]weightsRow, map[string]bool, Result) {
	picked := map[string]bool{}
	sharesText, checksText := c.V2[TestSharesTable], c.V2[TestValidationTable]
	badWeight := 0
	for _, f := range rows(Table{Path: TestSharesTable, Text: sharesText}) {
		if len(f) > 2 && (!allDigits(f[2]) || Num(f[2]) < 1) {
			badWeight++
		}
	}
	shares, bad := parseWeightsTable(sharesText, true)
	if bad += badWeight; bad > 0 {
		return nil, nil, Result{Stderr: effectivePrefix + itoa(bad) + " row(s) of " + TestSharesTable + " do not parse\n", Code: 2}
	}
	for k := range shares {
		if strings.Contains(k, "#") {
			return nil, nil, Result{Stderr: effectivePrefix + "a key of " + TestSharesTable + " holds '#': " + k + "\n", Code: 2}
		}
	}
	checks, bad := parseValidationTable(checksText)
	if bad > 0 {
		return nil, nil, Result{Stderr: effectivePrefix + itoa(bad) + " row(s) of " + TestValidationTable + " do not parse\n", Code: 2}
	}
	if len(shares) == 0 || len(checks) == 0 {
		for key := range sources {
			sources[key] = "committed\tno-v2"
		}
		return nil, picked, Result{}
	}
	sum := map[string]float64{}
	keys := make([]string, 0, len(shares))
	for k := range shares {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		sum[strings.SplitN(k, "\t", 2)[0]] += shareValue(shares[k].values)
	}
	committedWeight := map[string]float64{}
	for _, f := range rows(c.TestWeights) {
		if len(f) >= 2 {
			committedWeight[f[0]] = Num(f[1])
		}
	}
	for key := range sources {
		v, ok := checks[key]
		if !ok {
			sources[key] = "committed\tno-check"
			continue
		}
		if v.streak < ValidationMinStreak || v.age > ValidationMaxAge {
			sources[key] = "committed\tnot-ok streak " + itoa(v.streak) + " age " + itoa(v.age)
			continue
		}
		pw := committedWeight[key]
		if r, ok := pkgRows[key]; ok {
			pw = float64(weightOf(r.values, false))
		}
		if s := round2(sum[key]); pw <= 0 || s < round2(SharesSumLow*pw) || s > round2(SharesSumHigh*pw) {
			sources[key] = "committed\tform shares " + strconv.FormatFloat(s, 'f', -1, 64) + " package " + NumString(pw)
			continue
		}
		if name, secs := uncoveredRow(c.TestSplitWeights, key, shares); name != "" {
			sources[key] = "committed\tcoverage " + name + " " + secs
			continue
		}
		sources[key] = "artifact\tstreak " + itoa(v.streak) + " age " + itoa(v.age)
		picked[key] = true
	}
	return shares, picked, Result{}
}

// uncoveredRow is the first committed split row of key, in table order, of SharesCoverSeconds or more whose test has no share.
func uncoveredRow(committed Table, key string, shares map[string]weightsRow) (string, string) {
	for _, f := range rows(committed) {
		if len(f) >= 3 && f[0] == key && Num(f[2]) >= SharesCoverSeconds {
			if _, ok := shares[key+"\t"+f[1]]; !ok {
				return f[1], f[2]
			}
		}
	}
	return "", ""
}

func writeSplitSource(sources map[string]string) string {
	var b strings.Builder
	b.WriteString("# split source of CHAOS-15209 S3c, written by shardplan weights-effective; columns: package<TAB>source<TAB>reason\n")
	keys := make([]string, 0, len(sources))
	for k := range sources {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString(k + "\t" + sources[k] + "\n")
	}
	return b.String()
}

// rowWeight writes the weight of an artifact row: a whole number (weightOf) for the v1 tables, the unrounded share for the
// v2 shares.
type rowWeight func(values []float64) string

func wholeWeight(race bool) rowWeight {
	return func(values []float64) string { return itoa(weightOf(values, race)) }
}

// shareValue is the median of a share row's values, unrounded: two decimals, at least 0.01 s (CHAOS-15209 S3c, pm ruling on
// the share weight floor: a floor of 1 s per row weighed a package of many sub-second tests far over its wall).
func shareValue(values []float64) float64 {
	s := append([]float64(nil), values...)
	sort.Float64s(s)
	n := len(s)
	m := s[n/2]
	if n%2 == 0 {
		m = (s[n/2-1] + s[n/2]) / 2
	}
	return math.Max(round2(m), 0.01)
}

func shareWeight(values []float64) string {
	return strconv.FormatFloat(shareValue(values), 'f', -1, 64)
}

func artifactRows(rows map[string]weightsRow, weight rowWeight, split map[string]bool) []string {
	var keys []string
	for k := range rows {
		if split != nil && !split[strings.SplitN(k, "\t", 2)[0]] {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"\t"+weight(rows[k].values))
	}
	return out
}

// committedKeys is the set of keys (the first keyFields columns) the committed table holds.
func committedKeys(t Table, keyFields int) map[string]bool {
	keys := map[string]bool{}
	for _, f := range rows(t) {
		if len(f) >= keyFields+1 {
			keys[strings.Join(f[:keyFields], "\t")] = true
		}
	}
	return keys
}

// artifactOnly writes the artifact rows whose key the committed table lacks: only those may be forgiven by -lax-tests.
func artifactOnly(b *strings.Builder, rows map[string]weightsRow, weight rowWeight, split map[string]bool, committed map[string]bool) {
	for _, line := range artifactRows(rows, weight, split) {
		if committed[line[:strings.LastIndex(line, "\t")]] {
			continue
		}
		b.WriteString(line + "\n")
	}
}

// overlay writes the committed rows (an overridden key takes the artifact weight) and then the artifact rows the
// committed table lacks, in sorted order. keyFields is 1 (package) or 2 (package, test).
func overlay(committed Table, keyFields int, art map[string]weightsRow, weight rowWeight, split map[string]bool) string {
	var b strings.Builder
	b.WriteString("# effective shard weights (CHAOS-15209, shardplan weights-effective): artifact rows over the committed table\n")
	seen := map[string]bool{}
	for _, f := range rows(committed) {
		if len(f) < keyFields+1 {
			b.WriteString(strings.Join(f, "\t") + "\n")
			continue
		}
		key := strings.Join(f[:keyFields], "\t")
		if r, ok := art[key]; ok && (split == nil || split[f[0]]) {
			seen[key] = true
			b.WriteString(key + "\t" + weight(r.values) + "\n")
			continue
		}
		b.WriteString(strings.Join(f, "\t") + "\n")
	}
	for _, line := range artifactRows(art, weight, split) {
		key := line[:strings.LastIndex(line, "\t")]
		if !seen[key] {
			b.WriteString(line + "\n")
		}
	}
	return b.String()
}
