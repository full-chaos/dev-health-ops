package shardplan

import (
	"sort"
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
var EffectiveTables = []string{EffectiveTestWeights, EffectiveTestSplitWeights, EffectiveRaceSplitWeights, EffectiveTestArtifactTests, EffectiveRaceArtifactTests}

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
func WeightsEffective(c EffectiveConfig) (map[string]string, Result) {
	type src struct {
		name  string
		tests bool
		race  bool
	}
	parsed := map[string]map[string]weightsRow{}
	for _, s := range []src{{TestPackagesTable, false, false}, {TestTestsTable, true, false}, {RaceTestsTable, true, true}} {
		text := c.Artifact[s.name]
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
	out[EffectiveTestWeights] = overlay(c.TestWeights, 1, parsed[TestPackagesTable], false, nil)
	var artTest, artRace strings.Builder
	out[EffectiveTestSplitWeights] = c.TestSplitWeights.Text
	if _, ok := parsed[TestTestsTable]; ok {
		out[EffectiveTestSplitWeights] = overlay(c.TestSplitWeights, 2, parsed[TestTestsTable], false, splitKeys(c.Splits))
	}
	out[EffectiveRaceSplitWeights] = c.RaceSplitWeights.Text
	if _, ok := parsed[RaceTestsTable]; ok {
		out[EffectiveRaceSplitWeights] = overlay(c.RaceSplitWeights, 2, parsed[RaceTestsTable], true, splitKeys(c.Rsplits))
	}
	artifactOnly(&artTest, parsed[TestTestsTable], false, splitKeys(c.Splits), committedKeys(c.TestSplitWeights, 2))
	artifactOnly(&artRace, parsed[RaceTestsTable], true, splitKeys(c.Rsplits), committedKeys(c.RaceSplitWeights, 2))
	out[EffectiveTestArtifactTests] = artTest.String()
	out[EffectiveRaceArtifactTests] = artRace.String()
	return out, Result{}
}

func artifactRows(rows map[string]weightsRow, race bool, split map[string]bool) []string {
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
		out = append(out, k+"\t"+itoa(weightOf(rows[k].values, race)))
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
func artifactOnly(b *strings.Builder, rows map[string]weightsRow, race bool, split map[string]bool, committed map[string]bool) {
	for _, line := range artifactRows(rows, race, split) {
		if committed[line[:strings.LastIndex(line, "\t")]] {
			continue
		}
		b.WriteString(line + "\n")
	}
}

// overlay writes the committed rows (an overridden key takes the artifact weight) and then the artifact rows the
// committed table lacks, in sorted order. keyFields is 1 (package) or 2 (package, test).
func overlay(committed Table, keyFields int, art map[string]weightsRow, race bool, split map[string]bool) string {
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
			b.WriteString(key + "\t" + itoa(weightOf(r.values, race)) + "\n")
			continue
		}
		b.WriteString(strings.Join(f, "\t") + "\n")
	}
	for _, line := range artifactRows(art, race, split) {
		key := line[:strings.LastIndex(line, "\t")]
		if !seen[key] {
			b.WriteString(line + "\n")
		}
	}
	return b.String()
}
