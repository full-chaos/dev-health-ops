package shardplan

// The files weights-effective writes: the three tables the planner reads (the shapes of the committed tables) and the
// artifact-origin test rows of the two split tables, which -lax-tests may drop when a listed test is gone.
const (
	EffectiveTestWeights       = "test-weights.tsv"
	EffectiveTestSplitWeights  = "test-split-weights.tsv"
	EffectiveRaceSplitWeights  = "race-split-weights.tsv"
	EffectiveTestArtifactTests = "test-artifact-tests.tsv"
	EffectiveRaceArtifactTests = "race-artifact-tests.tsv"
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
}

// WeightsEffective is a stub (red commit): it returns the committed tables and reads no artifact.
func WeightsEffective(c EffectiveConfig) (map[string]string, Result) {
	return map[string]string{
		EffectiveTestWeights:       c.TestWeights.Text,
		EffectiveTestSplitWeights:  c.TestSplitWeights.Text,
		EffectiveRaceSplitWeights:  c.RaceSplitWeights.Text,
		EffectiveTestArtifactTests: "",
		EffectiveRaceArtifactTests: "",
	}, Result{}
}
