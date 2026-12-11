package shardplan

// WeightsLeg is the go-test-timings artifact of one go-quality leg (CHAOS-15209): its name (test-K-of-N or race-K-of-N),
// the outcome of its leg step, and its rows package<TAB>test<TAB>action<TAB>elapsed seconds (test empty: the package's
// own event, whose elapsed is the wall of one go test of the package).
type WeightsLeg struct {
	Name    string
	Outcome string
	Rows    string
}

// WeightsConfig holds the inputs of one merge: the root module path, the split tables (only a test of a split package
// gets a test row), the previous artifact's tables by file name (a missing one is empty) and the legs of one run.
type WeightsConfig struct {
	Mod     string
	Splits  Table
	Rsplits Table
	Prev    map[string]string
	Legs    []WeightsLeg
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

// WeightsMerge is one write of the shard-weights artifact (not yet written).
func WeightsMerge(c WeightsConfig) (map[string]string, Result) {
	return nil, Result{Stderr: weightsPrefix + "not implemented\n", Code: 2}
}
