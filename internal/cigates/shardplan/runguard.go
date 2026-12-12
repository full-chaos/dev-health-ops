package shardplan

// The run guard G2 of the share hand-off (CHAOS-15209 S3c): the shares plan a run only when the modelled test legs stay
// clear of the leg wall cap and close to the plan of the committed split rows.
const (
	// RunGuardLegSeconds is the largest modelled leg the shares may plan: 0.8 x the 900 s fail line of a test leg
	// (GO_TEST_SHARD_WALL_FAIL_SECONDS), a margin for runner noise the model does not see.
	RunGuardLegSeconds = 720
	// RunGuardMargin is how far the largest modelled leg of the shares may exceed that of the committed plan: more is a
	// share table that packs worse than the rows it replaces.
	RunGuardMargin = 1.15
)

// RunGuard decides between the two test-plan -walls outputs (leg<TAB>seconds per leg).
func RunGuard(shares, committed string) Result {
	return Result{}
}
