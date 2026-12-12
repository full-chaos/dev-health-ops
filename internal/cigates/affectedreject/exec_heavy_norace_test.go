//go:build !race

package affectedreject_test

import (
	"testing"
)

// This test runs real ci scripts and child processes; -race adds nothing to it and it sinks the package under the race timeout. ci/race_excluded_tests.tsv runs it without -race.

func TestGoAffectedIntegrationPlannerRejectsMalformedSelections(t *testing.T) {
	t.Parallel()
	script := scriptPath(t, "ci/check_go.sh")
	scenarios := affectedPlannerRejectScenarios()
	// The four rejections (an unplanned package, a count mismatch, a duplicate key, an unknown first line) and their planted
	// defects are units of the planner: TestIntegrationMatrixRefusals (internal/cigates/shardplan). This cell keeps the real
	// scenarios through ci/check_go.sh.
	assertAllPass(t, script, scenarios)
}
