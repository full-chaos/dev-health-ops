// Package cienv builds the environment of a test child process that runs a ci script: the test process environment
// without the variables a CI leg exports to every process of the leg (CHAOS-11753).
package cienv

import (
	"os"
	"strings"
)

// Names are the variables dropped by Scrubbed: the ones ci/*.sh read from the job environment and a leg sets.
var Names = []string{
	"GITHUB_ACTIONS", "CHECK_GO_JOB_CAP_MIN", "CHECK_GO_JOB_START", "CHECK_GO_NOW_EPOCH", "CHECK_GO_NOW_EPOCH_FILE",
	"GO_QUALITY_SELECTION_FILE", "GO_RACE_EXCLUDED_TESTS", "GOFLAGS", "LEG_TEST_GOFLAGS", "CHECK_GO_FRESH",
	"DEV_HEALTH_GO_FRESH_SECURITY", "MERGE_GROUP_FRESH", "INTEGRATION_AFFECTED_FILE",
	"GITHUB_EVENT_NAME", "GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_STEP_SUMMARY",
	"GO_TEST_JSON_DIR", "GO_TEST_LEG_JSON_DIR", "GO_INTEGRATION_LEG_JSON_DIR", "GO_TEST_COVER_DIR",
	"DEV_HEALTH_GO_RACE_TEST_TIMEOUT", "GO_RACE_SPLIT_WEIGHTS", "GO_RACE_UNWEIGHTED_SLOW_AWK",
	"DEV_HEALTH_GO_RACE_UNWEIGHTED_SLOW_SECONDS", "DEV_HEALTH_GO_RACE_UNWEIGHTED_FAIL_SECONDS",
	"GO_TEST_WEIGHTS", "GO_TEST_PINS", "GO_TEST_SPLITS", "GO_TEST_SPLIT_WEIGHTS", "GO_TEST_APART",
	"GO_TEST_UNWEIGHTED_SLOW_AWK", "DEV_HEALTH_GO_TEST_UNWEIGHTED_SLOW_SECONDS", "DEV_HEALTH_GO_TEST_UNWEIGHTED_FAIL_SECONDS",
	"GO_TEST_SHARD_WALL_WARN_SECONDS", "GO_TEST_SHARD_WALL_FAIL_SECONDS",
	"QUEUE_TESTED_RUN_ID_FILE",
}

// Scrubbed is os.Environ() without Names, followed by extra; a later entry wins in the child.
func Scrubbed(extra ...string) []string {
	skip := make(map[string]bool, len(Names))
	for _, name := range Names {
		skip[name] = true
	}
	var env []string
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !skip[name] {
			env = append(env, kv)
		}
	}
	return append(env, extra...)
}
