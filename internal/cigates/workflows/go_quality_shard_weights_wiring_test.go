package workflows_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-15209 S3b part B: the go-quality plan job fetches the shard-weights artifact once per run and hands it to the test
// and race legs through job outputs; each such leg verifies the digest (ci/check_go.sh shard_weights_init). A miss or an
// error never fails the plan job: the legs then plan from the committed tables.

const (
	shardWeightsLegCond = "(startsWith(matrix.name, 'test-') || startsWith(matrix.name, 'race-'))"
	shardWeightsPack    = `bash ci/shard_weights_handoff.sh pack "${mb}"`
	shardWeightsBase    = `mb="$(bash ci/pr_effective_base.sh)"`
)

var shardWeightsOutputs = map[string]string{
	"shard_weights":         "${{ steps.shard-weights.outputs.table }}",
	"shard_weights_sha256":  "${{ steps.shard-weights.outputs.sha256 }}",
	"shard_weights_receipt": "${{ steps.shard-weights.outputs.receipt }}",
}

// the leg env: variable -> job output of the plan job, each only for a test or race leg.
var shardWeightsLegEnv = map[string]string{
	"DEV_HEALTH_SHARD_WEIGHTS_B64":     "shard_weights",
	"DEV_HEALTH_SHARD_WEIGHTS_SHA256":  "shard_weights_sha256",
	"DEV_HEALTH_SHARD_WEIGHTS_RECEIPT": "shard_weights_receipt",
}

func shardWeightsPlanViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, "go-quality.yml:go-quality-plan: "+fmt.Sprintf(f, a...)) }
	jobs := jobsOf(loadWf(t, root, "go-quality.yml"))
	plan := asMap(jobs["go-quality-plan"])
	outputs := asMap(plan["outputs"])
	for name, want := range shardWeightsOutputs {
		if got := asString(outputs[name]); got != want {
			add("output %s is %q, want %q", name, got, want)
		}
	}
	if perms := asMap(plan["permissions"]); asString(perms["actions"]) != "read" || asString(perms["contents"]) != "read" {
		add("permissions %v: the fetch needs actions: read and contents: read", perms)
	}
	planAt, stepAt, saveAt := -1, -1, -1
	var step yamlMap
	for i, s := range stepsOf(plan) {
		switch {
		case asString(s["id"]) == "plan":
			planAt = i
		case asString(s["id"]) == "shard-weights":
			stepAt, step = i, s
		case strings.HasPrefix(asString(s["name"]), "Save the Go module and build caches"):
			saveAt = i
		}
	}
	if step == nil {
		return append(out, "go-quality.yml:go-quality-plan: no step id shard-weights fetches the shard weights")
	}
	if !(planAt >= 0 && planAt < stepAt && stepAt < saveAt) {
		add("the step order must be plan, shard-weights, cache save (got %d, %d, %d)", planAt, stepAt, saveAt)
	}
	if step["continue-on-error"] != true {
		add("the shard-weights step must be continue-on-error: a miss or an error never fails the plan job")
	}
	if step["if"] != nil {
		add("the shard-weights step has an if (%v): it runs on every event so every run plans from one table or none", step["if"])
	}
	env := asMap(step["env"])
	if asString(env["GH_TOKEN"]) != "${{ github.token }}" {
		add("GH_TOKEN is %q, want the job's default token ${{ github.token }}", asString(env["GH_TOKEN"]))
	}
	run := runLines(step)
	if strings.Contains(asString(step["run"]), "${{") {
		add("the run block holds a ${{ }} expression: pass values through env")
	}
	for _, need := range []string{shardWeightsBase, shardWeightsPack} {
		if !strings.Contains(run, need) {
			add("the run block lacks %q", need)
		}
	}
	for _, s := range stepsOf(asMap(jobs["go-quality-leg"])) {
		r := asString(s["run"])
		if strings.Contains(r, "shard_weights_fetch.sh") || strings.Contains(r, "shard_weights_handoff.sh pack") {
			add("go-quality-leg step %q fetches the artifact: a leg never fetches by itself", asString(s["name"]))
		}
	}
	return out
}

func TestThePlanJobPassesTheShardWeightsAndNeverFailsOnAMiss(t *testing.T) {
	expectNoViolations(t, shardWeightsPlanViolations(t, rootOf(t)))
}

func TestThePlanJobShardWeightsPlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	const stepHead = "        id: shard-weights\n        continue-on-error: true\n"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"a step that can fail the job", mutation{gq, stepHead, "        id: shard-weights\n"}, "must be continue-on-error"},
		{"a step that skips some events", mutation{gq, stepHead, stepHead + "        if: github.event_name == 'pull_request'\n"}, "runs on every event"},
		{"no token", mutation{gq, "        env:\n          BASE_SHA: ${{ github.event.pull_request.base.sha || github.event.merge_group.base_sha || github.event.before }}\n          PR_HEAD_SHA: ${{ github.event.pull_request.head.sha }}\n          EVENT_NAME: ${{ github.event_name }}\n          GH_TOKEN: ${{ github.token }}\n        run: |\n          set -uo pipefail\n          mb=", "        env:\n          BASE_SHA: ${{ github.event.pull_request.base.sha || github.event.merge_group.base_sha || github.event.before }}\n          PR_HEAD_SHA: ${{ github.event.pull_request.head.sha }}\n          EVENT_NAME: ${{ github.event_name }}\n        run: |\n          set -uo pipefail\n          mb="}, "GH_TOKEN is"},
		{"a table output not wired", mutation{gq, "      shard_weights: ${{ steps.shard-weights.outputs.table }}\n", "      shard_weights: ${{ steps.shard-weights.outputs.sha256 }}\n"}, "output shard_weights is"},
		{"the digest output not wired", mutation{gq, "      shard_weights_sha256: ${{ steps.shard-weights.outputs.sha256 }}\n", ""}, "output shard_weights_sha256 is"},
		{"another base than the planned one", mutation{gq, shardWeightsBase, `mb="${BASE_SHA}"`}, "lacks"},
		{"an inline expression in run", mutation{gq, shardWeightsPack, `bash ci/shard_weights_handoff.sh pack "${{ github.sha }}"`}, "holds a ${{ }} expression"},
		{"a leg that fetches by itself", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}", "        run: bash ci/shard_weights_fetch.sh \"${GITHUB_SHA}\" /tmp/x && bash ci/check_go.sh ci-leg ${{ matrix.args }}"}, "a leg never fetches by itself"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, shardWeightsPlanViolations(t, plantTree(t, root, []string{gq}, c.m)), c.want)
		})
	}
}

func shardWeightsLegViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, "go-quality.yml:go-quality-leg: "+fmt.Sprintf(f, a...)) }
	leg := asMap(jobsOf(loadWf(t, root, "go-quality.yml"))["go-quality-leg"])
	var step yamlMap
	for _, s := range stepsOf(leg) {
		if asString(s["id"]) == "leg" {
			step = s
		}
		if asString(s["id"]) != "leg" && asMap(s["env"]) != nil {
			for name := range shardWeightsLegEnv {
				if _, ok := asMap(s["env"])[name]; ok {
					add("step %q sets %s: only the Run Go quality leg step reads the shard weights", asString(s["name"]), name)
				}
			}
		}
	}
	if step == nil {
		return append(out, "go-quality.yml:go-quality-leg: no step id leg")
	}
	env := asMap(step["env"])
	for name, output := range shardWeightsLegEnv {
		want := "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs." + output + " || '' }}"
		if got := asString(env[name]); got != want {
			add("%s is %q, want %q (a test or race leg only, from the plan job output)", name, got, want)
		}
	}
	if run := asString(step["run"]); strings.TrimSpace(run) != "bash ci/check_go.sh ci-leg ${{ matrix.args }}" || strings.Contains(run, "SHARD_WEIGHTS") {
		add("the leg run is %q: the weights go through env, the run line stays the same", run)
	}
	return out
}

func TestEveryTestAndRaceLegReadsTheShardWeightsDigest(t *testing.T) {
	expectNoViolations(t, shardWeightsLegViolations(t, rootOf(t)))
}

func TestEveryTestAndRaceLegShardWeightsPlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	b64 := "          DEV_HEALTH_SHARD_WEIGHTS_B64: ${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights || '' }}\n"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"no table env on the leg", mutation{gq, b64, ""}, "DEV_HEALTH_SHARD_WEIGHTS_B64 is"},
		{"the digest env for every leg", mutation{gq, "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_sha256 || '' }}", "${{ needs.go-quality-plan.outputs.shard_weights_sha256 }}"}, "DEV_HEALTH_SHARD_WEIGHTS_SHA256 is"},
		{"no receipt env", mutation{gq, "          DEV_HEALTH_SHARD_WEIGHTS_RECEIPT: ${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_receipt || '' }}\n", ""}, "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT is"},
		{"the value inline in run", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}", "        run: DEV_HEALTH_SHARD_WEIGHTS_B64='${{ needs.go-quality-plan.outputs.shard_weights }}' bash ci/check_go.sh ci-leg ${{ matrix.args }}"}, "the weights go through env"},
		{"another step reads it", mutation{gq, "      - name: Reduce the leg's go test -json to per-test timings\n        if: always()", "      - name: Reduce the leg's go test -json to per-test timings\n        env:\n          DEV_HEALTH_SHARD_WEIGHTS_B64: x\n        if: always()"}, "only the Run Go quality leg step reads"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, shardWeightsLegViolations(t, plantTree(t, root, []string{gq}, c.m)), c.want)
		})
	}
}
