package workflows_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-15209 S3b part B: the go-quality plan job fetches the shard-weights artifact once per run, packs the package table the
// planners read into one bundle file and uploads it as the run artifact shard-weights-handoff (retention 7 days). Each test and race
// leg downloads it in one step, with continue-on-error, and passes its directory and the plan job's digest to the leg step by env;
// ci/check_go.sh shard_weights_init then checks the digest (a mismatch fails the leg) or, with no bundle, plans from the committed
// tables with a warning. A miss or an error never fails the plan job.

const (
	shardWeightsLegCond   = "(startsWith(matrix.name, 'test-') || startsWith(matrix.name, 'race-'))"
	shardWeightsBundleDir = "${RUNNER_TEMP}/shard-weights-handoff"
	shardWeightsPack      = `bash ci/shard_weights_handoff.sh pack "${mb}" "${RUNNER_TEMP}/shard-weights-handoff"`
	shardWeightsBase      = `mb="$(bash ci/pr_effective_base.sh)"`
	shardWeightsUploadIf  = "steps.shard-weights.outputs.sha256 != ''"
)

var shardWeightsOutputs = map[string]string{
	"shard_weights_sha256":  "${{ steps.shard-weights.outputs.sha256 }}",
	"shard_weights_receipt": "${{ steps.shard-weights.outputs.receipt }}",
}

// the leg env: variable -> job output of the plan job, each only for a test or race leg.
var shardWeightsLegEnv = map[string]string{
	"DEV_HEALTH_SHARD_WEIGHTS_SHA256":  "shard_weights_sha256",
	"DEV_HEALTH_SHARD_WEIGHTS_RECEIPT": "shard_weights_receipt",
}

const shardWeightsLegBundleEnv = "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_sha256 != '' && format('{0}/shard-weights-handoff', runner.temp) || '' }}"

// the run artifact name carries the digest of the plan job: a re-run of the plan job that finds other bytes uploads another name,
// and a leg downloads only the bundle of the digest it checks (r1 P1-1 of #7651).
const (
	shardWeightsUploadName   = "shard-weights-handoff-${{ steps.shard-weights.outputs.sha256 }}"
	shardWeightsDownloadName = "shard-weights-handoff-${{ needs.go-quality-plan.outputs.shard_weights_sha256 }}"
)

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
	if _, ok := outputs["shard_weights"]; ok {
		add("output shard_weights carries the tables as a job output: they travel as the bundle artifact")
	}
	if perms := asMap(plan["permissions"]); asString(perms["actions"]) != "read" || asString(perms["contents"]) != "read" {
		add("permissions %v: the fetch needs actions: read and contents: read", perms)
	}
	planAt, stepAt, uploadAt, saveAt := -1, -1, -1, -1
	var step, upload yamlMap
	for i, s := range stepsOf(plan) {
		switch {
		case asString(s["id"]) == "plan":
			planAt = i
		case asString(s["id"]) == "shard-weights":
			stepAt, step = i, s
		case asString(s["id"]) == "shard-weights-upload":
			uploadAt, upload = i, s
		case strings.HasPrefix(asString(s["name"]), "Save the Go module and build caches"):
			saveAt = i
		}
	}
	if step == nil {
		return append(out, "go-quality.yml:go-quality-plan: no step id shard-weights fetches the shard weights")
	}
	if upload == nil {
		return append(out, "go-quality.yml:go-quality-plan: no step id shard-weights-upload uploads the bundle")
	}
	if !(planAt >= 0 && planAt < stepAt && stepAt < uploadAt && uploadAt < saveAt) {
		add("the step order must be plan, shard-weights, shard-weights-upload, cache save (got %d, %d, %d, %d)", planAt, stepAt, uploadAt, saveAt)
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
	if strings.Contains(run, "table=") {
		add("the run block writes a table output: the tables travel as the bundle artifact")
	}
	with := asMap(upload["with"])
	if !pinnedUpload.MatchString(asString(upload["uses"])) {
		add("the upload step uses %q, want a pinned actions/upload-artifact", asString(upload["uses"]))
	}
	if asString(upload["if"]) != shardWeightsUploadIf {
		add("the upload step if is %q, want %q: nothing to upload on a miss", asString(upload["if"]), shardWeightsUploadIf)
	}
	if upload["continue-on-error"] != true {
		add("the upload step must be continue-on-error: a failed upload never fails the plan job")
	}
	if asString(with["name"]) != shardWeightsUploadName || asString(with["path"]) != "${{ runner.temp }}/shard-weights-handoff" {
		add("the upload name %q and path %q, want %q and ${{ runner.temp }}/shard-weights-handoff", asString(with["name"]), asString(with["path"]), shardWeightsUploadName)
	}
	if with["overwrite"] != true {
		add("the upload has no overwrite: true: a re-run of the plan job would be refused (CHAOS-14497) and the legs would read an older bundle")
	}
	if fmt.Sprint(with["retention-days"]) != "7" {
		add("the upload retention-days is %q, want 7: a re-run of failed jobs within a week must find the bundle of the plan digest", fmt.Sprint(with["retention-days"]))
	}
	if asString(with["if-no-files-found"]) != "ignore" {
		add("the upload if-no-files-found is %q, want ignore", asString(with["if-no-files-found"]))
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
	const uploadHead = "        id: shard-weights-upload\n        if: steps.shard-weights.outputs.sha256 != ''\n        continue-on-error: true\n"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"a step that can fail the job", mutation{gq, stepHead, "        id: shard-weights\n"}, "must be continue-on-error"},
		{"a step that skips some events", mutation{gq, stepHead, stepHead + "        if: github.event_name == 'pull_request'\n"}, "runs on every event"},
		{"no token", mutation{gq, "          GH_TOKEN: ${{ github.token }}\n        run: |\n          set -uo pipefail\n          if ! mb=", "        run: |\n          set -uo pipefail\n          if ! mb="}, "GH_TOKEN is"},
		{"the digest output not wired", mutation{gq, "      shard_weights_sha256: ${{ steps.shard-weights.outputs.sha256 }}\n", ""}, "output shard_weights_sha256 is"},
		{"the tables back as a job output", mutation{gq, "      shard_weights_sha256: ${{ steps.shard-weights.outputs.sha256 }}\n", "      shard_weights_sha256: ${{ steps.shard-weights.outputs.sha256 }}\n      shard_weights: ${{ steps.shard-weights.outputs.table }}\n"}, "output shard_weights carries the tables"},
		{"another base than the planned one", mutation{gq, "          if ! mb=\"$(bash ci/pr_effective_base.sh)\"; then\n            echo \"::warning title=NO SHARD", "          if ! mb=\"${BASE_SHA}\"; then\n            echo \"::warning title=NO SHARD"}, "lacks"},
		{"an inline expression in run", mutation{gq, shardWeightsPack, `bash ci/shard_weights_handoff.sh pack "${{ github.sha }}" "${RUNNER_TEMP}/shard-weights-handoff"`}, "holds a ${{ }} expression"},
		{"an upload that can fail the job", mutation{gq, uploadHead, "        id: shard-weights-upload\n        if: steps.shard-weights.outputs.sha256 != ''\n"}, "upload step must be continue-on-error"},
		{"an upload on a miss", mutation{gq, uploadHead, "        id: shard-weights-upload\n        continue-on-error: true\n"}, "nothing to upload on a miss"},
		{"a retention longer than a re-run window", mutation{gq, "          path: ${{ runner.temp }}/shard-weights-handoff\n          retention-days: 7\n", "          path: ${{ runner.temp }}/shard-weights-handoff\n          retention-days: 14\n"}, "retention-days is"},
		{"a retention of one day", mutation{gq, "          path: ${{ runner.temp }}/shard-weights-handoff\n          retention-days: 7\n", "          path: ${{ runner.temp }}/shard-weights-handoff\n          retention-days: 1\n"}, "retention-days is"},
		{"no retention", mutation{gq, "          path: ${{ runner.temp }}/shard-weights-handoff\n          retention-days: 7\n", "          path: ${{ runner.temp }}/shard-weights-handoff\n"}, "retention-days is"},
		{"an upload name without the digest", mutation{gq, "          name: " + shardWeightsUploadName + "\n", "          name: shard-weights-handoff\n"}, "the upload name"},
		{"an upload name with another digest", mutation{gq, "          name: " + shardWeightsUploadName + "\n", "          name: shard-weights-handoff-${{ steps.shard-weights.outputs.receipt }}\n"}, "the upload name"},
		{"an upload that a re-run refuses", mutation{gq, "          if-no-files-found: ignore\n          overwrite: true\n", "          if-no-files-found: ignore\n"}, "no overwrite: true"},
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
	var step, download yamlMap
	downloadAt, stepAt := -1, -1
	for i, s := range stepsOf(leg) {
		switch asString(s["id"]) {
		case "leg":
			step, stepAt = s, i
		case "shard-weights-download":
			download, downloadAt = s, i
		}
		if asString(s["id"]) != "leg" && asMap(s["env"]) != nil {
			for name := range shardWeightsLegEnv {
				if _, ok := asMap(s["env"])[name]; ok {
					add("step %q sets %s: only the Run Go quality leg step reads the shard weights", asString(s["name"]), name)
				}
			}
			for _, name := range []string{"DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR", "DEV_HEALTH_SHARD_WEIGHTS_B64"} {
				if _, ok := asMap(s["env"])[name]; ok && asString(s["id"]) != "leg" {
					add("step %q sets %s: only the Run Go quality leg step reads the shard weights", asString(s["name"]), name)
				}
			}
		}
	}
	if step == nil {
		return append(out, "go-quality.yml:go-quality-leg: no step id leg")
	}
	if download == nil {
		return append(out, "go-quality.yml:go-quality-leg: no step id shard-weights-download downloads the bundle")
	}
	if downloadAt != stepAt-1 {
		add("the download step is at %d and the leg step at %d: it must come right before the leg step", downloadAt, stepAt)
	}
	if !pinnedDownload.MatchString(asString(download["uses"])) {
		add("the download step uses %q, want a pinned actions/download-artifact", asString(download["uses"]))
	}
	if download["continue-on-error"] != true {
		add("the download step must be continue-on-error: a missing bundle plans from the committed tables")
	}
	cond := asString(download["if"])
	for _, need := range []string{"steps.relevance.outputs.relevant == 'true'", "needs.go-quality-plan.outputs.shard_weights_sha256 != ''", shardWeightsLegCond} {
		if !strings.Contains(cond, need) {
			add("the download step if %q lacks %q: static and plan-reads legs and a miss download nothing", cond, need)
		}
	}
	with := asMap(download["with"])
	if asString(with["name"]) != shardWeightsDownloadName || asString(with["path"]) != "${{ runner.temp }}/shard-weights-handoff" {
		add("the download name %q and path %q, want %q and ${{ runner.temp }}/shard-weights-handoff", asString(with["name"]), asString(with["path"]), shardWeightsDownloadName)
	}
	env := asMap(step["env"])
	for name, output := range shardWeightsLegEnv {
		want := "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs." + output + " || '' }}"
		if got := asString(env[name]); got != want {
			add("%s is %q, want %q (a test or race leg only, from the plan job output)", name, got, want)
		}
	}
	if got := asString(env["DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR"]); got != shardWeightsLegBundleEnv {
		add("DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR is %q, want %q (set for a test or race leg whenever the plan job has a digest, so a failed download warns in the leg)", got, shardWeightsLegBundleEnv)
	}
	if _, ok := env["DEV_HEALTH_SHARD_WEIGHTS_B64"]; ok {
		add("DEV_HEALTH_SHARD_WEIGHTS_B64 is still set: the tables no longer travel as an environment value")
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
	const dlUses = "        uses: actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333 # v8\n        with:\n          name: " + shardWeightsDownloadName + "\n"
	bundleEnv := "          DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR: " + shardWeightsLegBundleEnv + "\n"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"a download that can fail the leg", mutation{gq, "        continue-on-error: true\n" + dlUses, dlUses}, "download step must be continue-on-error"},
		{"a download in the static and plan-reads legs", mutation{gq, " && needs.go-quality-plan.outputs.shard_weights_sha256 != '' && " + shardWeightsLegCond, " && needs.go-quality-plan.outputs.shard_weights_sha256 != ''"}, "static and plan-reads legs"},
		{"a download on a miss", mutation{gq, " && needs.go-quality-plan.outputs.shard_weights_sha256 != '' && " + shardWeightsLegCond, " && " + shardWeightsLegCond}, "a miss download nothing"},
		{"no bundle directory env on the leg", mutation{gq, bundleEnv, ""}, "DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR is"},
		{"the bundle directory set only when the download succeeded", mutation{gq, "needs.go-quality-plan.outputs.shard_weights_sha256 != '' && format('{0}/shard-weights-handoff', runner.temp)", "steps.shard-weights-download.outcome == 'success' && format('{0}/shard-weights-handoff', runner.temp)"}, "DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR is"},
		{"the bundle directory set on every leg", mutation{gq, "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_sha256 != '' && format(", "${{ needs.go-quality-plan.outputs.shard_weights_sha256 != '' && format("}, "DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR is"},
		{"a download name without the digest", mutation{gq, "          name: " + shardWeightsDownloadName + "\n", "          name: shard-weights-handoff\n"}, "the download name"},
		{"a download name with another digest", mutation{gq, "          name: " + shardWeightsDownloadName + "\n", "          name: shard-weights-handoff-${{ needs.go-quality-plan.outputs.shard_weights_receipt }}\n"}, "the download name"},
		{"the digest env for every leg", mutation{gq, "${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_sha256 || '' }}", "${{ needs.go-quality-plan.outputs.shard_weights_sha256 }}"}, "DEV_HEALTH_SHARD_WEIGHTS_SHA256 is"},
		{"no digest env", mutation{gq, "          DEV_HEALTH_SHARD_WEIGHTS_SHA256: ${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_sha256 || '' }}\n", ""}, "DEV_HEALTH_SHARD_WEIGHTS_SHA256 is"},
		{"no receipt env", mutation{gq, "          DEV_HEALTH_SHARD_WEIGHTS_RECEIPT: ${{ " + shardWeightsLegCond + " && needs.go-quality-plan.outputs.shard_weights_receipt || '' }}\n", ""}, "DEV_HEALTH_SHARD_WEIGHTS_RECEIPT is"},
		{"the old table env left over", mutation{gq, bundleEnv, bundleEnv + "          DEV_HEALTH_SHARD_WEIGHTS_B64: ${{ needs.go-quality-plan.outputs.shard_weights_sha256 }}\n"}, "DEV_HEALTH_SHARD_WEIGHTS_B64 is still set"},
		{"the value inline in run", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}", "        run: DEV_HEALTH_SHARD_WEIGHTS_SHA256='${{ needs.go-quality-plan.outputs.shard_weights_sha256 }}' bash ci/check_go.sh ci-leg ${{ matrix.args }}"}, "the weights go through env"},
		{"another step reads it", mutation{gq, "          LEG_OUTCOME: ${{ steps.leg.outcome }}\n", "          LEG_OUTCOME: ${{ steps.leg.outcome }}\n          DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR: x\n"}, "only the Run Go quality leg step reads"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, shardWeightsLegViolations(t, plantTree(t, root, []string{gq}, c.m)), c.want)
		})
	}
}
