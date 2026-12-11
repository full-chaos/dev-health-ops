package workflows_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// CHAOS-15209: go-quality-weights merges the timings of the passed legs of a push to main (or of the merge_group run that
// tested the same sha, when the queue rule skipped the legs) into the artifact shard-weights. It may read artifacts and
// nothing else, runs on a push to main of this repository only, and never decides a verdict.

var pinnedDownload = regexp.MustCompile(`^actions/download-artifact@[0-9a-f]{40}( |$)`)

const (
	weightsTimingsRun = "${{ needs.go-quality-plan.outputs.queue_run || github.run_id }}"
	weightsFetch      = `fetched="$(bash ci/shard_weights_fetch.sh "$(git rev-parse HEAD^)" "${RUNNER_TEMP}/prev-weights")" || fetch_rc=$?`
	weightsPrevArm    = `0) prev="${fetched}"; prev_args=(-prev "${RUNNER_TEMP}/prev-weights") ;;`
	weightsMissArm    = `3) echo "::notice title=NO EARLIER SHARD WEIGHTS::`
	weightsErrorArm   = `*) echo "::warning title=SHARD WEIGHTS FETCH FAILED::shard_weights_fetch.sh exited ${fetch_rc}; nothing is written, the previous shard weights stay the newest"; exit 0 ;;`
	weightsRootList   = `go list -mod=readonly -find -f '{{.ImportPath}}' ./... > "${RUNNER_TEMP}/root-packages.txt"`
)

func weightsJobViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) {
		out = append(out, "go-quality.yml:go-quality-weights: "+fmt.Sprintf(f, a...))
	}
	jobs := jobsOf(loadWf(t, root, "go-quality.yml"))
	job := asMap(jobs["go-quality-weights"])
	if job == nil {
		return append(out, "go-quality.yml: no job go-quality-weights writes the shard-weights artifact")
	}
	cond := asString(job["if"])
	for _, need := range []string{"!cancelled()", "needs.go-quality-plan.result == 'success'", "github.event_name == 'push'",
		"github.ref == 'refs/heads/main'", "github.repository == 'full-chaos/dev-health-ops'"} {
		if !strings.Contains(cond, need) {
			add("the job condition %q lacks %s", cond, need)
		}
	}
	if strings.Contains(cond, "always()") {
		add("the job condition %q must not run a cancelled run (always())", cond)
	}
	var needs []string
	for _, n := range asList(job["needs"]) {
		needs = append(needs, asString(n))
	}
	if strings.Join(needs, ",") != "go-quality-plan,go-quality-leg" {
		add("needs %v, want [go-quality-plan go-quality-leg]", needs)
	}
	perms := asMap(job["permissions"])
	if len(perms) != 2 || asString(perms["contents"]) != "read" || asString(perms["actions"]) != "read" {
		add("permissions %v, want exactly contents: read and actions: read", perms)
	}
	if job["continue-on-error"] != true {
		add("the job must be continue-on-error: it never decides a verdict")
	}
	for _, n := range asList(asMap(jobs["go-quality"])["needs"]) {
		if asString(n) == "go-quality-weights" {
			add("the go-quality aggregate must not need it")
		}
	}
	downloadAt, mergeAt, uploadAt := -1, -1, -1
	var download, merge, upload yamlMap
	for i, s := range stepsOf(job) {
		uses := asString(s["uses"])
		switch {
		case strings.HasPrefix(uses, "actions/download-artifact@"):
			downloadAt, download = i, s
		case strings.Contains(asString(s["run"]), "shardplan weights-merge"):
			mergeAt, merge = i, s
		case strings.HasPrefix(uses, "actions/upload-artifact@"):
			uploadAt, upload = i, s
		}
	}
	if download == nil || merge == nil || upload == nil {
		return append(out, "go-quality.yml:go-quality-weights: the download, merge and upload steps must all exist")
	}
	if !(downloadAt < mergeAt && mergeAt < uploadAt) {
		add("the order must be download, merge, upload (got %d, %d, %d)", downloadAt, mergeAt, uploadAt)
	}
	with := asMap(download["with"])
	if !pinnedDownload.MatchString(asString(download["uses"])) {
		add("the download is not pinned to a commit SHA: %q", asString(download["uses"]))
	}
	if asString(with["pattern"]) != "go-test-timings-*" || asString(with["run-id"]) != weightsTimingsRun || asString(with["github-token"]) != "${{ github.token }}" {
		add("the download must read go-test-timings-* of run %s with github-token: ${{ github.token }} (got %v)", weightsTimingsRun, with)
	}
	env := asMap(merge["env"])
	run := runLines(merge)
	if asString(env["TIMINGS_RUN"]) != weightsTimingsRun || asString(env["GH_TOKEN"]) != "${{ github.token }}" || asString(merge["id"]) != "merge" {
		add("the merge step must be id merge with TIMINGS_RUN: %s and GH_TOKEN: ${{ github.token }}", weightsTimingsRun)
	}
	if !strings.Contains(run, weightsFetch) {
		add("the merge step does not fetch the previous table of the nearest earlier main push (%s)", weightsFetch)
	}
	// CHAOS-15209 review r1: the previous table is read only when the fetch returned it (rc 0); a miss (rc 3) starts a
	// new table; any other rc is an error and writes nothing, so no upload restarts the history.
	for _, line := range []string{weightsPrevArm, weightsMissArm, weightsErrorArm} {
		if !strings.Contains(run, line) {
			add("the fetch status case must hold %q", line)
		}
	}
	if strings.Count(run, `-prev "${RUNNER_TEMP}/prev-weights"`) != 1 || !strings.Contains(run, `"${prev_args[@]}"`) || !strings.Contains(run, `-legs "${RUNNER_TEMP}/leg-timings"`) {
		add("the merge must read the previous table only through prev_args (rc 0) and the downloaded leg timings")
	}
	if !strings.Contains(run, weightsRootList) || !strings.Contains(run, `-packages "${RUNNER_TEMP}/root-packages.txt"`) {
		add("the merge must keep only the root module's packages (%s, -packages)", weightsRootList)
	}
	if !strings.Contains(run, `echo "written=true" >> "${GITHUB_OUTPUT}"`) || !strings.Contains(asString(upload["if"]), "steps.merge.outputs.written == 'true'") {
		add("the upload must run only after the merge wrote a table (steps.merge.outputs.written)")
	}
	uw := asMap(upload["with"])
	if !pinnedUpload.MatchString(asString(upload["uses"])) {
		add("the upload is not pinned to a commit SHA: %q", asString(upload["uses"]))
	}
	if asString(uw["name"]) != "shard-weights" || asString(uw["path"]) != "${{ runner.temp }}/shard-weights" {
		add("the upload must be the artifact shard-weights of ${{ runner.temp }}/shard-weights (got %v)", uw)
	}
	if r, ok := uw["retention-days"].(int); !ok || r != 30 {
		add("the shard-weights retention is %v, want 30 days", uw["retention-days"])
	}
	return out
}

func TestTheWeightsJobRunsOnMainPushesOnlyAndReadsTheQueueRun(t *testing.T) {
	expectNoViolations(t, weightsJobViolations(t, rootOf(t)))
}

func TestTheWeightsJobPlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"pull requests too", mutation{gq, "!cancelled() && needs.go-quality-plan.result == 'success' && github.event_name == 'push' && github.ref == 'refs/heads/main'", "!cancelled() && needs.go-quality-plan.result == 'success'"}, "lacks github.event_name == 'push'"},
		{"a cancelled run too", mutation{gq, "!cancelled() && needs.go-quality-plan.result == 'success' && github.event_name", "always() && needs.go-quality-plan.result == 'success' && github.event_name"}, "lacks !cancelled()"},
		{"a write token", mutation{gq, "    permissions:\n      contents: read\n      actions: read\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1\n        with:\n          # ci/shard_weights_fetch.sh", "    permissions:\n      contents: write\n      actions: read\n    steps:\n      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1\n        with:\n          # ci/shard_weights_fetch.sh"}, "want exactly contents: read and actions: read"},
		{"no needs on the legs", mutation{gq, "  go-quality-weights:\n    name: go-quality-weights\n    needs: [go-quality-plan, go-quality-leg]", "  go-quality-weights:\n    name: go-quality-weights\n    needs: [go-quality-plan]"}, "needs [go-quality-plan]"},
		{"a gate", mutation{gq, "    timeout-minutes: 15\n    continue-on-error: true\n    permissions:\n      contents: read\n      actions: read\n    steps:", "    timeout-minutes: 15\n    permissions:\n      contents: read\n      actions: read\n    steps:"}, "must be continue-on-error"},
		{"this run only, never the queue run", mutation{gq, "          merge-multiple: true\n          run-id: ${{ needs.go-quality-plan.outputs.queue_run || github.run_id }}", "          merge-multiple: true\n          run-id: ${{ github.run_id }}"}, "must read go-test-timings-*"},
		{"no previous table", mutation{gq, weightsFetch, `fetched="" || fetch_rc=$?`}, "does not fetch the previous table"},
		{"a fetch error goes on", mutation{gq, "the previous shard weights stay the newest\"; exit 0 ;;", "the previous shard weights stay the newest\" ;;"}, "the fetch status case must hold"},
		{"the previous table on every rc", mutation{gq, `"${prev_args[@]}"`, `-prev "${RUNNER_TEMP}/prev-weights"`}, "only through prev_args"},
		{"no root package list", mutation{gq, `-packages "${RUNNER_TEMP}/root-packages.txt" `, ""}, "keep only the root module's packages"},
		{"an upload after a failed merge", mutation{gq, "        if: steps.merge.outputs.written == 'true'\n", ""}, "only after the merge wrote a table"},
		{"another retention", mutation{gq, "          name: shard-weights\n          path: ${{ runner.temp }}/shard-weights\n          retention-days: 30", "          name: shard-weights\n          path: ${{ runner.temp }}/shard-weights\n          retention-days: 14"}, "want 30 days"},
		{"another artifact name", mutation{gq, "          name: shard-weights\n", "          name: shard-weights-v2\n"}, "must be the artifact shard-weights"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, weightsJobViolations(t, plantTree(t, root, []string{gq}, c.m)), c.want)
		})
	}
}
