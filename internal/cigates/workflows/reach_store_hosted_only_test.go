package workflows_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// CHAOS-15209: the reach store (the reach rows of the call graph and the site fingerprints of a main tree) is written by
// the GitHub-hosted plan-reads leg of a push to main (check_go.sh plan-reads --reach-store-out into PLAN_READS_STORE_OUT)
// and published as the artifact reach-store by the one upload step of go-quality-leg. A pull request reads it: both plan
// steps fetch it (ci/reach_store_fetch.sh) and pass it to plan-verdict, and the plan-reads leg fetches it and asserts the
// head against it (PLAN_READS_STORE*). It is never kept in actions/cache (CHAOS-11421's store is gone), and the store is
// never an authenticated source: the digest in its header catches accident, not a writer.

const reachStoreHostedIf = "steps.relevance.outputs.relevant == 'true' && runner.environment == 'github-hosted' && matrix.name == 'plan-reads'"

const uploadActionSHA = "cf430e030ddbb5b0abf93d22962f4752f3646cd9"

const reachStorePath = "${{ runner.temp }}/plan-reads-reach"

const reachStoreArtifact = "reach-store"

// The fetch step's own lines: the out directory on every event, the fetch and the store exports on a pull request only.
const (
	reachStoreOutLine   = `echo "PLAN_READS_STORE_OUT=${RUNNER_TEMP}/plan-reads-reach" >> "${GITHUB_ENV}"`
	reachStorePRGate    = "if [ \"${EVENT_NAME}\" != pull_request ]; then\nexit 0\nfi\n"
	reachStoreFetchLine = `fetched="$(bash ci/reach_store_fetch.sh "${mb}" "${RUNNER_TEMP}/reach-store")"`
)

// envExpr is an artifact name part that reads an env variable.
var envExpr = regexp.MustCompile(`\$\{\{\s*env\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}`)

// artifactName resolves each ${{ env.X }} of an upload's artifact name from the step, job and workflow env (in that
// order; a literal value only), and reports whether the name is reach-store or may be. A name with no expression left is
// compared exactly (reach-store-debug is another name). A name that still holds an expression may be reach-store unless
// its literal text before the first ${{ is not a prefix of reach-store, or its text after the last }} is not a suffix.
func artifactName(raw string, envs ...yamlMap) (string, bool) {
	name := envExpr.ReplaceAllStringFunc(raw, func(m string) string {
		key := envExpr.FindStringSubmatch(m)[1]
		for _, env := range envs {
			if v, ok := env[key]; ok {
				if s := asString(v); !strings.Contains(s, "${{") {
					return s
				}
				return m
			}
		}
		return m
	})
	first := strings.Index(name, "${{")
	if first < 0 {
		return name, name == reachStoreArtifact
	}
	before, after := name[:first], name[strings.LastIndex(name, "}}")+2:]
	return name, strings.HasPrefix(reachStoreArtifact, before) && strings.HasSuffix(reachStoreArtifact, after)
}

// The upload runs on one exact condition: a push to main that passed so far, on the GitHub-hosted plan-reads leg of
// this repository. A census of its parts would pass an added "|| always()" or "&& false".
const reachStorePushIf = "success() && " + reachStoreHostedIf + " && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'"

// runLines is a run block with each line trimmed of its indentation.
func runLines(s yamlMap) string {
	var out []string
	for _, l := range strings.Split(asString(s["run"]), "\n") {
		out = append(out, strings.TrimSpace(l))
	}
	return strings.Join(out, "\n")
}

func reachStoreViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, "go-quality.yml: "+fmt.Sprintf(f, a...)) }
	wf := loadWf(t, root, "go-quality.yml")
	leg := asMap(jobsOf(wf)["go-quality-leg"])
	var fetch yamlMap
	fetches, uploads := 0, 0
	for _, s := range stepsOf(leg) {
		w := asMap(s["with"])
		path := asString(w["path"])
		ifc := strings.Join(strings.Fields(asString(s["if"])), " ")
		if usesAction(s, "actions/upload-artifact") && (strings.Contains(path, "plan-reads-reach") || asString(w["name"]) == reachStoreArtifact) {
			uploads++
			if path != reachStorePath {
				add("the reach store upload path %q must be %s, the directory --reach-store-out writes (PLAN_READS_STORE_OUT)", path, reachStorePath)
			}
			if !ifSame(ifc, reachStorePushIf) {
				add("the reach store upload condition must be exactly %q, got %q", reachStorePushIf, ifc)
			}
			want := "actions/upload-artifact@" + uploadActionSHA
			if got := asString(s["uses"]); got != want {
				add("the reach store upload step must be pinned to %s (got %q)", want, got)
			}
			if got := asString(w["name"]); got != reachStoreArtifact {
				add("the reach store upload must name the artifact reach-store (got %q)", got)
			}
			if got := fmt.Sprint(w["retention-days"]); got != "30" {
				add("the reach store upload must keep the artifact 30 days (got %q)", got)
			}
			if got := asString(w["if-no-files-found"]); got != "error" {
				add("the reach store upload must fail on an empty store (if-no-files-found: error, got %q)", got)
			}
			for _, part := range []string{"success()", reachStoreHostedIf, "github.event_name == 'push'", "github.ref == 'refs/heads/main'", "github.repository == 'full-chaos/dev-health-ops'"} {
				if !ifHoldsGate(ifc, part) {
					add("the reach store upload condition %q does not hold %s", ifc, part)
				}
			}
			if strings.Contains(ifc, "pull_request") || strings.Contains(ifc, "merge_group") {
				add("the reach store upload condition %q lets a pull request or the merge queue write it", ifc)
			}
		}
		if strings.Contains(asString(s["run"]), "PLAN_READS_STORE_OUT=") {
			fetches++
			fetch = s
			if !ifSame(ifc, reachStoreHostedIf) {
				add("the step that exports PLAN_READS_STORE_OUT must run on GitHub-hosted plan-reads legs only (if: %q), got %q", reachStoreHostedIf, ifc)
			}
		}
		for _, v := range []string{"PLAN_READS_STORE_OUT", "PLAN_READS_STORE", "PLAN_READS_STORE_SHA", "PLAN_READS_MERGE_BASE"} {
			if _, ok := asMap(s["env"])[v]; ok {
				add("%s is set as a step env of %q: it may only be exported by the hosted-only fetch step", v, asString(s["name"]))
			}
		}
	}
	for _, v := range []string{"PLAN_READS_STORE_OUT", "PLAN_READS_STORE", "PLAN_READS_STORE_SHA", "PLAN_READS_MERGE_BASE"} {
		if _, ok := asMap(leg["env"])[v]; ok {
			add("%s is set at job level: every leg would write or assert a store", v)
		}
	}
	// A pull request's plan-reads leg reads the artifact of a main push: the leg's own permissions grant actions: read
	// (a job permissions block replaces the workflow's, so it repeats contents and packages).
	perms := asMap(leg["permissions"])
	for k, want := range map[string]string{"actions": "read", "contents": "read", "packages": "read"} {
		if got := asString(perms[k]); got != want {
			add("go-quality-leg permissions %s must be %s (got %q)", k, want, got)
		}
	}
	// No workflow keeps the store in actions/cache, and exactly one step of all workflows uploads an artifact named
	// reach-store: the go-quality-leg upload above. Names are read by artifactName: an expression that cannot be shown to
	// avoid reach-store needs a literal prefix or suffix.
	producers := 0
	for _, name := range workflowNames(t, root) {
		w := loadWf(t, root, name)
		for job, jv := range jobsOf(w) {
			for _, st := range stepsOf(jv) {
				if (usesAction(st, "actions/cache") || usesAction(st, "actions/cache/restore") || usesAction(st, "actions/cache/save")) &&
					strings.Contains(asString(asMap(st["with"])["path"]), "reach") {
					add("step %q of %s:%s keeps a reach store in actions/cache: the store is the reach-store artifact of a main push only", asString(st["name"]), name, job)
				}
				if !usesAction(st, "actions/upload-artifact") {
					continue
				}
				raw := asString(asMap(st["with"])["name"])
				resolved, reserved := artifactName(raw, asMap(st["env"]), asMap(asMap(jv)["env"]), asMap(w["env"]))
				switch {
				case !reserved:
				case strings.Contains(resolved, "${{"):
					add("step %q of %s:%s: its artifact name %q may be reach-store: give it a literal prefix or suffix that reach-store does not have", asString(st["name"]), name, job, raw)
				default:
					producers++
					if name != "go-quality.yml" || job != "go-quality-leg" {
						add("step %q of %s:%s uploads an artifact named reach-store: only the go-quality-leg upload may", asString(st["name"]), name, job)
					}
				}
			}
		}
	}
	if producers != 1 {
		add("want one step that uploads an artifact named reach-store in all workflows, got %d", producers)
	}
	if fetches != 1 || uploads != 1 {
		add("want one fetch step that exports PLAN_READS_STORE_OUT and one artifact upload of the reach store (got fetches=%d uploads=%d)", fetches, uploads)
		return out
	}
	run := runLines(fetch)
	env := asMap(fetch["env"])
	for k, want := range map[string]string{"EVENT_NAME": "${{ github.event_name }}", "BASE_SHA": "${{ github.event.pull_request.base.sha }}", "GH_TOKEN": "${{ github.token }}"} {
		if got := asString(env[k]); got != want {
			add("the fetch step must read %s from %s (got %q)", k, want, got)
		}
	}
	out1, gate, fetchAt := strings.Index(run, reachStoreOutLine), strings.Index(run, reachStorePRGate), strings.Index(run, reachStoreFetchLine)
	switch {
	case out1 < 0:
		add("the fetch step must export PLAN_READS_STORE_OUT=${RUNNER_TEMP}/plan-reads-reach, the directory the upload publishes (%s)", reachStoreOutLine)
	case gate < 0 || gate < out1:
		add("the fetch step must stop before the fetch on every event but pull_request, after it exports PLAN_READS_STORE_OUT:\n%s", reachStorePRGate)
	case fetchAt < 0 || fetchAt < gate:
		add("the fetch step must fetch the store of the merge base after the pull_request gate (%s)", reachStoreFetchLine)
	}
	for _, line := range []string{
		`echo "PLAN_READS_STORE=${RUNNER_TEMP}/reach-store"`,
		`echo "PLAN_READS_STORE_SHA=${sha}"`,
		`echo "PLAN_READS_MERGE_BASE=${mb}"`,
	} {
		if !strings.Contains(run, line) {
			add("the fetch step must export the fetched store for --reach-assert (%s)", line)
		}
	}
	// Only the fetch step and the upload may name the store directory or its variables: no other step of any workflow
	// writes there.
	for _, name := range workflowNames(t, root) {
		for job, jv := range jobsOf(loadWf(t, root, name)) {
			for _, st := range stepsOf(jv) {
				text := fmt.Sprint(st)
				if !strings.Contains(text, "plan-reads-reach") && !strings.Contains(text, "PLAN_READS_") {
					continue
				}
				if name == "go-quality.yml" && job == "go-quality-leg" && (strings.Contains(asString(st["run"]), "PLAN_READS_STORE_OUT=") || usesAction(st, "actions/upload-artifact")) {
					continue
				}
				add("step %q of %s:%s names the reach store directory or its variables: only the fetch step and the artifact upload may", asString(st["name"]), name, job)
			}
		}
	}
	return out
}

func TestReachStoreIsHostedOnly(t *testing.T) {
	expectNoViolations(t, reachStoreViolations(t, rootOf(t)))
}

// reachPlanStep names a plan step that runs plan-verdict, the text its plan-verdict call passes the store with, and the
// text its run guards the fetch with ("": the step itself runs on pull_request only).
type reachPlanStep struct{ file, job, pass, gate string }

var reachPlanSteps = []reachPlanStep{
	{"go-quality.yml", "go-quality-plan", `"${md[@]}" "${store[@]}"`, "if [ \"${EVENT_NAME}\" = pull_request ]; then\nsha=\"\""},
	{"go.yml", "go-storage-integration-plan", reachPlanFlags, ""},
}

const (
	reachPlanFlags = `--reach-store "${RUNNER_TEMP}/reach-store" --reach-store-sha "${sha}" --merge-base "${mb}"`
	reachPlanFetch = `fetched="$(bash ci/reach_store_fetch.sh "${mb}" "${RUNNER_TEMP}/reach-store")"`
)

// reachPlanViolations: both plan steps fetch the reach store of the merge base on a pull request and pass it to
// plan-verdict (a miss passes the same flags with an empty commit: the closure of every site, never FULL for the miss);
// the go-quality plan step, which runs on every event, does so on pull_request only; the job may read the artifact.
func reachPlanViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	for _, p := range reachPlanSteps {
		add := func(f string, a ...any) { out = append(out, p.file+":"+p.job+": "+fmt.Sprintf(f, a...)) }
		job := asMap(jobsOf(loadWf(t, root, p.file))[p.job])
		if got := asString(asMap(job["permissions"])["actions"]); got != "read" {
			add("the job must have actions: read to fetch the reach-store artifact (got %q)", got)
		}
		var step yamlMap
		for _, s := range stepsOf(job) {
			if strings.Contains(asString(s["run"]), "plan-verdict") {
				step = s
			}
		}
		if step == nil {
			add("no step runs plan-verdict")
			continue
		}
		run := runLines(step)
		if got := asString(asMap(step["env"])["GH_TOKEN"]); got != "${{ github.token }}" {
			add("the plan step must give ci/reach_store_fetch.sh GH_TOKEN: ${{ github.token }} (got %q)", got)
		}
		fetchAt := strings.Index(run, reachPlanFetch)
		if fetchAt < 0 {
			add("the plan step does not fetch the reach store of the merge base (%s)", reachPlanFetch)
		}
		verdictAt := strings.Index(run, "plan-verdict")
		call, _, _ := strings.Cut(run[max(verdictAt, 0):], `> "${out}"`)
		if strings.Count(run, "plan-verdict") != 1 || !strings.Contains(run, reachPlanFlags) || !strings.Contains(call, p.pass) {
			add("the plan step must pass the store to its one plan-verdict run (%s, in the call: %s)", reachPlanFlags, p.pass)
		}
		if fetchAt > verdictAt {
			add("the plan step fetches the store after plan-verdict")
		}
		if p.gate != "" {
			gate := strings.Index(run, p.gate)
			flags := strings.Index(run, "store=("+reachPlanFlags+")")
			if gate < 0 || fetchAt < gate || flags < gate {
				add("the plan step must fetch and pass the store on pull_request only (%s)", p.gate)
			}
		} else if ifc := asString(step["if"]); !strings.Contains(ifc, "github.event_name == 'pull_request'") {
			add("the plan step must run on pull_request only (if: %q)", ifc)
		}
	}
	return out
}

func TestReachStorePlanStepsPassTheStore(t *testing.T) {
	expectNoViolations(t, reachPlanViolations(t, rootOf(t)))
	root := rootOf(t)
	const gq, gy = ".github/workflows/go-quality.yml", ".github/workflows/go.yml"
	cases := []struct {
		name string
		m    mutation
		want string
	}{
		{"the go-quality plan step without the store", mutation{gq, ` "${md[@]}" "${store[@]}" \`, ` "${md[@]}" \`}, "must pass the store"},
		{"the integration plan step without the store", mutation{gy, "              --reach-store \"${RUNNER_TEMP}/reach-store\" --reach-store-sha \"${sha}\" --merge-base \"${mb}\" \\\n", ""}, "must pass the store"},
		{"the integration plan step without the fetch", mutation{gy, "            fetched=\"$(bash ci/reach_store_fetch.sh \"${mb}\" \"${RUNNER_TEMP}/reach-store\")\" || fetch_rc=$?\n", "            fetched=\"\" || fetch_rc=$?\n"}, "does not fetch"},
		{"the store flags outside pull_request", mutation{gq, "              if [ \"${EVENT_NAME}\" = pull_request ]; then\n                sha=\"\"", "              if true; then\n                sha=\"\""}, "on pull_request only"},
		{"the plan step without a token", mutation{gq, "          # CHAOS-15209: ci/reach_store_fetch.sh reads the reach-store artifact of a main push (the job has actions: read).\n          GH_TOKEN: ${{ github.token }}\n", ""}, "GH_TOKEN"},
		{"the integration plan job without actions: read", mutation{gy, "    permissions:\n      contents: read\n      actions: read\n    outputs:\n      matrix: ${{ steps.plan.outputs.matrix }}", "    permissions:\n      contents: read\n    outputs:\n      matrix: ${{ steps.plan.outputs.matrix }}"}, "actions: read"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, []string{gq, gy}, c.m)
			expectViolation(t, reachPlanViolations(t, planted), c.want)
		})
	}
}

func TestReachStorePlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	files := []string{gq}
	const looseHosted = "steps.relevance.outputs.relevant == 'true' && matrix.name == 'plan-reads'"
	const uploadIf = "          success() && steps.relevance.outputs.relevant == 'true' && runner.environment == 'github-hosted' && matrix.name == 'plan-reads'\n          && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'\n        continue-on-error: true\n        uses: actions/upload-artifact"
	// extraUpload is a pinned upload step of go.mod with the artifact name and an optional step env line.
	extraUpload := func(name, env string) string {
		s := "      - name: extra\n"
		if env != "" {
			s += "        env:\n          " + env + "\n"
		}
		return s + "        uses: actions/upload-artifact@" + uploadActionSHA + "\n        with:\n          name: " + name + "\n          path: go.mod\n\n"
	}
	const planStep = "      - name: Save the Go module and build caches (main pushes and the merge queue only)\n"
	const helm = "      - name: Set up Helm\n"
	cases := []struct {
		name string
		m    mutation
		want string
	}{
		{"the fetch also on the pool", mutation{gq, "        id: reach-store\n        if: " + reachStoreHostedIf, "        id: reach-store\n        if: " + looseHosted}, "must run on GitHub-hosted plan-reads legs only"},
		{"the fetch on every event", mutation{gq, "          if [ \"${EVENT_NAME}\" != pull_request ]; then\n            exit 0\n          fi\n", ""}, "stop before the fetch"},
		{"no out directory for the main push", mutation{gq, "          " + reachStoreOutLine + "\n", ""}, "PLAN_READS_STORE_OUT"},
		{"the plan-reads leg without --reach-assert", mutation{gq, "            echo \"PLAN_READS_STORE=${RUNNER_TEMP}/reach-store\"\n", ""}, "for --reach-assert"},
		{"the fetch without a token", mutation{gq, "          BASE_SHA: ${{ github.event.pull_request.base.sha }}\n          GH_TOKEN: ${{ github.token }}\n", "          BASE_SHA: ${{ github.event.pull_request.base.sha }}\n"}, "GH_TOKEN"},
		{"the leg without actions: read", mutation{gq, "    permissions:\n      contents: read\n      packages: read\n      actions: read\n    env:\n      CHECK_GO_JOB_CAP_MIN: 45", "    permissions:\n      contents: read\n      packages: read\n    env:\n      CHECK_GO_JOB_CAP_MIN: 45"}, "permissions actions must be read"},
		{"a cache restore of the store back in the leg", mutation{gq, helm, "      - name: Restore the reach store\n        if: " + reachStoreHostedIf + "\n        uses: actions/cache/restore@" + cacheActionSHA + "\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach\n          key: plan-reads-reach-v3-x\n\n" + helm}, "keeps a reach store in actions/cache"},
		{"a cache save of the store back in the leg", mutation{gq, helm, "      - name: Save the reach store\n        if: " + reachStorePushIf + "\n        uses: actions/cache/save@" + cacheActionSHA + "\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach\n          key: plan-reads-reach-v3-x\n\n" + helm}, "keeps a reach store in actions/cache"},
		{"another step writes the store", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n", "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n\n      - name: poison\n        run: echo x > \"${RUNNER_TEMP}/plan-reads-reach/reach-store.tsv\"\n"}, "names the reach store directory"},
		{"the upload also on pull requests", mutation{gq, uploadIf, strings.Replace(uploadIf, "          && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository", "          && github.repository", 1)}, "github.event_name == 'push'"},
		{"the upload not on main", mutation{gq, uploadIf, strings.Replace(uploadIf, " && github.ref == 'refs/heads/main'", "", 1)}, "github.ref == 'refs/heads/main'"},
		{"the upload also on the pool", mutation{gq, uploadIf, strings.Replace(uploadIf, " && matrix.name == 'plan-reads'", "", 1)}, "does not hold"},
		{"the upload without the repository guard", mutation{gq, uploadIf, strings.Replace(uploadIf, " && github.repository == 'full-chaos/dev-health-ops'", "", 1)}, "github.repository == 'full-chaos/dev-health-ops'"},
		{"the upload without the success guard", mutation{gq, uploadIf, strings.Replace(uploadIf, "success() && ", "", 1)}, "success()"},
		{"the upload pinned to a tag", mutation{gq, "actions/upload-artifact@" + uploadActionSHA + " # v7\n        with:\n          name: reach-store", "actions/upload-artifact@v7\n        with:\n          name: reach-store"}, "upload step must be pinned"},
		{"the upload under another name", mutation{gq, "          name: reach-store\n", "          name: reach-store-x\n"}, "must name the artifact reach-store"},
		{"the upload with a short retention", mutation{gq, "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 30", "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 1"}, "30 days"},
		{"the upload tolerating an empty store", mutation{gq, "          retention-days: 30\n          if-no-files-found: error", "          retention-days: 30\n          if-no-files-found: warn"}, "fail on an empty store"},
		{"the upload also on every event", mutation{gq, uploadIf, strings.Replace(uploadIf, "'full-chaos/dev-health-ops'\n        continue-on-error", "'full-chaos/dev-health-ops' || always()\n        continue-on-error", 1)}, "upload condition must be exactly"},
		{"the upload never runs", mutation{gq, uploadIf, strings.Replace(uploadIf, "'full-chaos/dev-health-ops'\n        continue-on-error", "'full-chaos/dev-health-ops' && false\n        continue-on-error", 1)}, "upload condition must be exactly"},
		{"the upload fed by another directory", mutation{gq, "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 30", "          path: ${{ runner.temp }}/plan-reads-reach-old\n          retention-days: 30"}, "upload path"},
		{"a second reach-store upload in the leg", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n", "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n\n      - name: extra\n        uses: actions/upload-artifact@" + uploadActionSHA + "\n        with:\n          name: reach-store\n          path: go.mod\n"}, "artifact named reach-store"},
		{"a reach-store upload in another job", mutation{gq, planStep, extraUpload("reach-store", "") + planStep}, "artifact named reach-store"},
		{"an upload named only by an expression", mutation{gq, planStep, extraUpload("${{ matrix.x }}", "") + planStep}, "may be reach-store"},
		{"an upload named reach-store through the step env", mutation{gq, planStep, extraUpload("${{ env.ARTIFACT_NAME }}", "ARTIFACT_NAME: reach-store") + planStep}, "uploads an artifact named reach-store"},
		{"an upload named reach- and an expression", mutation{gq, planStep, extraUpload("reach-${{ matrix.x }}", "") + planStep}, "may be reach-store"},
		{"the variable at job level", mutation{gq, "      # The default 600 s per-package go test timeout is too small for the pool.\n", "      PLAN_READS_STORE_OUT: /mnt/go-cache/plan-reads\n      # The default 600 s per-package go test timeout is too small for the pool.\n"}, "set at job level"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, files, c.m)
			expectViolation(t, reachStoreViolations(t, planted), c.want)
		})
	}
	// Artifact names the census lets through: one that only starts with reach-store, and a current matrix name.
	for _, c := range []struct {
		name string
		m    mutation
	}{
		{"an upload named reach-store-debug", mutation{gq, planStep, extraUpload("reach-store-debug", "") + planStep}},
		{"an upload named by the matrix after a literal prefix", mutation{gq, planStep, extraUpload("go-junit-part-${{ matrix.name }}", "") + planStep}},
	} {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, files, c.m)
			expectNoViolations(t, reachStoreViolations(t, planted))
		})
	}
}

// fetchStatusRead: a line that runs ci/reach_store_fetch.sh and keeps its status for a later case. A GitHub run step is
// bash -e (set -uo pipefail keeps -e), so a bare `x="$(fetch)"` ends the step on a miss (exit 3) before `case "$?"` runs.
var fetchStatusRead = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*="\$\(bash ci/reach_store_fetch\.sh [^\n]*\)" \|\| ([A-Za-z_][A-Za-z0-9_]*)=\$\?$`)

// fetchStatusViolations: every run line of every workflow that calls ci/reach_store_fetch.sh reads its status with the
// `|| rc=$?` form, never by a bare assignment and "$?", and never inside an if line (CHAOS-15338: `if c; then
// fetched="$(fetch)"; fi` still ends the step); the three callers (both plan steps and the plan-reads fetch step) are all
// found. Each caller step takes its base from ci/pr_effective_base.sh (the one pull request base of the changed list,
// the planner, the store lookup and --merge-base), hands it PR_HEAD_SHA, and parses the receipt with
// ci/reach_store_receipt.sh (the one strict parser), never by hand.
func fetchStatusViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	callers := 0
	for _, name := range workflowNames(t, root) {
		for job, jv := range jobsOf(loadWf(t, root, name)) {
			for _, st := range stepsOf(jv) {
				lines := strings.Split(runLines(st), "\n")
				for i, l := range lines {
					if strings.HasPrefix(l, "#") || !strings.Contains(l, "ci/reach_store_fetch.sh") {
						continue
					}
					callers++
					where := fmt.Sprintf("%s:%s step %q", name, job, asString(st["name"]))
					m := fetchStatusRead.FindStringSubmatch(l)
					if m == nil {
						add := l
						if i+1 < len(lines) {
							add += " / " + lines[i+1]
						}
						out = append(out, fmt.Sprintf("%s: the fetch status must be read with || <var>=$? (a GitHub run step is bash -e, so a bare assignment ends the step on a miss): %s", where, add))
						continue
					}
					if i+1 >= len(lines) || lines[i+1] != `case "${`+m[1]+`}" in` {
						out = append(out, fmt.Sprintf("%s: the line after the fetch must be case \"${%s}\" in", where, m[1]))
					}
				}
				run := asString(st["run"])
				if !strings.Contains(run, "ci/reach_store_fetch.sh") {
					continue
				}
				where := fmt.Sprintf("%s:%s step %q", name, job, asString(st["name"]))
				if !strings.Contains(run, `mb="$(bash ci/pr_effective_base.sh)"`) || strings.Contains(run, "git merge-base") {
					out = append(out, fmt.Sprintf("%s: the step must take mb from ci/pr_effective_base.sh (one pull request base), not from its own git merge-base", where))
				}
				if got := asString(asMap(st["env"])["PR_HEAD_SHA"]); got != "${{ github.event.pull_request.head.sha }}" {
					out = append(out, fmt.Sprintf("%s: ci/pr_effective_base.sh needs PR_HEAD_SHA: ${{ github.event.pull_request.head.sha }} (got %q)", where, got))
				}
				if !strings.Contains(run, `"$(bash ci/reach_store_receipt.sh "${fetched}")"`) || strings.Contains(run, "read -r tag") {
					out = append(out, fmt.Sprintf("%s: the step must parse the fetch receipt with ci/reach_store_receipt.sh, not by hand", where))
				}
			}
		}
	}
	if callers != 3 {
		out = append(out, fmt.Sprintf("want 3 callers of ci/reach_store_fetch.sh (both plan steps and the plan-reads fetch step), got %d", callers))
	}
	return out
}

func TestReachStoreFetchStatusSurvivesBashE(t *testing.T) {
	root := rootOf(t)
	expectNoViolations(t, fetchStatusViolations(t, root))
	const gq, gy = ".github/workflows/go-quality.yml", ".github/workflows/go.yml"
	bare := func(indent string) mutation {
		const call = `fetched="$(bash ci/reach_store_fetch.sh "${mb}" "${RUNNER_TEMP}/reach-store")"`
		return mutation{
			old: indent + "fetch_rc=0\n" + indent + call + " || fetch_rc=$?\n" + indent + "case \"${fetch_rc}\" in\n",
			new: indent + call + "\n" + indent + "case \"$?\" in\n",
		}
	}
	for _, c := range []struct {
		name, file, indent string
	}{
		{"the go-quality plan step reads $?", gq, strings.Repeat(" ", 16)},
		{"the plan-reads fetch step reads $?", gq, strings.Repeat(" ", 10)},
		{"the integration plan step reads $?", gy, strings.Repeat(" ", 12)},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := bare(c.indent)
			m.file = c.file
			planted := plantTree(t, root, []string{gq, gy}, m)
			expectViolation(t, fetchStatusViolations(t, planted), "the fetch status must be read with || <var>=$?")
		})
	}
	// CHAOS-15338: the forms the census refuses besides the bare read, planted at every caller of a workflow at once.
	const fetchCall = `fetched="$(bash ci/reach_store_fetch.sh "${mb}" "${RUNNER_TEMP}/reach-store")"`
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"the go-quality fetches inside an if body", mutation{gq, fetchCall + " || fetch_rc=$?", allMarker + "if true; then " + fetchCall + "; fi"}, "the fetch status must be read with || <var>=$?"},
		{"the integration fetch inside an if body", mutation{gy, fetchCall + " || fetch_rc=$?", allMarker + "if true; then " + fetchCall + "; fi"}, "the fetch status must be read with || <var>=$?"},
		{"the go-quality callers take their own merge base", mutation{gq, `mb="$(bash ci/pr_effective_base.sh)"`, allMarker + `mb="$(git merge-base "${BASE_SHA}" HEAD)"`}, "must take mb from ci/pr_effective_base.sh"},
		{"the integration caller takes its own merge base", mutation{gy, `mb="$(bash ci/pr_effective_base.sh)"`, allMarker + `mb="$(git merge-base "${BASE_SHA}" HEAD)"`}, "must take mb from ci/pr_effective_base.sh"},
		{"the go-quality callers parse the receipt by hand", mutation{gq, `"$(bash ci/reach_store_receipt.sh "${fetched}")"`, allMarker + `"$(printf '%s' "${fetched}" | cut -d ' ' -f 2)"`}, "must parse the fetch receipt with ci/reach_store_receipt.sh"},
		{"the integration caller parses the receipt by hand", mutation{gy, `"$(bash ci/reach_store_receipt.sh "${fetched}")"`, allMarker + `"$(printf '%s' "${fetched}" | cut -d ' ' -f 2)"`}, "must parse the fetch receipt with ci/reach_store_receipt.sh"},
		{"the plan-reads fetch step without PR_HEAD_SHA", mutation{gq, "          GH_TOKEN: ${{ github.token }}\n          PR_HEAD_SHA: ${{ github.event.pull_request.head.sha }}\n", "          GH_TOKEN: ${{ github.token }}\n"}, "needs PR_HEAD_SHA"},
	} {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, []string{gq, gy}, c.m)
			expectViolation(t, fetchStatusViolations(t, planted), c.want)
		})
	}
}
