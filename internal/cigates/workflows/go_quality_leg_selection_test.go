package workflows_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// CHAOS-11418: a pull request without the ci:full label starts no race leg. go-quality-plan filters ci/go_quality_legs.json
// with ci/go_quality_legs.sh into the matrix of go-quality-leg; the fan-in names the policy and stays `unconditional`.

const (
	legsWorkflow = ".github/workflows/go-quality.yml"
	legsScript   = "ci/go_quality_legs.sh"
	legsFile     = "ci/go_quality_legs.json"
	racePolicy   = "race: not run on PR by policy (runs in merge_group, on the main push and with the ci:full label)"
	draftPolicy  = "test: not run on an unlabelled draft"
)

func runLegsScript(t *testing.T, root string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{filepath.Join(root, legsScript)}, args...)...)
	cmd.Env = []string{"PATH=/usr/bin:/bin:/usr/local/bin"}
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatalf("running %s: %v", legsScript, err)
		}
		code = ee.ExitCode()
	}
	return out.String(), errb.String(), code
}

func legNames(t *testing.T, root string, matrixJSON string) []string {
	t.Helper()
	dir := t.TempDir()
	f := filepath.Join(dir, "m.json")
	if err := os.WriteFile(f, []byte(matrixJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("jq", "-r", ".[].name", f)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("jq: %v", err)
	}
	return strings.Fields(string(out))
}

func TestLegScriptSelectsRaceLegsByEvent(t *testing.T) {
	root := repoRoot(t)
	all := []string{"static", "plan-reads"}
	for k := 1; k <= 13; k++ {
		all = append(all, fmt.Sprintf("test-%d-of-13", k))
	}
	noRace := append([]string{}, all...)
	for k := 1; k <= 16; k++ {
		all = append(all, fmt.Sprintf("race-%d-of-16", k))
	}
	for _, c := range []struct {
		event, full string
		want        []string
		policy      string
	}{
		{"pull_request", "false", noRace, racePolicy},
		{"pull_request", "true", all, ""},
		{"merge_group", "false", all, ""},
		{"push", "false", all, ""},
		{"schedule", "false", all, ""},
		{"workflow_dispatch", "false", all, ""},
		{"an_event_nobody_knows", "false", all, ""},
	} {
		t.Run(c.event+"/ci_full="+c.full, func(t *testing.T) {
			out, errs, code := runLegsScript(t, root, c.event, c.full)
			if code != 0 {
				t.Fatalf("exit %d: %s", code, errs)
			}
			lines := strings.Split(out, "\n")
			if len(lines) < 2 {
				t.Fatalf("want a matrix line and a policy line, got %q", out)
			}
			if got := legNames(t, root, lines[0]); strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Fatalf("legs = %v, want %v", got, c.want)
			}
			if lines[1] != c.policy {
				t.Fatalf("policy line = %q, want %q", lines[1], c.policy)
			}
		})
	}
}

// A draft pull request without ci:integration or ci:full runs no leg; the workflow passes the draft flag as the fourth argument
// (the third, the leg file, stays empty for the default). Every other event ignores the flag.
func TestLegScriptRunsNoLegOnAnUnlabelledDraft(t *testing.T) {
	root := repoRoot(t)
	for _, c := range []struct {
		event, full, draft string
		wantEmpty          bool
		policy             string
	}{
		{"pull_request", "false", "true", true, draftPolicy},
		{"pull_request", "false", "false", false, racePolicy},
		{"pull_request", "true", "false", false, ""},
		{"merge_group", "false", "true", false, ""},
		{"push", "false", "true", false, ""},
	} {
		t.Run(c.event+"/ci_full="+c.full+"/draft="+c.draft, func(t *testing.T) {
			out, errs, code := runLegsScript(t, root, c.event, c.full, "", c.draft)
			if code != 0 {
				t.Fatalf("exit %d: %s", code, errs)
			}
			lines := strings.Split(out, "\n")
			if len(lines) < 2 {
				t.Fatalf("want a matrix line and a policy line, got %q", out)
			}
			if got := legNames(t, root, lines[0]); (len(got) == 0) != c.wantEmpty {
				t.Fatalf("legs = %v, want empty = %v", got, c.wantEmpty)
			}
			if lines[1] != c.policy {
				t.Fatalf("policy line = %q, want %q", lines[1], c.policy)
			}
		})
	}
	if _, _, code := runLegsScript(t, root, "pull_request", "false", "", "maybe"); code != 2 {
		t.Fatalf("a bad draft flag must exit 2, got %d", code)
	}
	f := filepath.Join(t.TempDir(), "legs.json")
	if err := os.WriteFile(f, []byte(`[]`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, code := runLegsScript(t, root, "pull_request", "false", f, "true"); code == 0 {
		t.Fatal("a draft must not hide an empty or broken leg file")
	}
}

func TestLegScriptRefusesAnEmptyOrBrokenLegList(t *testing.T) {
	root := repoRoot(t)
	for _, c := range []struct {
		name, content string
		args          []string
		wantCode      int
	}{
		{"empty array", `[]`, []string{"merge_group", "false"}, 3},
		{"only heavy legs on a pull request", `[{"name":"race-1-of-4","args":"race 1 4","heavy":true}]`, []string{"pull_request", "false"}, 3},
		{"no static leg", `[{"name":"test-1-of-1","args":"test 1 1"}]`, []string{"merge_group", "false"}, 3},
		{"not an array", `{"name":"static"}`, []string{"merge_group", "false"}, 3},
		{"not json", `static`, []string{"merge_group", "false"}, 5},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := filepath.Join(t.TempDir(), "legs.json")
			if err := os.WriteFile(f, []byte(c.content), 0o644); err != nil {
				t.Fatal(err)
			}
			out, _, code := runLegsScript(t, root, append(c.args, f)...)
			if code == 0 || strings.Contains(out, "static") {
				t.Fatalf("exit %d, stdout %q: a broken leg list must fail the plan job", code, out)
			}
		})
	}
	if _, _, code := runLegsScript(t, root, "pull_request", "maybe"); code != 2 {
		t.Fatalf("a bad ci:full flag must exit 2, got %d", code)
	}
	if _, _, code := runLegsScript(t, root, "pull_request", "false", filepath.Join(t.TempDir(), "missing.json")); code == 0 {
		t.Fatal("a missing leg file must fail")
	}
}

// A missing or skipped leg job (an unusable legs output) and a failed plan job turn the required go-quality context red.
func TestFanInIsRedWhenTheLegsOutputIsUnusable(t *testing.T) {
	for _, c := range []struct{ name, leg, plan string }{
		{"leg job skipped", "skipped", "success"},
		{"plan job failed, legs skipped", "skipped", "failure"},
		{"leg job failed", "failure", "success"},
		{"leg job cancelled", "cancelled", "success"},
		{"plan job skipped", "success", "skipped"},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := runGate(t, map[string]string{
				"GATE_NAME": "go-quality", "EVENT_NAME": "pull_request", "GATE_HAS_SELECTOR": "false",
				"GATED_JOB_1": "go-quality-leg|unconditional|" + c.leg, "GATED_JOB_2": "go-quality-plan|unconditional|" + c.plan,
			})
			if v.code == 0 {
				t.Fatalf("go-quality passed with leg=%s plan=%s: %s", c.leg, c.plan, v.stdout)
			}
		})
	}
	ok := runGate(t, map[string]string{
		"GATE_NAME": "go-quality", "EVENT_NAME": "pull_request", "GATE_HAS_SELECTOR": "false",
		"GATED_JOB_1": "go-quality-leg|unconditional|success", "GATED_JOB_2": "go-quality-plan|unconditional|success",
	})
	if ok.code != 0 {
		t.Fatalf("go-quality must pass when every started leg and the plan passed: %s %s", ok.stdout, ok.stderr)
	}
}

func legSelectionViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, sprintf(f, a...)) }
	doc := loadWf(t, root, "go-quality.yml")
	jobs := jobsOf(doc)
	leg, plan, fan := asMap(jobs["go-quality-leg"]), asMap(jobs["go-quality-plan"]), asMap(jobs["go-quality"])

	if got := asString(asMap(asMap(leg["strategy"])["matrix"])["include"]); !ifValueSame(got, "${{ fromJSON(needs.go-quality-plan.outputs.legs) }}") {
		add("go-quality-leg matrix.include must be ${{ fromJSON(needs.go-quality-plan.outputs.legs) }}, got %q: a static list starts every race leg on a pull request", got)
	}
	outs := asMap(plan["outputs"])
	if !ifValueSame(asString(outs["legs"]), "${{ steps.legs.outputs.legs }}") || !ifValueSame(asString(outs["race_policy"]), "${{ steps.legs.outputs.race_policy }}") {
		add("go-quality-plan must publish outputs legs and race_policy from step `legs`, got %v", outs)
	}
	if got := asString(outs["draft_skip"]); !ifValueSame(got, "${{ steps.legs.outputs.draft_skip }}") {
		add("go-quality-plan must publish output draft_skip from step `legs`, got %q", got)
	}
	if got := asString(leg["if"]); !legGateIf(got) {
		add("go-quality-leg must run only when draft_skip != 'true', got if: %q: an unlabelled draft starts no leg", got)
	}
	if types := asList(asMap(triggerEvents(doc)["pull_request"])["types"]); !reflect.DeepEqual(types, []any{"opened", "synchronize", "reopened", "ready_for_review"}) {
		add("go-quality pull_request types are %v, want [opened synchronize reopened ready_for_review]: the ready flip runs the legs a draft skipped", types)
	}
	gated := ""
	for _, st := range stepsOf(fan) {
		if asString(st["name"]) == "Aggregate go-quality result" {
			gated = asString(asMap(st["env"])["GATED_JOB_1"])
		}
	}
	if got := gated; !gatedJobSame(got, "go-quality-leg", "unconditional", legsGatedExpr) {
		add("the fan-in GATED_JOB_1 is %q: only an unlabelled draft may count the skipped legs as passed, every other run keeps `unconditional` on the leg result", got)
	}
	legsAt, planAt := -1, -1
	for i, s := range stepsOf(plan) {
		switch asString(s["id"]) {
		case "legs":
			legsAt = i
			run := shellCode(asString(s["run"]))
			if !runHasLine(run, `bash ci/go_quality_legs.sh "${EVENT_NAME}" "${CI_FULL}" "" "${DRAFT_SKIP}" > "${out}"`) {
				add("step legs must run exactly `bash ci/go_quality_legs.sh \"${EVENT_NAME}\" \"${CI_FULL}\" \"\" \"${DRAFT_SKIP}\" > \"${out}\"`: a third argument would read another leg file")
			}
			if n := strings.Count(run, "go_quality_legs"); n != 1 {
				add("step legs names go_quality_legs %d times, want once (the script call): nothing else may produce or rewrite the output", n)
			}
			if n := strings.Count(run, "legs="); n != 1 || !strings.Contains(squash(run), `printf 'legs=%s\n' "$(sed -n 1p "${out}")"`) {
				add("step legs must write legs= once, from line 1 of the script output")
			}
			env := asMap(s["env"])
			if !draftSkipExprOK(asString(env["DRAFT_SKIP"])) {
				add("step legs must take DRAFT_SKIP from %s, got %q: only an unlabelled draft pull request runs no leg", draftSkipExpr, asString(env["DRAFT_SKIP"]))
			}
			if !strings.Contains(squash(run), `printf 'draft_skip=%s\n' "${DRAFT_SKIP}"`) {
				add("step legs must publish draft_skip from DRAFT_SKIP")
			}
			if !ifValueSame(asString(env["CI_FULL"]), "${{ contains(github.event.pull_request.labels.*.name, 'ci:full') && 'true' || 'false' }}") || !ifValueSame(asString(env["EVENT_NAME"]), "${{ github.event_name }}") {
				add("step legs must take the event name and the ci:full label from the event, got %v", env)
			}
		case "plan":
			planAt = i
		}
	}
	if legsAt < 0 {
		add("go-quality-plan has no step `legs`")
	} else if planAt >= 0 && legsAt > planAt {
		add("step `legs` must come before the fallible plan step")
	}

	// (c) no other step of any job writes a `legs=` output or reads the leg file
	for jn, jv := range jobs {
		for _, st := range stepsOf(jv) {
			if jn == "go-quality-plan" && asString(st["id"]) == "legs" {
				continue
			}
			if r := asString(st["run"]); strings.Contains(r, "legs=") || strings.Contains(r, "go_quality_legs") {
				add("job %s step %q writes a legs output or names the leg file: the legs step is the only producer", jn, asString(st["name"]))
			}
		}
	}
	for jn, jv := range jobs {
		if _, ok := asMap(asMap(jv)["outputs"])["legs"]; ok && jn != "go-quality-plan" {
			add("job %s publishes an output named legs: only go-quality-plan may", jn)
		}
	}

	// (b) the script reads exactly ci/go_quality_legs.json and merges nothing else into the list
	script := shellCode(readFile(t, filepath.Join(root, legsScript)))
	if !strings.Contains(script, `legs="${3:-${here}/go_quality_legs.json}"`) {
		add("%s must default its leg file to the literal ${here}/go_quality_legs.json", legsScript)
	}
	var jqLines []string
	for _, l := range strings.Split(script, "\n") {
		if strings.Contains(l, "jq ") {
			jqLines = append(jqLines, strings.TrimSpace(l))
		}
	}
	wantJQ := []string{
		`matrix="$(jq -ce '[.[] | select((.heavy // false) | not)]' "${legs}")"`,
		`matrix="$(jq -ce '.' "${legs}")"`,
		`if ! jq -e 'type == "array" and length > 0 and any(.[]; .name == "static")' <<<"${matrix}" >/dev/null; then`,
		`dups="$(jq -r '[.[] | .name] | group_by(.) | map(select(length > 1) | .[0]) | join(", ")' "${legs}")"`,
		`shape="$(jq -r '`,
	}
	if !reflect.DeepEqual(jqLines, wantJQ) {
		add("%s runs jq as %q, want exactly %q: the matrix is the filtered leg file and nothing else", legsScript, jqLines, wantJQ)
	}
	if n := strings.Count(script, "go_quality_legs.json"); n != 1 {
		add("%s names go_quality_legs.json %d times, want once", legsScript, n)
	}

	var relevance map[string]any
	for _, s := range stepsOf(leg) {
		if asString(s["id"]) == "relevance" {
			relevance = s
		}
	}
	if relevance == nil {
		add("go-quality-leg has no step `relevance`")
	} else {
		run := shellCode(asString(relevance["run"]))
		i := strings.Index(run, `if [ "${HEAVY_ON_PR_WITHOUT_LABEL}" = "true" ]; then`)
		j := -1
		if i >= 0 {
			j = strings.Index(run[i:], "\nfi\n")
		}
		if i < 0 || j < 0 {
			add("the relevance step lost its HEAVY_ON_PR_WITHOUT_LABEL guard")
		} else if block := run[i : i+j]; !strings.Contains(block, "exit 1") || strings.Contains(block, "relevant=") || strings.Contains(block, "exit 0") {
			add("a race leg that starts on a pull request without ci:full must FAIL (exit 1), never report relevant=false or exit 0")
		}
	}

	var report map[string]any
	for _, s := range stepsOf(fan) {
		if asString(s["name"]) == "Report the race policy" {
			report = s
		}
	}
	switch {
	case report == nil:
		add("the go-quality fan-in has no step `Report the race policy`")
	default:
		if !ifValueSame(asString(asMap(report["env"])["RACE_POLICY"]), "${{ needs.go-quality-plan.outputs.race_policy }}") || !strings.Contains(asString(report["run"]), `>> "${GITHUB_STEP_SUMMARY}"`) {
			add("the race policy step must print needs.go-quality-plan.outputs.race_policy to the log and the step summary")
		}
		if !ifSame(asString(report["if"]), "always() && needs.go-quality-plan.outputs.race_policy != ''") {
			add("the race policy step must run with always() when a policy was set, got if: %q", asString(report["if"]))
		}
	}
	var draftReport map[string]any
	for _, st := range stepsOf(fan) {
		if asString(st["name"]) == "Report the draft skip" {
			draftReport = st
		}
	}
	if draftReport == nil {
		add("the go-quality fan-in has no step `Report the draft skip`")
	} else if !ifSame(asString(draftReport["if"]), "always() && needs.go-quality-plan.outputs.draft_skip == 'true'") || !strings.Contains(asString(draftReport["run"]), "DRAFT: legs not run") {
		add("the draft skip step must run with always() on a draft skip and print `DRAFT: legs not run`")
	}
	if !ifSame(asString(fan["if"]), "always()") {
		add("the go-quality fan-in must stay if: always()")
	}
	return out
}

const draftSkipExpr = "${{ github.event_name == 'pull_request' && github.event.pull_request.draft && !contains(github.event.pull_request.labels.*.name, 'ci:full') && !contains(github.event.pull_request.labels.*.name, 'ci:integration') && 'true' || 'false' }}"

const legsGatedExpr = "${{ needs.go-quality-plan.outputs.draft_skip == 'true' && 'success' || needs.go-quality-leg.result }}"

func draftSkipExprOK(got string) bool { return ifValueSame(got, draftSkipExpr) }

func sprintf(f string, a ...any) string { return fmt.Sprintf(f, a...) }

func TestGoQualityLegSelectionWiring(t *testing.T) {
	expectNoViolations(t, legSelectionViolations(t, repoRoot(t)))
}

func TestGoQualityLegSelectionPlantedDefects(t *testing.T) {
	root := repoRoot(t)
	files := []string{legsWorkflow, legsScript, legsFile}
	for _, c := range []struct {
		name string
		muts []mutation
		want []string
	}{
		{"a static matrix comes back", []mutation{{legsWorkflow, "include: ${{ fromJSON(needs.go-quality-plan.outputs.legs) }}", "include:\n          - name: static\n            args: static"}}, []string{"matrix.include must be"}},
		{"the matrix points at another output", []mutation{{legsWorkflow, "include: ${{ fromJSON(needs.go-quality-plan.outputs.legs) }}", "include: ${{ fromJSON(needs.go-quality-plan.outputs.race_policy) }}"}}, []string{"matrix.include must be"}},
		{"the producer is handed another file", []mutation{{legsWorkflow, `"${CI_FULL}" "" "${DRAFT_SKIP}" > "${out}"`, `"${CI_FULL}" ci/other_legs.json "${DRAFT_SKIP}" > "${out}"`}}, []string{"third argument"}},
		{"the script reads another file", []mutation{{legsScript, `${here}/go_quality_legs.json`, `${here}/other_legs.json`}}, []string{"literal ${here}/go_quality_legs.json"}},
		{"a second file is concatenated into the list", []mutation{{legsScript, `matrix="$(jq -ce '.' "${legs}")"`, `matrix="$(jq -ce -s 'add' "${legs}" "${here}/extra.json")"`}}, []string{"runs jq as"}},
		{"another step rewrites the legs output", []mutation{{legsWorkflow, "      - name: Set up Go\n        id: setup-go\n        uses: actions/setup-go@d8cbb8045d7f43706b9177cceb36c1f91a6644d5 # v7.1.0\n        with:\n          go-version-file: go.mod\n          cache-dependency-path", "      - name: Rewrite the legs\n        run: echo 'legs=[]' >> \"${GITHUB_OUTPUT}\"\n\n      - name: Set up Go\n        id: setup-go\n        uses: actions/setup-go@d8cbb8045d7f43706b9177cceb36c1f91a6644d5 # v7.1.0\n        with:\n          go-version-file: go.mod\n          cache-dependency-path"}}, []string{"only producer"}},
		{"the plan stops publishing the legs", []mutation{{legsWorkflow, "      legs: ${{ steps.legs.outputs.legs }}\n", ""}}, []string{"must publish outputs legs"}},
		{"the legs step runs after the plan step", []mutation{{legsWorkflow, "        id: legs\n", "        id: legs2\n"}}, []string{"no step `legs`"}},
		{"the legs step ignores the label", []mutation{{legsWorkflow, "CI_FULL: ${{ contains(github.event.pull_request.labels.*.name, 'ci:full') && 'true' || 'false' }}", "CI_FULL: 'true'"}}, []string{"ci:full label from the event"}},
		{"a racing leg on a pull request reports green again", []mutation{{legsWorkflow, `echo "::error title=RACE LEG STARTED ON A PULL REQUEST WITHOUT ci:full::${LEG} must not be in this matrix (see the legs step of go-quality-plan)"
            exit 1`, `printf 'relevant=false\n' >> "${GITHUB_OUTPUT}"
            exit 0`}}, []string{"must FAIL"}},
		{"the race policy step is dropped", []mutation{{legsWorkflow, "name: Report the race policy", "name: Report something"}}, []string{"no step `Report the race policy`"}},
		{"the race policy never reaches the summary", []mutation{{legsWorkflow, `echo "${RACE_POLICY}" >> "${GITHUB_STEP_SUMMARY}"`, `echo "${RACE_POLICY}"`}}, []string{"step summary"}},
		{"a draft pull request starts the legs", []mutation{{legsWorkflow, "    if: needs.go-quality-plan.outputs.draft_skip != 'true'\n", "    if: needs.go-quality-plan.outputs.draft_skip != 'never'\n"}}, []string{"go-quality-leg must run only when draft_skip"}},
		{"a labelled draft counts as unlabelled", []mutation{{legsWorkflow, " && !contains(github.event.pull_request.labels.*.name, 'ci:integration')", ""}}, []string{"must take DRAFT_SKIP"}},
		{"the fan-in forgives skipped legs on a ready run", []mutation{{legsWorkflow, "needs.go-quality-plan.outputs.draft_skip == 'true' && 'success' || needs.go-quality-leg.result", "'success'"}}, []string{"GATED_JOB_1"}},
		{"the ready flip stops starting a run", []mutation{{legsWorkflow, "types: [opened, synchronize, reopened, ready_for_review]", "types: [opened, synchronize, reopened]"}}, []string{"pull_request types"}},
		{"the fan-in can skip", []mutation{{legsWorkflow, "\n    if: always()\n    needs: [go-quality-plan, go-quality-leg]", "\n    if: success()\n    needs: [go-quality-plan, go-quality-leg]"}}, []string{"must stay if: always()"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, files, c.muts...)
			expectViolation(t, legSelectionViolations(t, tree), c.want...)
		})
	}
}

// The script is the plan: a pull request that keeps race legs, or an event that loses them, is caught by the table above.
func TestLegScriptPlantedDefects(t *testing.T) {
	root := repoRoot(t)
	files := []string{legsScript, legsFile}
	for _, c := range []struct {
		name string
		mut  mutation
	}{
		{"race stays on a pull request", mutation{legsScript, `"${ci_full}" = false ]; then`, `"${ci_full}" = maybe ]; then`}},
		{"race leaves the merge queue", mutation{legsScript, `[ "${event}" = pull_request ]`, `[ "${event}" != push ]`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, files, c.mut)
			if err := os.Chmod(filepath.Join(tree, legsScript), 0o755); err != nil {
				t.Fatal(err)
			}
			wrong := 0
			for _, e := range [][2]string{{"pull_request", "false"}, {"merge_group", "false"}} {
				out, _, code := runLegsScript(t, tree, e[0], e[1])
				hasRace := strings.Contains(out, "race-1-of-16")
				if code != 0 || hasRace != (e[0] == "merge_group") {
					wrong++
				}
			}
			if wrong == 0 {
				t.Fatal("the planted defect changed no leg selection: the table test would not catch it")
			}
		})
	}
}

func TestDraftSkipExprMustBeTheWholeScalar(t *testing.T) {
	if !draftSkipExprOK(draftSkipExpr) {
		t.Fatalf("the pinned expression itself is refused")
	}
	for _, got := range []string{draftSkipExpr + "\n", " " + draftSkipExpr, draftSkipExpr + " ", "x" + draftSkipExpr} {
		if draftSkipExprOK(got) {
			t.Errorf("draftSkipExprOK(%q) = true: GitHub would pass the text around the expression to go_quality_legs.sh", got)
		}
	}
}

// Reflowed spacing, regrouped terms, an expression wrapper and a reflowed function head read alike; a value-yielding
// expression keeps the order that decides its value, and a static-only step keeps its gate as an && term.
func TestGoQualityGatesReadTheirExpressionsAsTerms(t *testing.T) {
	root := repoRoot(t)
	const cg = "ci/check_go.sh"
	files := []string{cg, legsWorkflow, legsScript, legsFile}
	const gated = "${{ needs.go-quality-plan.outputs.draft_skip == 'true' && 'success' || needs.go-quality-leg.result }}"
	const staticIf = "if: steps.relevance.outputs.relevant == 'true' && matrix.name == 'static'\n"
	reflowed := plantTree(t, root, files,
		mutation{legsWorkflow, gated, "${{ (needs.go-quality-plan.outputs.draft_skip=='true' && 'success') || needs.go-quality-leg.result }}"},
		mutation{legsWorkflow, "go-quality-plan|unconditional|${{ needs.go-quality-plan.result }}", "go-quality-plan|unconditional|${{needs.go-quality-plan.result}}"},
		mutation{legsWorkflow, "if: always() && needs.go-quality-plan.outputs.race_policy != ''", "if: needs.go-quality-plan.outputs.race_policy != '' && always()"},
		mutation{legsWorkflow, "if: always() && needs.go-quality-plan.outputs.draft_skip == 'true'", "if: ${{ needs.go-quality-plan.outputs.draft_skip == 'true' && always() }}"},
		mutation{legsWorkflow, "\n    if: always()\n    needs: [go-quality-plan, go-quality-leg]", "\n    if: ${{ always() }}\n    needs: [go-quality-plan, go-quality-leg]"},
		mutation{legsWorkflow, staticIf, "if: matrix.name=='static' && steps.relevance.outputs.relevant == 'true'\n"},
		mutation{legsWorkflow, "if: steps.relevance.outputs.relevant == 'true' && matrix.name == 'plan-reads'\n", "if: matrix.name == ( 'plan-reads' ) && steps.relevance.outputs.relevant == 'true'\n"},
		mutation{legsWorkflow, "EVENT_NAME: ${{ github.event_name }}\n          CI_FULL: ${{ contains(github.event.pull_request.labels.*.name, 'ci:full') && 'true' || 'false' }}", "EVENT_NAME: ${{github.event_name}}\n          CI_FULL: ${{ contains(github.event.pull_request.labels.*.name,'ci:full') && 'true' || 'false' }}"},
		mutation{legsWorkflow, `bash ci/go_quality_legs.sh "${EVENT_NAME}" "${CI_FULL}" "" "${DRAFT_SKIP}" > "${out}"`, `bash ci/go_quality_legs.sh "${EVENT_NAME}"  "${CI_FULL}" "" "${DRAFT_SKIP}" >  "${out}"  # the one call`},
		mutation{legsWorkflow, `printf 'legs=%s\n' "$(sed -n 1p "${out}")"`, `printf  'legs=%s\n'  "$(sed -n 1p "${out}")"`},
		mutation{cg, "check_ci_leg() {", "check_ci_leg () {"},
		mutation{cg, "\n  ci)\n", "\n  ci)  # every stage of the legs\n"},
		mutation{cg, "check_test_shard() {", "check_test_shard()  {"},
	)
	expectNoViolations(t, legSelectionViolations(t, reflowed))
	expectNoViolations(t, qualityLegViolations(t, reflowed))

	for _, c := range []struct {
		name     string
		m        mutation
		sel, leg string
	}{
		{"the leg result comes first", mutation{legsWorkflow, gated, "${{ needs.go-quality-leg.result || needs.go-quality-plan.outputs.draft_skip == 'true' && 'success' }}"}, "GATED_JOB_1", "judge the legs `unconditional`"},
		{"the && yields the draft test, not 'success'", mutation{legsWorkflow, gated, "${{ 'success' && needs.go-quality-plan.outputs.draft_skip == 'true' || needs.go-quality-leg.result }}"}, "GATED_JOB_1", "judge the legs `unconditional`"},
		{"a static-only step gate is an || term", mutation{legsWorkflow, staticIf, "if: steps.relevance.outputs.relevant == 'true' || matrix.name == 'static'\n"}, "", "static-only step"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, files, c.m)
			if c.sel != "" {
				expectViolation(t, legSelectionViolations(t, tree), c.sel)
			}
			expectViolation(t, qualityLegViolations(t, tree), c.leg)
		})
	}
}

// A command line continued from a print line is an argument of the print, not the command.
func TestLegsCommandIsNotAContinuationLine(t *testing.T) {
	root := repoRoot(t)
	const cmd = "          bash ci/go_quality_legs.sh \"${EVENT_NAME}\""
	tree := plantTree(t, root, []string{legsWorkflow, legsScript, legsFile}, mutation{legsWorkflow, cmd, "          echo \"Planning matrix\" \\\n  " + cmd})
	expectViolation(t, legSelectionViolations(t, tree), "step legs must run exactly")
}
