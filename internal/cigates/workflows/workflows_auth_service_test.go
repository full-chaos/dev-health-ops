package workflows_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// CHAOS-10177: Go port of the YAML-shape tests of tests/tooling/test_go_auth_service_workflow.py (CHAOS-4887).
// The gate logic is `ci/check_go.sh auth`; the workflow only schedules it. What can rot silently: a job reusing a
// required context name (CHAOS-4834 class), the fuzz matrix drifting from the registry in check_go.sh, a fan-in
// that stops failing on a skipped relevant job. The exec test test_closure_check_executes_and_fails_on_a_forbidden_or_stale_module
// runs `go list` over four build configurations and is not a pure file read: it moves to PR C (script contracts).

var authFiles = []string{".github/workflows/go-auth-service.yml", ".github/workflows/go-quality.yml", "ci/check_go.sh", "ci/auth_closure_allow.tsv", "docker/go-worker.Dockerfile"}

// required contexts of ops main (ruleset 5324160) that other workflows produce, plus lint (retired, kept denied); auth-gate is also required but this workflow is its sole producer
var requiredContexts = map[string]bool{"test": true, "lint": true, "go-quality": true, "metrics-executed-proof": true,
	"live-e2e": true, "go-queue-gate": true, "image-queue-gate": true, "pr-title": true}

// the pair check must be a command that ends in `|| ...`, not text inside an echo or a comment
var gatePairRe = regexp.MustCompile(`(?m)^\s*\[ "\$\{pair#\*=\}" = "success" \] \|\|`)

var (
	authFuzzBlock  = regexp.MustCompile(`(?s)AUTH_FUZZ_TARGETS=\((.*?)\n\)`)
	authFuzzRow    = regexp.MustCompile(`"(\S+) (Fuzz\w+)"`)
	authStageCall  = regexp.MustCompile(`(?m)^\s*bash ci/check_go\.sh auth ([a-z-]+)`)
	authClosureFn  = regexp.MustCompile(`(?s)check_auth_closure\(\) \{(.*?)\n\}`)
	authStagesWant = []string{"test-leg", "race-leg", "race-integration-leg", "fuzz", "history", "vuln", "middleware", "fuzz-registry", "paths-selftest", "scope-selftest"}
)

func testSteps0(jobs map[string]any) []map[string]any {
	steps := append(append([]map[string]any{}, stepsOf(jobs["auth-test"])...), stepsOf(jobs["auth-race"])...)
	return append(steps, stepsOf(jobs["auth-race-integration"])...)
}

func authViolations(t *testing.T, root string) []string {
	t.Helper()
	wfText := readFile(t, filepath.Join(root, ".github/workflows/go-auth-service.yml"))
	checkGo := shellCode(readFile(t, filepath.Join(root, "ci/check_go.sh")))
	doc := parseYAML(t, wfText, "go-auth-service.yml")
	jobs := jobsOf(doc)
	var out []string

	for _, key := range sortedKeys(jobs) {
		name := key
		if n := asString(asMap(jobs[key])["name"]); n != "" {
			name = n
		}
		if requiredContexts[key] || requiredContexts[name] {
			out = append(out, fmt.Sprintf("job %s reuses a required context name (CHAOS-4834 class: a second producer of a required check)", key))
		}
		if !strings.HasPrefix(key, "auth-") {
			out = append(out, fmt.Sprintf("job %s must carry the auth- prefix", key))
		}
	}

	for event, cfg := range asMap(doc["on"]) {
		if m := asMap(cfg); m != nil {
			if _, p := m["paths"]; p {
				out = append(out, fmt.Sprintf("trigger %s has a paths filter: relevance is decided inside (auth-changes)", event))
			}
			if _, p := m["paths-ignore"]; p {
				out = append(out, fmt.Sprintf("trigger %s has a paths-ignore filter: relevance is decided inside (auth-changes)", event))
			}
		}
	}

	// The fuzz jobs are grouped by package (CHAOS-11417): a matrix row is {package, targets}, one job runs its targets one
	// `auth fuzz TARGET` call at a time. Every registered target must sit in exactly one group of its own package.
	var matrix []string
	fuzzJob := asMap(jobs["auth-fuzz"])
	groupOf := map[string]string{}
	for _, x := range asList(asMap(asMap(fuzzJob["strategy"])["matrix"])["include"]) {
		row := asMap(x)
		pkg := asString(row["package"])
		if pkg == "" {
			out = append(out, "an auth-fuzz matrix row has no package")
		}
		for _, target := range strings.Fields(asString(row["targets"])) {
			matrix = append(matrix, target)
			groupOf[target] = pkg
		}
	}
	var registry []string
	registryPkg := map[string]string{}
	if blk := authFuzzBlock.FindStringSubmatch(checkGo); blk == nil {
		out = append(out, "AUTH_FUZZ_TARGETS is no longer one literal array in ci/check_go.sh")
	} else {
		for _, m := range authFuzzRow.FindAllStringSubmatch(blk[1], -1) {
			registry = append(registry, m[2])
			registryPkg[m[2]] = strings.TrimPrefix(m[1], "./")
		}
	}
	sm, sr := append([]string{}, matrix...), append([]string{}, registry...)
	sort.Strings(sm)
	sort.Strings(sr)
	if !reflect.DeepEqual(sm, sr) {
		out = append(out, fmt.Sprintf("the auth-fuzz matrix %v differs from the AUTH_FUZZ_TARGETS registry %v: every registered parser needs a CI-visible fuzz job, exactly once, and no job may name a missing target", sm, sr))
	}
	uniq := map[string]bool{}
	for _, m := range matrix {
		uniq[m] = true
	}
	if len(uniq) != len(matrix) {
		out = append(out, "the auth-fuzz matrix repeats a target")
	}
	for target, pkg := range groupOf {
		if want, ok := registryPkg[target]; ok && want != pkg {
			out = append(out, fmt.Sprintf("fuzz target %s is grouped under package %q but the registry says %q", target, pkg, want))
		}
	}
	fuzzCalls := 0
	for _, st := range stepsOf(fuzzJob) {
		run := str(st["run"])
		if strings.Contains(run, `bash ci/check_go.sh auth fuzz "${target}"`) && strings.Contains(run, "for target in ${TARGETS}") {
			fuzzCalls++
		}
	}
	if fuzzCalls != 1 {
		out = append(out, "auth-fuzz must have exactly one step looping `auth fuzz \"${target}\"` over ${TARGETS}")
	}
	// one fuzz budget for every target: AUTH_FUZZTIME has one default in ci/check_go.sh and no job may override it
	if strings.Contains(wfText, "AUTH_FUZZTIME") {
		out = append(out, "the workflow sets AUTH_FUZZTIME: every target runs the one default budget of ci/check_go.sh")
	}

	// gofmt and vet are owned by go-quality's static leg on every event (CHAOS-11417): same packages, same flags, pure
	// functions of the source. The auth workflow must not run them again, and the owner must stay unskippable.
	for _, jn := range sortedKeys(jobs) {
		for _, st := range stepsOf(jobs[jn]) {
			if m := authStageCall.FindStringSubmatch(str(st["run"])); m != nil && (m[1] == "fmt" || m[1] == "vet") {
				out = append(out, fmt.Sprintf("job %s runs auth %s, which go-quality static owns", jn, m[1]))
			}
		}
	}
	quality := readFile(t, filepath.Join(root, ".github/workflows/go-quality.yml"))
	if !strings.Contains(quality, `if [ "${LEG}" = "static" ]; then`) || !strings.Contains(quality, "the static leg runs on every change set") {
		out = append(out, "go-quality's static leg no longer runs on every change set: auth fmt/vet have no owner")
	}
	if !regexp.MustCompile(`(?s)\n    static\)\n(\s*ci_leg_stage \S+ \S+\n)*?\s*ci_leg_stage format check_format\n(\s*ci_leg_stage \S+ \S+\n)*?\s*ci_leg_stage vet check_vet\n`).MatchString(checkGo) {
		out = append(out, "the static ci-leg no longer runs check_format and check_vet")
	}
	// the auth test and race legs are not duplicates of go-quality (no -count=1 there, race skips on pull requests): they stay, unconditional
	for _, st := range testSteps0(jobs) {
		if r := asString(st["run"]); (strings.HasPrefix(r, "bash ci/check_go.sh auth test-leg ") || strings.HasPrefix(r, "bash ci/check_go.sh auth race-leg ")) && st["if"] != nil {
			out = append(out, fmt.Sprintf("`%s` must run on every event: go-quality is not a superset of it", r))
		}
	}

	for _, key := range []string{"auth-go-quality", "auth-test", "auth-race", "auth-race-integration", "auth-fuzz"} {
		j := asMap(jobs[key])
		if !reflect.DeepEqual(asList(j["needs"]), []any{"auth-changes"}) {
			out = append(out, fmt.Sprintf("%s.needs must be [auth-changes], got %v", key, j["needs"]))
		}
		// CHAOS-15211: only auth-race also needs the event rule (race=true); every other job runs on every relevant change.
		wantIf := "needs.auth-changes.outputs.relevant == 'true'"
		if key == "auth-race" {
			wantIf += " && needs.auth-changes.outputs.race == 'true'"
		}
		if got := asString(j["if"]); !ifSame(got, wantIf) {
			out = append(out, fmt.Sprintf("%s.if must be exactly %s, got %q", key, wantIf, got))
		}
	}
	gate := asMap(jobs["auth-gate"])
	if !ifSame(asString(gate["if"]), "always()") {
		out = append(out, fmt.Sprintf("auth-gate.if must be always(), got %q", asString(gate["if"])))
	}
	var needs []string
	for _, n := range asList(gate["needs"]) {
		needs = append(needs, asString(n))
	}
	sort.Strings(needs)
	if !reflect.DeepEqual(needs, []string{"auth-changes", "auth-corpus-queue", "auth-fuzz", "auth-go-quality", "auth-race", "auth-race-integration", "auth-test"}) {
		out = append(out, fmt.Sprintf("auth-gate.needs must fan in auth-changes, auth-go-quality, auth-test, auth-race, auth-race-integration, auth-fuzz, auth-corpus-queue, got %v", needs))
	}
	var cancelNeeds []string
	for _, n := range asList(asMap(jobs["auth-cancel-stacked-queue-children"])["needs"]) {
		cancelNeeds = append(cancelNeeds, asString(n))
	}
	for _, n := range append(needs, "auth-gate") {
		if !slices.Contains(cancelNeeds, n) {
			out = append(out, fmt.Sprintf("auth-cancel-stacked-queue-children.needs must name %s: a red job of the entry must cancel the runs stacked on it", n))
		}
	}
	gateSteps := stepsOf(gate)
	if len(gateSteps) == 0 || !gatePairRe.MatchString(shellCode(asString(gateSteps[0]["run"]))) {
		out = append(out, "auth-gate must fail a relevant change whose gate job did not succeed (failed, cancelled OR skipped)")
	}

	gateCode := shellCode(asString(gateSteps[0]["run"]))
	for _, race := range []struct {
		job, pair, env, run string
		pre                 []string
	}{
		{"auth-race", `"auth-race=${race_result}"`, "RACE", `bash ci/check_go.sh auth race-leg "${{ matrix.leg }}" 3`, nil},
		// CHAOS-13779: the pre-pull warms the test images before the leg starts Testcontainers.
		{"auth-race-integration", `"auth-race-integration=${RACE_INTEGRATION}"`, "RACE_INTEGRATION", `bash ci/check_go.sh auth race-integration-leg "${{ matrix.leg }}" 4`, []string{"bash " + prepullCommand}},
	} {
		if !strings.Contains(gateCode, race.pair) || asString(asMap(gate["env"])[race.env]) != "${{ needs."+race.job+".result }}" {
			out = append(out, fmt.Sprintf("auth-gate must check the %s result in its pair loop: a failed or skipped %s must fail a relevant change", race.job, race.job))
		}
		if job := asMap(jobs[race.job]); fmt.Sprint(job["timeout-minutes"]) != "30" {
			out = append(out, fmt.Sprintf("%s must keep timeout-minutes 30: the cap is not raised (CHAOS-12213, CHAOS-12420)", race.job))
		}
		var runs []string
		for _, s := range stepsOf(jobs[race.job]) {
			if r := asString(s["run"]); strings.Contains(r, "check_go.sh") {
				runs = append(runs, r)
			}
		}
		if want := append(append([]string{}, race.pre...), race.run); !reflect.DeepEqual(runs, want) {
			out = append(out, fmt.Sprintf("%s must run exactly %q, got %v: each race leg has a job of its own", race.job, want, runs))
		}
	}
	for _, s := range stepsOf(jobs["auth-test"]) {
		if r := asString(s["run"]); strings.Contains(r, "check_go.sh auth race") {
			out = append(out, fmt.Sprintf("auth-test must not run `%s`: the race legs have their own job and cap", r))
		}
	}

	if fmt.Sprint(asMap(asMap(jobs["auth-race"])["env"])["CHECK_GO_JOB_CAP_MIN"]) != "30" {
		out = append(out, "auth-race must carry CHECK_GO_JOB_CAP_MIN 30: its go test -timeout is cut from that cap")
	}
	if fmt.Sprint(asMap(asMap(jobs["auth-race-integration"])["env"])["CHECK_GO_JOB_CAP_MIN"]) != "30" {
		out = append(out, "auth-race-integration must keep CHECK_GO_JOB_CAP_MIN 30: its package timeouts are cut from that cap")
	}

	testSteps := stepsOf(jobs["auth-test"])
	if len(testSteps) == 0 || fmt.Sprint(asMap(testSteps[0]["with"])["fetch-depth"]) != "0" {
		out = append(out, "auth-test must check out with fetch-depth 0: the source commit history check needs history")
	}
	history := false
	for _, s := range testSteps {
		if asString(s["run"]) == "bash ci/check_go.sh auth history" {
			history = true
		}
	}
	if !history {
		out = append(out, "auth-test must run `bash ci/check_go.sh auth history`")
	}
	for _, key := range []string{"auth-go-quality", "auth-fuzz"} {
		for _, s := range stepsOf(jobs[key]) {
			if strings.Contains(asString(s["run"]), "auth history") {
				out = append(out, fmt.Sprintf("%s runs the history check where history is not fetched", key))
			}
		}
	}

	stages := map[string]bool{}
	for _, jn := range sortedKeys(jobs) {
		for _, st := range stepsOf(jobs[jn]) {
			for _, m := range authStageCall.FindAllStringSubmatch(str(st["run"]), 1) {
				stages[m[1]] = true
			}
		}
	}
	for _, w := range authStagesWant {
		if !stages[w] {
			out = append(out, fmt.Sprintf("the workflow no longer calls auth stage %q", w))
		}
	}
	for st := range stages {
		if !regexp.MustCompile(`(?m)^    ` + regexp.QuoteMeta(st) + `\) `).MatchString(checkGo) {
			out = append(out, fmt.Sprintf("the workflow calls auth stage %q that ci/check_go.sh does not define", st))
		}
	}

	closure := false
	for _, s := range testSteps {
		if asString(s["run"]) == "bash ci/check_go.sh auth closure" {
			closure = true
		}
	}
	if !closure {
		out = append(out, "auth-test must schedule `bash ci/check_go.sh auth closure`")
	}
	rows := 0
	for _, line := range strings.Split(readFile(t, filepath.Join(root, "ci/auth_closure_allow.tsv")), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rows++
		f := strings.Split(line, "\t")
		if len(f) != 2 || strings.TrimSpace(f[1]) == "" {
			out = append(out, fmt.Sprintf("auth_closure_allow.tsv row %q needs <module><TAB><reason>", line))
		}
		if strings.Contains(strings.ToLower(f[0]), "clickhouse") {
			out = append(out, fmt.Sprintf("auth_closure_allow.tsv allows %q: ClickHouse must never be in the auth closure", f[0]))
		}
	}
	if rows == 0 {
		out = append(out, "auth_closure_allow.tsv has no rows")
	}

	if !strings.Contains(shellCode(readFile(t, filepath.Join(root, "docker/go-worker.Dockerfile"))), "CGO_ENABLED=0") {
		out = append(out, "docker/go-worker.Dockerfile no longer builds with CGO_ENABLED=0: the closure check models that configuration")
	}
	if body := authClosureFn.FindStringSubmatch(checkGo); body == nil {
		out = append(out, "check_auth_closure is no longer one function")
	} else if !strings.Contains(body[1], "for cgo in 0 1") || !strings.Contains(body[1], "for arch in amd64 arm64") {
		out = append(out, "check_auth_closure no longer covers cgo 0/1 and amd64/arm64")
	}
	return out
}

// CHAOS-15211: the event rule of auth-race lives in the auth-changes step "race"; the gate accepts the skip under the same rule only.
func authWorkflowScripts(t *testing.T, root string) (raceStep, gateStep string) {
	t.Helper()
	jobs := jobsOf(parseYAML(t, readFile(t, filepath.Join(root, ".github/workflows/go-auth-service.yml")), "go-auth-service.yml"))
	for _, st := range stepsOf(jobs["auth-changes"]) {
		if asString(st["id"]) == "race" {
			raceStep = str(st["run"])
		}
	}
	if raceStep == "" {
		t.Fatal("auth-changes has no step with id race")
	}
	if got := asString(asMap(asMap(jobs["auth-changes"])["outputs"])["race"]); got != "${{ steps.race.outputs.race }}" {
		t.Fatalf("auth-changes must output race from steps.race, got %q", got)
	}
	gs := stepsOf(jobs["auth-gate"])
	if len(gs) == 0 {
		t.Fatal("auth-gate has no step")
	}
	return raceStep, str(gs[0]["run"])
}

func runScriptEnv(t *testing.T, script string, env map[string]string) (string, error) {
	t.Helper()
	cmd := exec.Command("bash", "-e", "-o", "pipefail", "-c", script)
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestAuthRaceEventRuleStep(t *testing.T) {
	raceStep, _ := authWorkflowScripts(t, repoRoot(t))
	for _, c := range []struct{ event, ciFull, want string }{
		{"pull_request", "false", "race=false"},
		{"pull_request", "true", "race=true"},
		{"push", "false", "race=true"},
		{"merge_group", "false", "race=true"},
		{"workflow_dispatch", "false", "race=true"},
	} {
		t.Run(c.event+"/ci:full="+c.ciFull, func(t *testing.T) {
			outFile := filepath.Join(t.TempDir(), "out")
			if out, err := runScriptEnv(t, raceStep, map[string]string{"EVENT": c.event, "CI_FULL": c.ciFull, "GITHUB_OUTPUT": outFile}); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			got := readFile(t, outFile)
			if strings.TrimSpace(got) != c.want {
				t.Fatalf("GITHUB_OUTPUT = %q, want %q", got, c.want)
			}
		})
	}
}

func TestAuthGateSkippedRaceRule(t *testing.T) {
	_, gate := authWorkflowScripts(t, repoRoot(t))
	base := map[string]string{"RELEVANT": "true", "CORPUS_RELEVANT": "false", "CORPUS": "skipped", "CHANGES": "success",
		"QUALITY": "success", "TEST": "success", "RACE": "success", "RACE_INTEGRATION": "success", "FUZZ": "success",
		"EVENT_NAME": "pull_request", "CI_FULL": "false"}
	for _, c := range []struct {
		name string
		set  map[string]string
		pass bool
	}{
		{"pull_request no label skipped race passes", map[string]string{"RACE": "skipped"}, true},
		{"pull_request no label green race passes", nil, true},
		{"pull_request no label failed race fails", map[string]string{"RACE": "failure"}, false},
		{"pull_request no label cancelled race fails", map[string]string{"RACE": "cancelled"}, false},
		{"pull_request ci:full skipped race fails", map[string]string{"RACE": "skipped", "CI_FULL": "true"}, false},
		{"push skipped race fails", map[string]string{"RACE": "skipped", "EVENT_NAME": "push"}, false},
		{"merge_group skipped race fails", map[string]string{"RACE": "skipped", "EVENT_NAME": "merge_group"}, false},
		{"workflow_dispatch skipped race fails", map[string]string{"RACE": "skipped", "EVENT_NAME": "workflow_dispatch"}, false},
		{"skipped race-integration fails on an unlabelled pull request", map[string]string{"RACE": "skipped", "RACE_INTEGRATION": "skipped"}, false},
		{"skipped test fails on an unlabelled pull request", map[string]string{"RACE": "skipped", "TEST": "skipped"}, false},
		{"not relevant is unchanged", map[string]string{"RELEVANT": "false", "RACE": "skipped", "TEST": "skipped", "FUZZ": "skipped", "QUALITY": "skipped", "RACE_INTEGRATION": "skipped"}, true},
		{"not relevant on push is unchanged", map[string]string{"RELEVANT": "false", "RACE": "skipped", "TEST": "skipped", "FUZZ": "skipped", "QUALITY": "skipped", "RACE_INTEGRATION": "skipped", "EVENT_NAME": "push"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := map[string]string{}
			for k, v := range base {
				env[k] = v
			}
			for k, v := range c.set {
				env[k] = v
			}
			out, err := runScriptEnv(t, gate, env)
			if c.pass && err != nil {
				t.Fatalf("gate must pass: %v\n%s", err, out)
			}
			if !c.pass && err == nil {
				t.Fatalf("gate must fail; output:\n%s", out)
			}
		})
	}
}

func TestAuthServiceWorkflow(t *testing.T) {
	expectNoViolations(t, authViolations(t, repoRoot(t)))
}

func TestAuthServiceWorkflowPlantedDefects(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	const wf, quality, cg, tsv, dockerfile = ".github/workflows/go-auth-service.yml", ".github/workflows/go-quality.yml", "ci/check_go.sh", "ci/auth_closure_allow.tsv", "docker/go-worker.Dockerfile"
	cases := []struct {
		name string
		muts []mutation
		want []string
	}{
		{"job reuses required context lint", []mutation{{wf, "\n  auth-go-quality:", "\n  lint:"}}, []string{"required context", "auth- prefix"}},
		{"trigger gains a path filter", []mutation{{wf, "pull_request:", "pull_request:\n    paths: ['internal/auth/**']"}}, []string{"paths filter"}},
		{"registry gains a target with no fuzz job", []mutation{{cg, "AUTH_FUZZ_TARGETS=(\n", "AUTH_FUZZ_TARGETS=(\n  \"./internal/auth/x FuzzPlanted\"\n"}}, []string{"differs from the AUTH_FUZZ_TARGETS registry", "FuzzPlanted"}},
		{"gate stops failing on a skipped job", []mutation{{wf, `[ "${pair#*=}" = "success" ]`, `[ "${pair#*=}" != "failure" ]`}}, []string{"failed, cancelled OR skipped"}},
		{"gate job drops its always()", []mutation{{wf, "  auth-gate:\n    if: always()", "  auth-gate:\n    if: success()"}}, []string{"always()"}},
		{"the auth race step echoes the command instead of running it", []mutation{{wf, "run: bash ci/check_go.sh auth race-leg \"${{ matrix.leg }}\" 3\n", "run: 'echo \"run: bash ci/check_go.sh auth race-leg\"'\n"}}, []string{"no longer calls auth stage \"race-leg\""}},
		{"an auth gate job runs on a condition that is always false", []mutation{{wf, "    if: needs.auth-changes.outputs.relevant == 'true'\n", "    if: false && needs.auth-changes.outputs.relevant == 'true'\n"}}, []string{"if must be exactly"}},
		{"the gate's success check is only echoed", []mutation{{wf, `[ "${pair#*=}" = "success" ] ||`, `echo '[ "${pair#*=}" = "success" ] ||'; true ||`}}, []string{"failed, cancelled OR skipped"}},
		{"the closure loop survives only in a comment", []mutation{{cg, "for arch in amd64 arm64", "# for arch in amd64 arm64"}}, []string{"no longer covers cgo"}},
		{"CGO_ENABLED=0 survives only in a comment", []mutation{{dockerfile, "CGO_ENABLED=0", allMarker + "# CGO_ENABLED=0"}}, []string{"no longer builds with CGO_ENABLED=0"}},
		{"closure allow row loses its reason", []mutation{{tsv, "github.com/jackc/pgx/v5\tACP-ADR-01 item 5: PostgreSQL driver", "github.com/jackc/pgx/v5\t "}}, []string{"needs <module><TAB><reason>"}},
		{"closure allow list admits clickhouse", []mutation{{tsv, "github.com/jackc/pgx/v5\t", "github.com/ClickHouse/clickhouse-go/v2\tplanted\ngithub.com/jackc/pgx/v5\t"}}, []string{"ClickHouse must never"}},
		{"a fuzz group loses a target", []mutation{{wf, "targets: FuzzParseSAMLResponse FuzzSAMLSubject", "targets: FuzzParseSAMLResponse"}}, []string{"differs from the AUTH_FUZZ_TARGETS registry", "FuzzSAMLSubject"}},
		{"a fuzz target is listed twice", []mutation{{wf, "targets: FuzzParseSAMLResponse FuzzSAMLSubject", "targets: FuzzParseSAMLResponse FuzzSAMLSubject FuzzSAMLSubject"}}, []string{"repeats a target"}},
		{"a fuzz target is grouped under the wrong package", []mutation{{wf, "package: internal/auth/identity/saml\n            targets: FuzzParseSAMLResponse FuzzSAMLSubject", "package: internal/auth/identity/saml\n            targets: FuzzParseSAMLResponse FuzzSAMLSubject FuzzNormalizeEmail"}}, []string{"repeats a target", "grouped under package"}},
		{"a fuzz job sets its own budget", []mutation{{wf, "          TARGETS: ${{ matrix.targets }}\n", "          TARGETS: ${{ matrix.targets }}\n          AUTH_FUZZTIME: 5s\n"}}, []string{"sets AUTH_FUZZTIME"}},
		{"the fuzz loop stops calling the stage", []mutation{{wf, `bash ci/check_go.sh auth fuzz "${target}"`, `echo "${target}"`}}, []string{"exactly one step looping"}},
		{"the auth workflow runs vet again", []mutation{{wf, "      - name: Fuzz registry matches the tree\n", "      - name: go vet\n        run: bash ci/check_go.sh auth vet\n      - name: Fuzz registry matches the tree\n"}}, []string{"runs auth vet"}},
		{"the auth workflow runs gofmt again", []mutation{{wf, "      - name: Fuzz registry matches the tree\n", "      - name: gofmt\n        run: bash ci/check_go.sh auth fmt\n      - name: Fuzz registry matches the tree\n"}}, []string{"runs auth fmt"}},
		{"go-quality static may be skipped", []mutation{{quality, "the static leg runs on every change set", "the static leg may be skipped"}}, []string{"static leg no longer runs on every change set"}},
		{"go-quality static drops vet", []mutation{{cg, "      ci_leg_stage vet check_vet\n", ""}}, []string{"static ci-leg no longer runs"}},
		{"the auth race step gains a pull request guard", []mutation{{wf, "      - name: go test -race (auth packages, leg ${{ matrix.leg }} of 3)\n", "      - name: go test -race (auth packages, leg ${{ matrix.leg }} of 3)\n        if: github.event_name == 'pull_request'\n"}}, []string{"must run on every event"}},
		{"auth-race loses the pull request skip", []mutation{{wf, " && needs.auth-changes.outputs.race == 'true'\n", "\n"}}, []string{"auth-race.if must be exactly"}},
		{"auth-race-integration gains the race skip", []mutation{{wf, "    name: auth-race-integration (${{ matrix.leg }}/4)\n    needs: [auth-changes]\n    if: needs.auth-changes.outputs.relevant == 'true'\n", "    name: auth-race-integration (${{ matrix.leg }}/4)\n    needs: [auth-changes]\n    if: needs.auth-changes.outputs.relevant == 'true' && needs.auth-changes.outputs.race == 'true'\n"}}, []string{"auth-race-integration.if must be exactly"}},
		{"closure check stops covering arm64", []mutation{{cg, "for arch in amd64 arm64", "for arch in amd64"}}, []string{"no longer covers cgo"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, authFiles, c.muts...)
			expectViolation(t, authViolations(t, tree), c.want...)
		})
	}
}

// A registry row that is commented out is not a registered target: the guard must stay quiet about it.
func TestAuthFuzzRegistryIgnoresCommentedRows(t *testing.T) {
	root := repoRoot(t)
	const cg = "ci/check_go.sh"
	tree := plantTree(t, root, authFiles, mutation{cg, "AUTH_FUZZ_TARGETS=(\n", "AUTH_FUZZ_TARGETS=(\n  # \"./internal/auth/x FuzzCommentedOut\"\n"})
	expectNoViolations(t, authViolations(t, tree))
}

// authFuzzLoopScript is the run script of the auth-fuzz step, read from the workflow (not copied).
func authFuzzLoopScript(t *testing.T, root string) string {
	t.Helper()
	doc := parseYAML(t, readFile(t, filepath.Join(root, ".github/workflows/go-auth-service.yml")), "go-auth-service.yml")
	for _, st := range stepsOf(jobsOf(doc)["auth-fuzz"]) {
		if r := str(st["run"]); strings.Contains(r, "for target in ${TARGETS}") {
			return r
		}
	}
	t.Fatal("auth-fuzz has no step looping over ${TARGETS}")
	return ""
}

// A red target must not hide the receipts of the targets after it (CHAOS-11417): the loop runs every target, prints every
// proof line, names every red target at the end, and the job still fails. The script is the workflow's own, run against a
// stub ci/check_go.sh that fails the targets named FuzzRed*.
func TestAuthFuzzGroupRunsEveryTargetAndStillFails(t *testing.T) {
	script := authFuzzLoopScript(t, repoRoot(t))
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "ci"), 0o755); err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/bash\ncase \"$3\" in FuzzRed*) echo \"stub-red $3\" >&2; exit 1;; esac\necho \"auth-fuzz-proof: $3\"\n"
	if err := writeExecFile(filepath.Join(dir, "ci/check_go.sh"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(targets string) (string, error) {
		cmd := exec.Command("bash", "-e", "-o", "pipefail", "-c", script)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "TARGETS="+targets)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	out, err := run("FuzzRedA FuzzMid FuzzRedB FuzzLast")
	if err == nil {
		t.Fatalf("a group with red targets must fail the job; output:\n%s", out)
	}
	for _, want := range []string{"auth-fuzz-proof: FuzzMid", "auth-fuzz-proof: FuzzLast", "auth-fuzz: red target(s): FuzzRedA FuzzRedB"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q\n%s", want, out)
		}
	}
	if out, err = run("FuzzFirst FuzzLast"); err != nil {
		t.Fatalf("an all-green group must pass: %v\n%s", err, out)
	}
}
