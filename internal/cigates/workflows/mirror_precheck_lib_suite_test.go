package workflows_test

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// CHAOS-11422: ci/mirror_precheck_lib_test.sh had no executing caller, and a change to the library or the suite did not
// even start the workflow whose precheck job sources the library.

const mirrorWf = ".github/workflows/mirror-test-images.yml"

var mirrorSuitePaths = []string{
	"ci/mirror_precheck_lib.sh",
	"ci/mirror_precheck_lib_test.sh",
	"ci/verify_base_images_test.sh",
	"ci/verify_base_sources.sh",
	"ci/verify_base_sources_test.sh",
	"ci/run_shell_tests.sh",
	"ci/suites.tsv",
}

// The push filter at the base commit 977adb6f95; with the publisher if (mirrorPublishIf), the suite wiring must not change either.
var basePushPaths = []string{
	"internal/testsupport/containers/harness.go",
	"ci/check_go.sh",
	"tests/compatibility/river/compose.compatibility.yml",
	"ci/builder_images.tsv",
	"ci/builder_images.sh",
	"ci/base_images.tsv",
	"ci/verify_base_images.sh",
	".github/workflows/test.yml",
	".github/workflows/live-e2e.yml",
	".github/workflows/mirror-test-images.yml",
}

func mirrorSuiteDefects(doc yamlMap) []string {
	var out []string
	var pushList []string
	for _, p := range asList(asMap(asMap(doc["on"])["push"])["paths"]) {
		pushList = append(pushList, asString(p))
	}
	if strings.Join(pushList, "\n") != strings.Join(basePushPaths, "\n") {
		out = append(out, "push paths differ from the base list: "+strings.Join(pushList, ", "))
	}
	if got := ifSquash(asString(asMap(jobsOf(doc)["mirror"])["if"])); !ifSame(got, mirrorPublishIf) {
		out = append(out, "the mirror publisher if differs from the base: "+got)
	}
	on := asMap(doc["on"])
	for _, event := range []string{"push", "pull_request"} {
		paths := map[string]bool{}
		for _, p := range asList(asMap(on[event])["paths"]) {
			paths[asString(p)] = true
		}
		for _, want := range mirrorSuitePaths {
			if event == "pull_request" && !paths[want] {
				out = append(out, event+" paths lack "+want)
			}
			// A push filter is workflow-wide: a suite-only push to main would start the publisher job.
			if event == "push" && paths[want] {
				out = append(out, "push paths must not list "+want+": the mirror publisher would run on a suite-only push")
			}
		}
	}
	job := asMap(jobsOf(doc)["precheck-lib-test"])
	if job == nil {
		return append(out, "job precheck-lib-test is missing")
	}
	if job["needs"] != nil {
		out = append(out, "job precheck-lib-test must not wait on another job")
	}
	if asString(job["runs-on"]) != "ubuntu-latest" {
		out = append(out, "job precheck-lib-test must run on ubuntu-latest")
	}
	if n, _ := job["timeout-minutes"].(int); n != 5 {
		out = append(out, "job precheck-lib-test needs a timeout-minutes of exactly 5")
	}
	if perms := asMap(job["permissions"]); len(perms) != 1 || asString(perms["contents"]) != "read" {
		out = append(out, "job precheck-lib-test permissions must be exactly contents: read")
	}
	dockerWord := regexp.MustCompile(`(^|[\s;&|(/'"\\])(docker|podman)(['"\s]|$)`)
	var jobKeys []string
	for k := range job {
		jobKeys = append(jobKeys, k)
	}
	sort.Strings(jobKeys)
	if strings.Join(jobKeys, ",") != "permissions,runs-on,steps,timeout-minutes" {
		out = append(out, "job precheck-lib-test job keys must be exactly permissions, runs-on, steps, timeout-minutes (no services, container or env): "+strings.Join(jobKeys, ", "))
	}
	for _, s := range stepsOf(job) {
		for k := range s {
			if k != "uses" && k != "name" && k != "run" {
				out = append(out, "job precheck-lib-test step keys must be uses, name or run only, got "+k)
			}
		}
		if dockerWord.MatchString(asString(s["run"])) {
			out = append(out, "job precheck-lib-test must run no docker command")
		}
		if u := strings.ToLower(asString(s["uses"])); strings.HasPrefix(u, "docker/") || strings.Contains(u, "login") {
			out = append(out, "job precheck-lib-test must use no docker or registry-login action")
		}
	}
	for _, s := range stepsOf(job) {
		if t := fmt.Sprint(s); strings.Contains(t, "secrets.") || strings.Contains(t, "secrets[") {
			out = append(out, "job precheck-lib-test must use no secret")
		}
	}
	ran := false
	for _, s := range stepsOf(job) {
		if strings.Contains(asString(s["run"]), "bash ci/run_shell_tests.sh mirror-precheck-lib") {
			ran = true
		}
	}
	if !ran {
		out = append(out, "job precheck-lib-test does not run `bash ci/run_shell_tests.sh mirror-precheck-lib`")
	}
	return out
}

func TestMirrorPrecheckLibSuiteRunsOnItsTrigger(t *testing.T) {
	root := rootOf(t)
	if d := mirrorSuiteDefects(loadWf(t, root, "mirror-test-images.yml")); len(d) > 0 {
		t.Fatalf("%s", strings.Join(d, "\n"))
	}
	const (
		pushLine = "  push:\n    branches: [main]\n    paths:\n"
		refGuard = "github.ref == 'refs/heads/main' &&"
	)
	for _, c := range []struct {
		m    mutation
		want string
	}{
		{mutation{mirrorWf, "      - ci/mirror_precheck_lib.sh\n", allMarker}, "pull_request paths lack ci/mirror_precheck_lib.sh"},
		{mutation{mirrorWf, "      - ci/mirror_precheck_lib_test.sh\n", allMarker}, "pull_request paths lack ci/mirror_precheck_lib_test.sh"},
		{mutation{mirrorWf, pushLine, pushLine + "      - ci/suites.tsv\n"}, "push paths must not list ci/suites.tsv"},
	} {
		tmp := plantTree(t, root, []string{mirrorWf}, c.m)
		d := strings.Join(mirrorSuiteDefects(loadWf(t, tmp, "mirror-test-images.yml")), "\n")
		if !strings.Contains(d, c.want) {
			t.Errorf("planted defect was not caught with %q: got %q", c.want, d)
		}
	}
	addStep := func(s yamlMap) func(yamlMap) {
		return func(j yamlMap) { j["steps"] = append(asList(j["steps"]), s) }
	}
	for _, c := range []struct {
		job  string
		edit func(yamlMap)
		want string
	}{
		{"precheck-lib-test", replaceInRun("bash ci/run_shell_tests.sh mirror-precheck-lib", "true"), "does not run"},
		{"precheck-lib-test", func(j yamlMap) { j["needs"] = "precheck" }, "must not wait on another job"},
		{"mirror", func(j yamlMap) { j["if"] = strings.Replace(asString(j["if"]), refGuard, "", 1) }, "publisher if differs from the base"},
		{"precheck-lib-test", func(j yamlMap) { asMap(j["permissions"])["packages"] = "write" }, "permissions must be exactly contents: read"},
		{"precheck-lib-test", func(j yamlMap) { j["timeout-minutes"] = 6 }, "timeout-minutes of exactly 5"},
		{"precheck-lib-test", func(j yamlMap) { j["timeout-minutes"] = 10 }, "timeout-minutes of exactly 5"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Pull", "run": "docker pull alpine"}), "must run no docker command"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Compose", "run": "docker compose up -d"}), "must run no docker command"},
		{"precheck-lib-test", addStep(yamlMap{"uses": "docker/login-action@v3"}), "must use no docker or registry-login action"},
		{"precheck-lib-test", addStep(yamlMap{"uses": "some-org/registry-login@v1"}), "must use no docker or registry-login action"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Quoted", "run": "\"docker\" pull alpine\n"}), "must run no docker command"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Quoted single", "run": "'podman' pull alpine\n"}), "must run no docker command"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Index secret", "run": "echo ${{ secrets['GHCR_TOKEN'] }}"}), "must use no secret"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Pod", "run": "podman run alpine true"}), "must run no docker command"},
		{"precheck-lib-test", func(j yamlMap) { j["services"] = yamlMap{"pg": yamlMap{"image": "postgres:18"}} }, "job keys must be exactly"},
		{"precheck-lib-test", func(j yamlMap) { j["container"] = "alpine" }, "job keys must be exactly"},
		{"precheck-lib-test", func(j yamlMap) { j["env"] = yamlMap{"X": "y"} }, "job keys must be exactly"},
		{"precheck-lib-test", addStep(yamlMap{"name": "Env step", "env": yamlMap{"X": "y"}, "run": "true"}), "step keys must be"},
		{"precheck-lib-test", addStep(yamlMap{"env": yamlMap{"TOKEN": "${{ secrets.GHCR_TOKEN }}"}, "run": "true"}), "must use no secret"},
	} {
		d := strings.Join(mirrorSuiteDefects(editJob(t, loadWf(t, root, "mirror-test-images.yml"), c.job, c.edit)), "\n")
		if !strings.Contains(d, c.want) {
			t.Errorf("planted defect was not caught with %q: got %q", c.want, d)
		}
	}
}

func TestMirrorIfGuardsAcceptReorderedTerms(t *testing.T) {
	root := repoRoot(t)
	doc := editJob(t, loadWf(t, root, "mirror-test-images.yml"), "mirror", func(j yamlMap) {
		j["if"] = "(github.event_name == 'schedule' || github.event_name == 'push' || github.event_name == 'workflow_dispatch') && github.ref == 'refs/heads/main'"
	})
	doc = editJob(t, doc, "dry-run", func(j yamlMap) { j["if"] = "${{ github.event_name=='pull_request' }}" })
	expectNoViolations(t, mirrorPushGuardViolations(t, plantDoc(t, mirrorWf, doc)))
	if d := mirrorSuiteDefects(doc); len(d) > 0 {
		t.Fatalf("%s", strings.Join(d, "\n"))
	}
}

// A control edits the command, never a comment line that names it.
func TestReplaceInRunSkipsCommentLines(t *testing.T) {
	j := yamlMap{"steps": []any{yamlMap{"run": "# Local command: bash x.sh\nbash x.sh"}}}
	replaceInRun("bash x.sh", "true")(j)
	if got := asString(stepsOf(j)[0]["run"]); got != "# Local command: bash x.sh\ntrue" {
		t.Errorf("replaceInRun gave %q", got)
	}
}
