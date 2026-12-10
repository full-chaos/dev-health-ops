package workflows_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-13716: the auth race and race-integration split legs of go-auth-service.yml reduce the go test -json they write into a
// runner directory (GO_TEST_LEG_JSON_DIR) to package/test/action/elapsed and upload that on main and merge_group runs, as the
// go-quality legs do, so ci/auth_race_split_weights.tsv and ci/auth_race_integration_split_weights.tsv can be refreshed from CI.
// The raw events carry test output and never leave the runner.

func authLegTimingsViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
	jobs := jobsOf(loadWf(t, root, "go-auth-service.yml"))
	for _, job := range []string{"auth-race", "auth-race-integration"} {
		runAt, reduceAt, uploadAt := -1, -1, -1
		var reduce, upload yamlMap
		for i, s := range stepsOf(jobs[job]) {
			switch {
			case strings.Contains(asString(s["run"]), "bash ci/check_go.sh auth "+strings.TrimPrefix(job, "auth-")+"-leg "):
				runAt = i
			case strings.Contains(asString(s["run"]), "go-test-timings/"):
				reduceAt, reduce = i, s
			case strings.HasPrefix(asString(s["uses"]), "actions/upload-artifact@") && strings.Contains(asString(asMap(s["with"])["path"]), "go-test-timings"):
				uploadAt, upload = i, s
			}
		}
		if runAt < 0 || reduce == nil || upload == nil {
			add("go-auth-service.yml:%s: the leg run, the timings reduction and the timings upload steps must all exist", job)
			continue
		}
		if !(runAt < reduceAt && reduceAt < uploadAt) {
			add("go-auth-service.yml:%s: the order must be leg run, reduction, upload (got %d, %d, %d)", job, runAt, reduceAt, uploadAt)
		}
		for name, step := range map[string]yamlMap{"reduction": reduce, "upload": upload} {
			if cond := asString(step["if"]); !ifSame(cond, "always() && github.event_name != 'pull_request'") {
				add("go-auth-service.yml:%s: the timings %s condition is %q, want always() && github.event_name != 'pull_request'", job, name, cond)
			}
			if step["continue-on-error"] != true {
				add("go-auth-service.yml:%s: the timings %s must be continue-on-error: it never decides the leg", job, name)
			}
		}
		script := asString(reduce["run"])
		if !strings.Contains(script, "[.Package, .Test, .Action, (.Elapsed // 0)] | @tsv") || strings.Contains(script, ".Output") {
			add("go-auth-service.yml:%s: the reduction must emit package, test, action and elapsed only, never .Output", job)
		}
		if !strings.Contains(script, "go-test-timings/"+job+"-${{ matrix.leg }}.tsv.gz") || !strings.Contains(script, "go-test-leg-json/*.json") {
			add("go-auth-service.yml:%s: the reduction must read the runner leg directory and write go-test-timings/%s-<leg>.tsv.gz", job, job)
		}
		if !pinnedUpload.MatchString(asString(upload["uses"])) {
			add("go-auth-service.yml:%s: the timings upload is not pinned to a commit SHA: %q", job, asString(upload["uses"]))
		}
		with := asMap(upload["with"])
		if p := strings.TrimSuffix(strings.TrimSpace(asString(with["path"])), "/"); p != "go-test-timings" {
			add("go-auth-service.yml:%s: the timings upload path %q is not go-test-timings/", job, asString(with["path"]))
		}
		if got := asString(with["name"]); got != "go-test-timings-"+job+"-${{ matrix.leg }}" {
			add("go-auth-service.yml:%s: the timings artifact name %q does not name the leg", job, got)
		}
		if r, ok := with["retention-days"].(int); !ok || r != 14 {
			add("go-auth-service.yml:%s: the timings retention is %v, want 14 days", job, with["retention-days"])
		}
	}
	return out
}

func TestAuthRaceLegsUploadOnlyReducedTimings(t *testing.T) {
	expectNoViolations(t, authLegTimingsViolations(t, rootOf(t)))
}

func TestAuthLegTimingsGuardPlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const wf = ".github/workflows/go-auth-service.yml"
	for _, c := range []struct {
		name string
		m    mutation
		want string
	}{
		{"the reduction keeps the output", mutation{wf, "(.Elapsed // 0)] | @tsv' \"${f}\"\n          done | gzip -9 > \"go-test-timings/auth-race-${{ matrix.leg }}", "(.Elapsed // 0), .Output] | @tsv' \"${f}\"\n          done | gzip -9 > \"go-test-timings/auth-race-${{ matrix.leg }}"}, "never .Output"},
		{"the upload decides the leg", mutation{wf, "      - name: Upload the leg's per-test timings\n        if: always() && github.event_name != 'pull_request'\n        continue-on-error: true\n        uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7\n        with:\n          name: go-test-timings-auth-race-${{ matrix.leg }}", "      - name: Upload the leg's per-test timings\n        if: always() && github.event_name != 'pull_request'\n        uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7\n        with:\n          name: go-test-timings-auth-race-${{ matrix.leg }}"}, "never decides the leg"},
		{"one name for every leg", mutation{wf, "name: go-test-timings-auth-race-integration-${{ matrix.leg }}", "name: go-test-timings-auth-race-integration"}, "does not name the leg"},
		{"another retention", mutation{wf, "          path: go-test-timings/\n          retention-days: 14\n          if-no-files-found: warn\n      - name: Save", "          path: go-test-timings/\n          retention-days: 90\n          if-no-files-found: warn\n      - name: Save"}, "want 14 days"},
		{"pull requests upload too", mutation{wf, "      - name: Reduce the leg's go test -json to per-test timings\n        if: always() && github.event_name != 'pull_request'", "      - name: Reduce the leg's go test -json to per-test timings\n        if: always()"}, "timings reduction condition"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, authLegTimingsViolations(t, plantTree(t, root, []string{wf}, c.m)), c.want)
		})
	}
}
