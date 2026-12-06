package workflows_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The auth PITR drill runs in CI (CHAOS-14915): .github/workflows/drill-auth-pitr.yml runs ci/check_auth_pitr_drill.sh, which
// fails the job unless the verdict is PASS. No docker runs here: the cell reads the workflow and pins what makes a red
// drill a red check, what the job may not use (a token, a private runner, an org-specific literal) and what the
// artifact may hold.

const authPitrDrillWorkflow = ".github/workflows/drill-auth-pitr.yml"

const authPitrUploadIf = "always() && steps.drill.outputs.scan_complete == 'true'"

var authPitrExprAllowed = []string{
	"github.workflow",
	"github.event.pull_request.number || github.ref",
	"github.event_name == 'pull_request'",
	"github.run_id",
	"github.run_attempt",
	"github.workspace",
	"runner.temp",
}

func authPitrMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func authPitrDrillViolations(t *testing.T, text string) []string {
	t.Helper()
	var wf map[string]any
	if err := yaml.Unmarshal([]byte(text), &wf); err != nil {
		t.Fatalf("parse %s: %v", authPitrDrillWorkflow, err)
	}
	var out []string
	add := func(format string, args ...any) {
		out = append(out, authPitrDrillWorkflow+": "+fmt.Sprintf(format, args...))
	}

	on := authPitrMap(wf["on"])
	var events []string
	for k := range on {
		events = append(events, k)
	}
	slices.Sort(events)
	if !slices.Equal(events, []string{"pull_request", "workflow_dispatch"}) {
		add("on must be exactly pull_request and workflow_dispatch (no push, no merge_group), got %v", events)
	}
	have := map[string]bool{}
	paths, _ := authPitrMap(on["pull_request"])["paths"].([]any)
	for _, p := range paths {
		have[fmt.Sprint(p)] = true
	}
	for _, want := range []string{"scripts/drill-auth-pitr.sh", "scripts/drill-auth-pitr.compose.yml", "scripts/drill-capped-timeout.sh", "ci/check_auth_pitr_drill.sh", "internal/audit/drill_*", authPitrDrillWorkflow} {
		if !have[want] {
			add("the pull_request paths do not name %s", want)
		}
	}
	if perms := authPitrMap(wf["permissions"]); len(perms) != 1 || fmt.Sprint(perms["contents"]) != "read" {
		add("permissions must be exactly contents: read, got %v", wf["permissions"])
	}
	if c := authPitrMap(wf["concurrency"]); c["group"] == nil || c["cancel-in-progress"] == nil {
		add("concurrency needs a group and cancel-in-progress")
	}
	jobs := authPitrMap(wf["jobs"])
	job := authPitrMap(jobs["auth-pitr-drill"])
	if job == nil || len(jobs) != 1 {
		add("the workflow must have exactly the job auth-pitr-drill")
		return out
	}
	if fmt.Sprint(job["runs-on"]) != "ubuntu-latest" {
		add("runs-on must be ubuntu-latest, got %v", job["runs-on"])
	}
	if n, _ := job["timeout-minutes"].(int); n <= 0 {
		add("the job has no timeout-minutes")
	}
	if job["permissions"] != nil {
		add("the job must inherit the workflow permissions, it has its own block")
	}
	pin := regexp.MustCompile(`^[A-Za-z0-9._/-]+@[0-9a-f]{40}$`)
	runSteps, uploadSteps := 0, 0
	steps, _ := job["steps"].([]any)
	for _, raw := range steps {
		st := authPitrMap(raw)
		name := fmt.Sprint(st["name"])
		if st["continue-on-error"] != nil {
			add("step %q sets continue-on-error: a red drill would not fail the job", name)
		}
		if uses, _ := st["uses"].(string); uses != "" {
			if !pin.MatchString(uses) {
				add("step %q uses %q: not pinned to a 40-hex sha", name, uses)
			}
			if strings.HasPrefix(uses, "actions/upload-artifact@") {
				uploadSteps++
				if st["if"] != authPitrUploadIf {
					add("the upload step must run if: %s (an incomplete scan uploads nothing), got %v", authPitrUploadIf, st["if"])
				}
				if name := fmt.Sprint(authPitrMap(st["with"])["name"]); !strings.Contains(name, "github.run_id") || !strings.Contains(name, "github.run_attempt") {
					add("the upload name must carry the run id and the run attempt (a re-run uploads again and a same-name upload is refused), got %q", name)
				}
				if p := fmt.Sprint(authPitrMap(st["with"])["path"]); strings.Contains(strings.ToLower(p), "secret") || !strings.Contains(p, "drill-artifact-") {
					add("the upload path must be the artifact directory only, got %q", p)
				}
			}
		}
		if run, _ := st["run"].(string); run != "" {
			runSteps++
			if strings.TrimSpace(run) != "bash ci/check_auth_pitr_drill.sh" {
				add("the run step must be exactly bash ci/check_auth_pitr_drill.sh, got %q", run)
			}
			if st["if"] != nil {
				add("the drill step must have no if: a skipped step is a green check")
			}
			if st["id"] != "drill" {
				add("the drill step must have id: drill (the upload reads its scan_complete output)")
			}
			if fmt.Sprint(authPitrMap(st["env"])["DRILL_FENCE"]) != "1" {
				add("the drill step must set DRILL_FENCE to 1")
			}
		}
	}
	if runSteps != 1 || uploadSteps != 1 {
		add("want exactly one run step and one upload step, got %d and %d", runSteps, uploadSteps)
	}
	for _, m := range regexp.MustCompile(`\$\{\{\s*(.*?)\s*\}\}`).FindAllStringSubmatch(text, -1) {
		if !slices.Contains(authPitrExprAllowed, m[1]) {
			add("expression %q is not on the allowlist (the workflow name, run id, workspace, runner.temp, the PR number or ref, the event name)", m[1])
		}
	}
	for _, needle := range []string{
		"sec" + "rets", "self-" + "hosted", "oci" + "-", "/home/" + "ubuntu", "ghcr" + ".io", "GH_" + "TOKEN", "github." + "token", "arc" + "-runner", "|| " + "true",
	} {
		if strings.Contains(text, needle) {
			add("the workflow holds %q", needle)
		}
	}
	return out
}

func readAuthPitrDrillWorkflow(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), filepath.FromSlash(authPitrDrillWorkflow)))
	if err != nil {
		t.Fatalf("the auth PITR drill workflow is missing: %v", err)
	}
	return string(raw)
}

func TestAuthPitrDrillWorkflowShape(t *testing.T) {
	expectNoViolations(t, authPitrDrillViolations(t, readAuthPitrDrillWorkflow(t)))
}

func TestAuthPitrDrillWorkflowPlantedDefects(t *testing.T) {
	text := readAuthPitrDrillWorkflow(t)
	type plant struct{ from, to, want string }
	plants := map[string]plant{
		"a push trigger":                         {"  workflow_dispatch:\n", "  workflow_dispatch:\n  push:\n", "exactly pull_request and workflow_dispatch"},
		"a masked drill step":                    {"        run: bash ci/check_auth_pitr_drill.sh\n", "        continue-on-error: true\n        run: bash ci/check_auth_pitr_drill.sh\n", "continue-on-error"},
		"a skipped drill":                        {"      - name: Run the auth PITR drill\n", "      - name: Run the auth PITR drill\n        if: false\n", "no if"},
		"a private runner":                       {"runs-on: ubuntu-latest", "runs-on: self-" + "hosted", "ubuntu-latest"},
		"a token":                                {"          DRILL_FENCE: \"1\"\n", "          DRILL_FENCE: \"1\"\n          GH_" + "TOKEN: x\n", "GH_" + "TOKEN"},
		"an upload name without the run attempt": {"auth-pitr-drill-${{ github.run_id }}-${{ github.run_attempt }}", "auth-pitr-drill-${{ github.run_id }}", "run attempt"},
		"a wider permission":                     {"  contents: read\n", "  contents: write\n", "contents: read"},
		"a skippable upload":                     {"        if: always() && steps.drill.outputs.scan_complete == 'true'\n", "        if: success()\n", "scan_complete"},
		"an upload that ignores the marker":      {"        if: always() && steps.drill.outputs.scan_complete == 'true'\n", "        if: always()\n", "scan_complete"},
		"a drill step without its id":            {"        id: drill\n", "", "id: drill"},
	}
	for name, p := range plants {
		if !strings.Contains(text, p.from) {
			t.Fatalf("%s: the anchor is not in the workflow", name)
		}
		expectViolation(t, authPitrDrillViolations(t, strings.Replace(text, p.from, p.to, 1)), p.want)
	}
}
