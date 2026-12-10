package workflows_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The auth PITR drill runs in CI (CHAOS-14915): .github/workflows/drill-auth-pitr.yml runs ci/check_auth_pitr_drill.sh, which
// fails the job unless the verdict is PASS. No docker runs here: the cell reads the workflow and pins what makes a red
// drill a red check, what the job may not use (a token, a private runner, an org-specific literal) and what the
// artifact may hold.

const authPitrDrillWorkflow = ".github/workflows/drill-auth-pitr.yml"

const authPitrUploadName = "auth-pitr-drill-${{ github.run_id }}-${{ github.run_attempt }}"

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

// parsedScalars returns every key and string value of a parsed YAML document, so a comment is never part of it.
func parsedScalars(v any) []string {
	var out []string
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			out = append(out, k)
			out = append(out, parsedScalars(e)...)
		}
	case map[any]any:
		for k, e := range x {
			out = append(out, fmt.Sprint(k))
			out = append(out, parsedScalars(e)...)
		}
	case []any:
		for _, e := range x {
			out = append(out, parsedScalars(e)...)
		}
	case string:
		out = append(out, x)
	}
	return out
}

func authPitrDrillViolations(wf yamlMap) []string {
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
	drillAt, uploadAt := -1, -1
	steps, _ := job["steps"].([]any)
	for i, raw := range steps {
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
				uploadAt = i
				if !ifSame(asString(st["if"]), authPitrUploadIf) {
					add("the upload step must run if: %s (an incomplete scan uploads nothing), got %v", authPitrUploadIf, st["if"])
				}
				if name := fmt.Sprint(authPitrMap(st["with"])["name"]); name != authPitrUploadName {
					add("the upload name must be exactly %q: the run id and the run attempt as expressions (a re-run uploads again and a same-name upload is refused), got %q", authPitrUploadName, name)
				}
				if p := fmt.Sprint(authPitrMap(st["with"])["path"]); strings.Contains(strings.ToLower(p), "secret") || !strings.Contains(p, "drill-artifact-") {
					add("the upload path must be the artifact directory only, got %q", p)
				}
			}
		}
		if run, _ := st["run"].(string); run != "" {
			runSteps++
			drillAt = i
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
	} else if uploadAt < drillAt {
		add("the upload step must come after the drill step (it reads steps.drill.outputs.scan_complete; before the drill the output is empty and the upload skips)")
	}
	exprRe := regexp.MustCompile(`\$\{\{\s*(.*?)\s*\}\}`)
	for _, scalar := range parsedScalars(wf) {
		for _, m := range exprRe.FindAllStringSubmatch(scalar, -1) {
			if !slices.Contains(authPitrExprAllowed, m[1]) {
				add("expression %q is not on the allowlist (the workflow name, run id, workspace, runner.temp, the PR number or ref, the event name)", m[1])
			}
		}
		for _, needle := range []string{
			"sec" + "rets", "self-" + "hosted", "oci" + "-", "/home/" + "ubuntu", "ghcr" + ".io", "GH_" + "TOKEN", "github." + "token", "arc" + "-runner", "|| " + "true",
		} {
			if strings.Contains(scalar, needle) {
				add("the workflow holds %q", needle)
			}
		}
	}
	return out
}

func readAuthPitrDrillWorkflow(t *testing.T) yamlMap {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), filepath.FromSlash(authPitrDrillWorkflow)))
	if err != nil {
		t.Fatalf("the auth PITR drill workflow is missing: %v", err)
	}
	return parseYAML(t, string(raw), authPitrDrillWorkflow)
}

func TestAuthPitrDrillWorkflowShape(t *testing.T) {
	expectNoViolations(t, authPitrDrillViolations(readAuthPitrDrillWorkflow(t)))
}

func authPitrSteps(wf yamlMap) []any {
	steps, _ := authPitrMap(authPitrMap(wf["jobs"])["auth-pitr-drill"])["steps"].([]any)
	return steps
}

func authPitrStep(t *testing.T, wf yamlMap, name string) map[string]any {
	t.Helper()
	for _, raw := range authPitrSteps(wf) {
		if st := authPitrMap(raw); st["name"] == name {
			return st
		}
	}
	t.Fatalf("the workflow has no step named %q: the plant measures nothing", name)
	return nil
}

func TestAuthPitrDrillWorkflowPlantedDefects(t *testing.T) {
	const drillName, uploadName = "Run the auth PITR drill", "Upload the drill evidence"
	plants := []struct {
		name string
		edit func(t *testing.T, wf yamlMap)
		want string
	}{
		{"a push trigger", func(t *testing.T, wf yamlMap) {
			authPitrMap(wf["on"])["push"] = nil
		}, "exactly pull_request and workflow_dispatch"},
		{"a masked drill step", func(t *testing.T, wf yamlMap) {
			authPitrStep(t, wf, drillName)["continue-on-error"] = true
		}, "continue-on-error"},
		{"a skipped drill", func(t *testing.T, wf yamlMap) {
			authPitrStep(t, wf, drillName)["if"] = false
		}, "no if"},
		{"a private runner", func(t *testing.T, wf yamlMap) {
			authPitrMap(authPitrMap(wf["jobs"])["auth-pitr-drill"])["runs-on"] = "self-" + "hosted"
		}, "ubuntu-latest"},
		{"a token", func(t *testing.T, wf yamlMap) {
			authPitrMap(authPitrStep(t, wf, drillName)["env"])["GH_"+"TOKEN"] = "x"
		}, "GH_" + "TOKEN"},
		{"an upload name without the run attempt", func(t *testing.T, wf yamlMap) {
			authPitrMap(authPitrStep(t, wf, uploadName)["with"])["name"] = "auth-pitr-drill-${{ github.run_id }}"
		}, "run attempt"},
		{"a wider permission", func(t *testing.T, wf yamlMap) {
			authPitrMap(wf["permissions"])["contents"] = "write"
		}, "contents: read"},
		{"a skippable upload", func(t *testing.T, wf yamlMap) {
			authPitrStep(t, wf, uploadName)["if"] = "success()"
		}, "scan_complete"},
		{"an upload that ignores the marker", func(t *testing.T, wf yamlMap) {
			authPitrStep(t, wf, uploadName)["if"] = "always()"
		}, "scan_complete"},
		{"a drill step without its id", func(t *testing.T, wf yamlMap) {
			delete(authPitrStep(t, wf, drillName), "id")
		}, "id: drill"},
	}
	for _, p := range plants {
		t.Run(p.name, func(t *testing.T) {
			wf := readAuthPitrDrillWorkflow(t)
			p.edit(t, wf)
			expectViolation(t, authPitrDrillViolations(wf), p.want)
		})
	}
	t.Run("an upload before the drill", func(t *testing.T) {
		wf := readAuthPitrDrillWorkflow(t)
		steps := authPitrSteps(wf)
		drillAt, uploadAt := -1, -1
		for i, raw := range steps {
			switch authPitrMap(raw)["name"] {
			case drillName:
				drillAt = i
			case uploadName:
				uploadAt = i
			}
		}
		if drillAt < 0 || uploadAt < drillAt {
			t.Fatal("the drill step and then the upload step are not both steps of the job, in that order")
		}
		steps[drillAt], steps[uploadAt] = steps[uploadAt], steps[drillAt]
		if got := authPitrDrillViolations(wf); len(got) != 1 || !strings.Contains(got[0], "after the drill step") {
			t.Fatalf("want exactly the violation \"after the drill step\", got:\n%s", strings.Join(got, "\n"))
		}
	})
}

const authPitrLockPath = "ci/run_block_lock.tsv"

// authPitrLockReasonViolations: the run-block lock row of the upload step names the whole upload predicate, so a reviewer of
// the lock reads that the upload needs the scan_complete marker, not only always().
func authPitrLockReasonViolations(lock string) []string {
	var out []string
	rows := 0
	for _, line := range strings.Split(lock, "\n") {
		cells := strings.Split(line, "\t")
		if len(cells) != 7 || cells[0] != authPitrDrillWorkflow || cells[1] != "auth-pitr-drill" || !strings.HasSuffix(cells[2], " Upload the drill evidence") {
			continue
		}
		rows++
		if !strings.Contains(cells[6], "if: "+authPitrUploadIf) {
			out = append(out, fmt.Sprintf("%s: the reason of row %q must name the whole upload predicate if: %s, got %q", authPitrLockPath, cells[2], authPitrUploadIf, cells[6]))
		}
	}
	if rows != 1 {
		out = append(out, fmt.Sprintf("%s: want exactly one row for the upload step of %s, got %d", authPitrLockPath, authPitrDrillWorkflow, rows))
	}
	return out
}

// CHAOS-14980: the upload name guard matched with strings.Contains, so the literal words "github.run_id" and
// "github.run_attempt" passed in place of the expressions.
func TestAuthPitrDrillUploadNameExact(t *testing.T) {
	plants := map[string]string{
		"literal words in place of both expressions": "auth-pitr-drill-github.run_id-github.run_attempt",
		"a literal run attempt":                      "auth-pitr-drill-${{ github.run_id }}-github.run_attempt",
		"a literal run id":                           "auth-pitr-drill-github.run_id-${{ github.run_attempt }}",
		"both expressions in a comment-like suffix":  "auth-pitr-drill-fixed # ${{ github.run_id }} ${{ github.run_attempt }}",
	}
	for name, to := range plants {
		t.Run(name, func(t *testing.T) {
			wf := readAuthPitrDrillWorkflow(t)
			with := authPitrMap(authPitrStep(t, wf, "Upload the drill evidence")["with"])
			if with["name"] != authPitrUploadName {
				t.Fatalf("the upload name is not %q: the plant measures nothing", authPitrUploadName)
			}
			with["name"] = to
			expectViolation(t, authPitrDrillViolations(wf), "upload name")
		})
	}
}

func TestAuthPitrDrillUploadLockReason(t *testing.T) {
	t.Run("the lock row", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot(t), filepath.FromSlash(authPitrLockPath)))
		if err != nil {
			t.Fatalf("read %s: %v", authPitrLockPath, err)
		}
		expectNoViolations(t, authPitrLockReasonViolations(string(raw)))
	})
	row := func(reason string) string {
		return authPitrDrillWorkflow + "\tauth-pitr-drill\t#4 Upload the drill evidence\tdefault\tsha\tnone\t" + reason + "\n"
	}
	t.Run("a reason with always() only", func(t *testing.T) {
		expectViolation(t, authPitrLockReasonViolations(row("setup only: uses x; if: always(), the path is the artifact directory only")), "scan_complete")
	})
	t.Run("a reason with the whole predicate", func(t *testing.T) {
		expectNoViolations(t, authPitrLockReasonViolations(row("setup only: uses x; if: "+authPitrUploadIf+", the path is the artifact directory only")))
	})
	t.Run("no upload row", func(t *testing.T) {
		expectViolation(t, authPitrLockReasonViolations(""), "exactly one row")
	})
}
