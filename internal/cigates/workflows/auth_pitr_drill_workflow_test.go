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
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(text, p.from) {
				t.Fatalf("%s: the anchor is not in the workflow", name)
			}
			expectViolation(t, authPitrDrillViolations(t, strings.Replace(text, p.from, p.to, 1)), p.want)
		})
	}
	t.Run("an upload before the drill", func(t *testing.T) {
		drillName := "      - name: Run the auth PITR drill\n"
		uploadName := "      - name: Upload the drill evidence\n"
		insertAfter := func(s, line, add string) string { return strings.Replace(s, line, line+add, 1) }
		insertBefore := func(s, line, add string) string { return strings.Replace(s, line, add+line, 1) }
		variants := []struct {
			name  string
			edit  func(string) string
			noEOL bool
		}{
			{"as written", func(s string) string { return s }, false},
			{"a comment at step indent after the drill name", func(s string) string { return insertAfter(s, drillName, "      # Run the fenced drill.\n") }, false},
			{"a comment at key indent after the drill name", func(s string) string { return insertAfter(s, drillName, "        # Run the fenced drill.\n") }, false},
			{"no final newline", func(s string) string { return authPitrTrimEOL(s) }, true},
			{"no final newline after a trailing blank line", func(s string) string { return authPitrTrimEOL(s + "\n") }, true},
			{"no final newline after a final CRLF", func(s string) string { return authPitrTrimEOL(strings.TrimSuffix(s, "\n") + "\r\n") }, true},
			{"a commented drill name before the drill step", func(s string) string { return insertBefore(s, drillName, "      #"+drillName) }, false},
			{"a commented upload name before the upload step", func(s string) string { return insertBefore(s, uploadName, "      #"+uploadName) }, false},
		}
		for _, v := range variants {
			t.Run(v.name, func(t *testing.T) {
				src := v.edit(text)
				if v.noEOL && strings.TrimRight(src, "\r\n") != src {
					t.Fatalf("%s: the edited workflow still ends in a line end", v.name)
				}
				if v.name != "as written" && src == text {
					t.Fatalf("%s: the edit does not change the workflow", v.name)
				}
				expectNoViolations(t, authPitrDrillViolations(t, src))
				if !strings.HasSuffix(src, "\n") {
					src += "\n"
				}
				drillAt, uploadAt := authPitrLineAt(src, drillName), authPitrLineAt(src, uploadName)
				if drillAt < 0 || uploadAt < drillAt {
					t.Fatal("the drill step and then the upload step are not each one line of the workflow, in that order")
				}
				drillEnd, uploadEnd := authPitrStepEnd(src, drillAt), authPitrStepEnd(src, uploadAt)
				if drillEnd > uploadAt {
					t.Fatal("the drill step does not end before the upload step")
				}
				swapped := src[:drillAt] + src[uploadAt:uploadEnd] + src[drillEnd:uploadAt] + src[drillAt:drillEnd] + src[uploadEnd:]
				if got := authPitrDrillViolations(t, swapped); len(got) != 1 || !strings.Contains(got[0], "after the drill step") {
					t.Fatalf("want exactly the violation \"after the drill step\", got:\n%s", strings.Join(got, "\n"))
				}
			})
		}
	})
}

// authPitrTrimEOL removes every line end (LF, CRLF, repeated) at the end of the text.
// CHAOS-14980: the upload name guard matched with strings.Contains, so the literal words "github.run_id" and
// "github.run_attempt" passed in place of the expressions.
func TestAuthPitrDrillUploadNameExact(t *testing.T) {
	text := readAuthPitrDrillWorkflow(t)
	const want = "auth-pitr-drill-${{ github.run_id }}-${{ github.run_attempt }}"
	plants := map[string]string{
		"literal words in place of both expressions": "auth-pitr-drill-github.run_id-github.run_attempt",
		"a literal run attempt":                      "auth-pitr-drill-${{ github.run_id }}-github.run_attempt",
		"a literal run id":                           "auth-pitr-drill-github.run_id-${{ github.run_attempt }}",
		"both expressions in a comment-like suffix":  "auth-pitr-drill-fixed # ${{ github.run_id }} ${{ github.run_attempt }}",
	}
	for name, to := range plants {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(text, want) {
				t.Fatalf("the anchor is not in the workflow")
			}
			expectViolation(t, authPitrDrillViolations(t, strings.Replace(text, want, to, 1)), "upload name")
		})
	}
}

func authPitrTrimEOL(s string) string { return strings.TrimRight(s, "\r\n") }

// authPitrLineAt is the offset of the one line of text that is exactly line (a step header at its indent, never text inside a
// comment or a scalar), or -1 when no line or more than one is.
func authPitrLineAt(text, line string) int {
	if strings.Count("\n"+text, "\n"+line) != 1 {
		return -1
	}
	return strings.Index("\n"+text, "\n"+line)
}

// authPitrStepEnd is the end of the step that starts at start: the next non-blank, non-comment line indented no deeper than
// the step's "- " line (the next step, or a key after the steps list), or the end of the text.
func authPitrStepEnd(text string, start int) int {
	indent := len(text[start:]) - len(strings.TrimLeft(text[start:], " "))
	i := strings.IndexByte(text[start:], '\n')
	if i < 0 {
		return len(text)
	}
	for at := start + i + 1; at < len(text); {
		line, _, _ := strings.Cut(text[at:], "\n")
		if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "#") && len(line)-len(strings.TrimLeft(line, " ")) <= indent {
			return at
		}
		at += len(line) + 1
	}
	return len(text)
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
