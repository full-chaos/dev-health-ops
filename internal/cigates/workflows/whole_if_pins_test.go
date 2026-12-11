package workflows_test

import (
	"strings"
	"testing"
)

func plantAuthPitrUpload(t *testing.T, wf yamlMap) []string {
	t.Helper()
	var uploads []map[string]any
	for _, raw := range authPitrSteps(wf) {
		if st := authPitrMap(raw); strings.HasPrefix(asString(st["uses"]), "actions/upload-artifact") {
			uploads = append(uploads, st)
		}
	}
	if len(uploads) != 1 {
		t.Fatalf("planted defect did not land: want exactly one actions/upload-artifact step, found %d", len(uploads))
	}
	uploads[0]["if"] = "steps.drill.outputs.scan_complete == 'true' && always()"
	return authPitrDrillViolations(wf)
}

// An upload-artifact sub-action (merge) in the job is not the upload step: the plant and the guard agree on one.
func TestWholeIfPinsUploadMatcherSkipsSubpathAction(t *testing.T) {
	wf := readAuthPitrDrillWorkflow(t)
	job := authPitrMap(authPitrMap(wf["jobs"])["auth-pitr-drill"])
	job["steps"] = append(authPitrSteps(wf), yamlMap{"name": "Merge", "uses": "actions/upload-artifact/merge@" + strings.Repeat("a", 40)})
	expectNoViolations(t, plantAuthPitrUpload(t, wf))
	expectNoViolations(t, authPitrDrillViolations(wf))
}

// CHAOS-15249: a guard reads an if: as terms and operators, not as text. Each case rewrites one pinned if in the real
// workflow as reordered terms or a ${{ }} wrapper; the guard for it must still report nothing.
func TestWholeIfPinsReadTermsNotText(t *testing.T) {
	root := repoRoot(t)
	const authSvc = ".github/workflows/go-auth-service.yml"
	const goYml = ".github/workflows/go.yml"
	const gq = ".github/workflows/go-quality.yml"
	const codeql = ".github/workflows/" + codeqlWf
	const hosted = reachStoreHostedIf
	cases := []struct {
		name string
		run  func(t *testing.T) []string
	}{
		{"auth leg timings", func(t *testing.T) []string {
			m := mutation{
				authSvc,
				"        if: always() && github.event_name != 'pull_request'\n",
				allMarker + "        if: github.event_name != 'pull_request' && always()\n",
			}
			return authLegTimingsViolations(t, plantTree(t, root, []string{authSvc}, m))
		}},
		{"integration leg timings", func(t *testing.T) []string {
			m := mutation{
				goYml,
				"        if: always() && matrix.target == 'packages'\n",
				allMarker + "        if: ${{ matrix.target == 'packages' && always() }}\n",
			}
			return integrationLegTimingsViolations(t, plantTree(t, root, []string{goYml}, m))
		}},
		{"race json upload", func(t *testing.T) []string {
			m := mutation{
				gq,
				"if: always() && steps.relevance.outputs.relevant == 'true' && startsWith(matrix.name, 'race-')\n",
				"if: ${{ startsWith(matrix.name, 'race-') && always() && steps.relevance.outputs.relevant == 'true' }}\n",
			}
			return raceJSONArtifactViolations(t, plantTree(t, root, []string{gq, "ci/check_go.sh"}, m))
		}},
		{"auth corpus queue job", func(t *testing.T) []string {
			m := mutation{
				corpusQueueWorkflow,
				"    if: " + corpusQueueIf + "\n",
				"    if: needs.auth-changes.outputs.corpus == 'true' && (github.event_name == 'pull_request' || github.event_name == 'merge_group')\n",
			}
			return authCorpusQueueViolations(t, plantTree(t, root, corpusQueueFiles, m))
		}},
		{"cancel stacked children job", func(t *testing.T) []string {
			m := mutation{cancelGoYml, "    if: " + cancelIf + "\n", "    if: github.event_name == 'merge_group' && failure()\n"}
			tree := plantTree(t, root, []string{cancelGoYml}, m)
			return cancelJobDefects(loadWf(t, tree, "go.yml"))
		}},
		{"codeql refresh", func(t *testing.T) []string {
			target := mutation{
				codeql,
				"    if: github.event_name == 'workflow_dispatch' && inputs.pr != ''\n",
				"    if: inputs.pr != '' && github.event_name == 'workflow_dispatch'\n",
			}
			moved := mutation{
				codeql,
				"        if: needs.refresh-target.outputs.sha != ''\n",
				"        if: ${{ needs.refresh-target.outputs.sha != '' }}\n",
			}
			return codeqlRefreshDefects(t, plantTree(t, root, []string{codeql}, target, moved))
		}},
		{"auth pitr drill upload", func(t *testing.T) []string {
			return plantAuthPitrUpload(t, readAuthPitrDrillWorkflow(t))
		}},
		{"auth pitr drill upload, another equivalent spelling", func(t *testing.T) []string {
			wf := readAuthPitrDrillWorkflow(t)
			for _, raw := range authPitrSteps(wf) {
				if st := authPitrMap(raw); strings.HasPrefix(asString(st["uses"]), "actions/upload-artifact") {
					st["if"] = "(steps.drill.outputs.scan_complete == 'true') && always()"
				}
			}
			if v := authPitrDrillViolations(wf); len(v) != 0 {
				t.Fatalf("the guard refuses the respelled upload if: %v", v)
			}
			return plantAuthPitrUpload(t, wf)
		}},
		{"reach store fetch", func(t *testing.T) []string {
			fetch := mutation{
				gq,
				"        id: reach-store\n        if: " + hosted,
				"        id: reach-store\n        if: ${{ matrix.name == 'plan-reads' && runner.environment == 'github-hosted' && steps.relevance.outputs.relevant == 'true' }}",
			}
			return reachStoreViolations(t, plantTree(t, root, []string{gq}, fetch))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			expectNoViolations(t, c.run(t))
		})
	}
}
