package scripts_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-15209: ci/shard_weights_fetch.sh copies the shard-weights artifact of the nearest first-parent ancestor of a sha
// that has one. It runs in a throwaway git repo (reachRepo) with a stub gh (GH_BIN): no network, no token. Every sha,
// repository and run id here is synthetic.

// weightsOpts shapes one scenario. CHAOS-15209 review r2: broken names runs whose artifact is listed and unexpired but
// fails to download; artFail makes every artifact list call fail.
type weightsOpts struct {
	runs      func(shas []string) []reachRun // oldest first; the start sha is the last one
	apiFail   bool
	dropToken bool
	dropRepo  bool
	depth     string
	ignoreSha bool // the API ignores the head_sha filter and answers with every run
	outClash  bool // OUT_DIR already holds a directory named like the file the download of run 30 writes
	args      []string
	broken    []int
	artFail   bool
}

// weightsStub is the stand-in gh. api answers a run list of the head_sha it names (every run when STUB_IGNORE_SHA is set)
// and refuses (exit 9) another endpoint, repository, query field or a field given twice. It answers a run's artifact list
// (query name=shard-weights and the exact unexpired-artifact filter only) with one artifact id for a downloadable or a
// broken run and nothing for any other run; run download writes the weights of a downloadable run, fails for every
// other run and refuses another artifact name.
const weightsStub = `#!/usr/bin/env bash
set -eu
case "$1" in
  api)
    if [ -n "${STUB_API_FAIL:-}" ]; then exit 1; fi
    printf '%s\n' "$2" >> @CALLS@
    path="${2%%\?*}"
    query="${2#*\?}"
    case "${path}" in
      repos/example-org/example-repo/actions/runs/*/artifacts)
        if [ -n "${STUB_ARTIFACTS_FAIL:-}" ]; then exit 1; fi
        run="${path#repos/example-org/example-repo/actions/runs/}"
        run="${run%/artifacts}"
        if [ "${query}" != name=shard-weights ] || [ "$3" != --jq ] || [ "$4" != '.artifacts[] | select(.expired == false) | .id' ]; then
          echo "stub: artifacts ${query} $3 $4" >&2
          exit 9
        fi
        if grep -qx "${run}" @OK@ || grep -qx "${run}" @BROKEN@; then printf '7%s\n' "${run}"; fi
        exit 0
        ;;
    esac
    if [ "${path}" != repos/example-org/example-repo/actions/workflows/go-quality.yml/runs ]; then echo "stub: endpoint ${path}" >&2; exit 9; fi
    branch='' event='' sha='' per='' seen=' '
    IFS='&' read -r -a fields <<<"${query}"
    for f in "${fields[@]}"; do
      k="${f%%=*}"
      v="${f#*=}"
      case "${seen}" in *" ${k} "*) echo "stub: query field ${k} twice" >&2; exit 9 ;; esac
      seen="${seen}${k} "
      case "${k}" in
        branch) branch="${v}" ;;
        event) event="${v}" ;;
        head_sha) sha="${v}" ;;
        per_page) per="${v}" ;;
        *) echo "stub: query field ${k}" >&2; exit 9 ;;
      esac
    done
    if [ "${branch}" != main ] || [ "${event}" != push ] || [ "${per}" != 100 ] || [ -z "${sha}" ]; then echo "stub: query ${query}" >&2; exit 9; fi
    if [ -n "${STUB_IGNORE_SHA:-}" ]; then cat @RUNS@; else awk -F'\t' -v s="${sha}" '$2 == s' @RUNS@; fi
    ;;
  run)
    if [ "$2" != download ] || [ "$4" != -R ] || [ "$5" != example-org/example-repo ] || [ "$6" != -n ] || [ "$7" != shard-weights ] || [ "$8" != -D ]; then
      echo "stub: download $*" >&2
      exit 9
    fi
    grep -qx "$3" @OK@ || exit 1
    mkdir -p "$9/v1"
    printf 'run %s\n' "$3" > "$9/v1/weights-$3.tsv"
    ;;
  *) exit 9 ;;
esac
`

func runWeightsFetch(script, work string, o weightsOpts) (cmdResult, []string, error) {
	dir, shas, err := reachRepo(work, 5)
	if err != nil {
		return cmdResult{}, nil, err
	}
	var runs []reachRun
	if o.runs != nil {
		runs = o.runs(shas)
	}
	var tsv, okIDs strings.Builder
	for _, r := range runs {
		fmt.Fprintf(&tsv, "%d\t%s\n", r.id, r.sha)
		if r.download {
			fmt.Fprintf(&okIDs, "%d\n", r.id)
		}
	}
	var brokenIDs strings.Builder
	for _, id := range o.broken {
		fmt.Fprintf(&brokenIDs, "%d\n", id)
	}
	tsvPath := filepath.Join(work, "runs.tsv")
	okPath := filepath.Join(work, "ok-ids")
	brokenPath := filepath.Join(work, "broken-ids")
	for p, c := range map[string]string{tsvPath: tsv.String(), okPath: okIDs.String(), brokenPath: brokenIDs.String()} {
		if err := os.WriteFile(p, []byte(c), 0o644); err != nil {
			return cmdResult{}, nil, err
		}
	}
	gh := filepath.Join(work, "fake-gh")
	quote := func(p string) string { return "'" + p + "'" }
	body := strings.NewReplacer("@CALLS@", quote(filepath.Join(work, "calls")), "@RUNS@", quote(tsvPath), "@OK@", quote(okPath), "@BROKEN@", quote(brokenPath)).Replace(weightsStub)
	if err := os.WriteFile(gh, []byte(body), 0o755); err != nil {
		return cmdResult{}, nil, err
	}
	tmpDir := filepath.Join(work, "tmp")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return cmdResult{}, nil, err
	}
	if o.outClash {
		if err := os.MkdirAll(filepath.Join(work, "out", "v1", "weights-30.tsv", "x"), 0o755); err != nil {
			return cmdResult{}, nil, err
		}
	}
	drop := []string{"GH_TOKEN", "GITHUB_REPOSITORY", "GH_BIN", "SHARD_WEIGHTS_DEPTH", "STUB_API_FAIL", "STUB_IGNORE_SHA", "STUB_ARTIFACTS_FAIL", "TMPDIR"}
	extra := []string{"GH_BIN=" + gh, "TMPDIR=" + tmpDir}
	if !o.dropToken {
		extra = append(extra, "GH_TOKEN=synthetic-token")
	}
	if !o.dropRepo {
		extra = append(extra, "GITHUB_REPOSITORY=example-org/example-repo")
	}
	if o.depth != "" {
		extra = append(extra, "SHARD_WEIGHTS_DEPTH="+o.depth)
	}
	if o.apiFail {
		extra = append(extra, "STUB_API_FAIL=1")
	}
	if o.ignoreSha {
		extra = append(extra, "STUB_IGNORE_SHA=1")
	}
	if o.artFail {
		extra = append(extra, "STUB_ARTIFACTS_FAIL=1")
	}
	args := o.args
	if args == nil {
		args = []string{shas[len(shas)-1], filepath.Join(work, "out")}
	}
	res := cmdSpec{dir: dir, env: inheritedEnv(drop, extra...)}.run("bash", append([]string{script}, args...)...)
	return res, shas, nil
}

// weightsCase runs one scenario: pick names the sha index and run id of a hit (nil: no hit, stdout empty).
func weightsCase(name string, o weightsOpts, code int, pick func() (int, int), stderr string) scenario {
	return scenario{name, func(s, w string) error {
		res, shas, err := runWeightsFetch(s, w, o)
		if err != nil {
			return err
		}
		stdout := ""
		if pick != nil {
			i, id := pick()
			stdout = fmt.Sprintf("shard-weights %s %d\n", shas[i], id)
		}
		if res.code != code || res.stdout != stdout || !strings.Contains(res.stderr, stderr) {
			return fmt.Errorf("exit %d stdout %q stderr %q, want exit %d stdout %q stderr containing %q", res.code, res.stdout, res.stderr, code, stdout, stderr)
		}
		if pick != nil {
			_, id := pick()
			if b, err := os.ReadFile(filepath.Join(w, "out", "v1", fmt.Sprintf("weights-%d.tsv", id))); err != nil || string(b) != fmt.Sprintf("run %d\n", id) {
				return fmt.Errorf("OUT_DIR holds %q (%v), want the weights of run %d", b, err, id)
			}
		}
		return nil
	}}
}

func weightsFetchScenarios() []scenario {
	hit := func(i, id int) func() (int, int) { return func() (int, int) { return i, id } }
	return []scenario{
		weightsCase("nearest_ancestor_with_a_run_wins", weightsOpts{runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}, {30, h[3], true}}
		}}, 0, hit(3, 30), ""),
		weightsCase("a_run_without_the_artifact_falls_to_the_next_run_then_the_next_ancestor", weightsOpts{runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], false}, {41, h[4], false}, {30, h[3], true}}
		}}, 0, hit(3, 30), ""),
		weightsCase("a_run_off_the_first_parent_list_is_skipped", weightsOpts{ignoreSha: true, runs: func(h []string) []reachRun {
			return []reachRun{{99, fmt.Sprintf("%040x", 99), true}, {30, h[3], true}}
		}}, 0, hit(3, 30), ""),
		weightsCase("no_candidate_run_is_a_miss_exit_3", weightsOpts{}, 3, nil, "shard-weights: miss (no run of the first-parent ancestors)"),
		weightsCase("no_run_with_the_artifact_is_a_miss_exit_3", weightsOpts{runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], false}}
		}}, 3, nil, "shard-weights: miss (no shard-weights artifact on 1 candidate run(s))"),
		// CHAOS-15209 review r2: an artifact that is listed and unexpired but fails to download, or an artifact list call
		// that fails, is an error (exit 4), not a miss: a miss would start a new table and restart the history.
		weightsCase("a_listed_artifact_that_fails_to_download_is_an_error_exit_4", weightsOpts{broken: []int{40}, runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], false}, {30, h[3], true}}
		}}, 4, nil, "shard-weights: error (the listed shard-weights artifact of run 40 could not be downloaded)"),
		weightsCase("an_artifact_list_failure_is_an_error_exit_4", weightsOpts{artFail: true, runs: func(h []string) []reachRun {
			return []reachRun{{30, h[3], true}}
		}}, 4, nil, "shard-weights: error (the artifact list of run 30 could not be read)"),
		weightsCase("depth_bounds_the_ancestors", weightsOpts{depth: "2", runs: func(h []string) []reachRun {
			return []reachRun{{20, h[2], true}}
		}}, 3, nil, "shard-weights: miss ("),
		// CHAOS-15209 review r1: an error is not a miss. A failed list call, or a copy that may leave part of a table in
		// OUT_DIR, exits 4, so the caller neither reads OUT_DIR nor uploads a table that restarts the history.
		weightsCase("an_api_failure_is_an_error_exit_4", weightsOpts{apiFail: true}, 4, nil, "shard-weights: error (the run list of"),
		weightsCase("an_out_dir_that_cannot_take_the_weights_is_an_error_exit_4", weightsOpts{outClash: true, runs: func(h []string) []reachRun {
			return []reachRun{{30, h[3], true}}
		}}, 4, nil, "shard-weights: error (the weights of run 30 could not be copied"),
		weightsCase("missing_token_is_refused", weightsOpts{dropToken: true}, 2, nil, "GH_TOKEN is not set"),
		weightsCase("missing_repository_is_refused", weightsOpts{dropRepo: true}, 2, nil, "GITHUB_REPOSITORY is not set"),
		weightsCase("a_zero_depth_is_refused", weightsOpts{depth: "00"}, 2, nil, "SHARD_WEIGHTS_DEPTH must be a positive integer"),
		weightsCase("one_argument_is_a_usage_error", weightsOpts{args: []string{"HEAD"}}, 2, nil, "usage: shard_weights_fetch.sh SHA OUT_DIR"),
	}
}

func TestShardWeightsFetchScript(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("ci/shard_weights_fetch.sh needs git")
	}
	script := scriptPath(t, "ci/shard_weights_fetch.sh")
	scenarios := weightsFetchScenarios()
	assertAllPass(t, script, scenarios)
	assertPlantsCaught(t, script, scenarios, []plant{
		p("the nearest ancestor is no longer first", `done <<<"${ancestors}"`, `done <<<"$(printf '%s\n' "${ancestors}" | tac)"`,
			"nearest_ancestor_with_a_run_wins", "want"),
		p("a run off the first-parent list is accepted", `[ "${run_sha}" = "${sha}" ] || continue`, `true`,
			"a_run_off_the_first_parent_list_is_skipped", "want"),
		p("a run without the artifact is a miss at once", `[ -n "${listed}" ] || continue`, `[ -n "${listed}" ] || miss "no artifact"`,
			"a_run_without_the_artifact_falls_to_the_next_run_then_the_next_ancestor", "want"),
		p("a listed artifact that fails to download moves on", `fail "the listed shard-weights artifact of run ${run_id} could not be downloaded"`, `continue`,
			"a_listed_artifact_that_fails_to_download_is_an_error_exit_4", "want"),
		p("the artifact list keeps expired artifacts", `select(.expired == false) | `, ``, "nearest_ancestor_with_a_run_wins", "want"),
		p("an artifact list failure is skipped", `2>/dev/null)" || fail "the artifact list of run ${run_id} could not be read"`, `2>/dev/null)" || continue`,
			"an_artifact_list_failure_is_an_error_exit_4", "want"),
		p("a miss exits 1", "  exit 3\n}", "  exit 1\n}", "no_candidate_run_is_a_miss_exit_3", "want"),
		p("the depth is ignored", `-n "${depth}"`, `-n 20`, "depth_bounds_the_ancestors", "want"),
		p("a zero depth is accepted", "  *[1-9]*) depth_ok=1 ;;\n  *) depth_ok=0 ;;", "  *) depth_ok=1 ;;", "a_zero_depth_is_refused", "want"),
		p("GH_TOKEN not required", `if [ -z "${GH_TOKEN:-}" ]; then`, `if false; then`, "missing_token_is_refused", "want"),
		p("GITHUB_REPOSITORY not required", `if [ -z "${GITHUB_REPOSITORY:-}" ]; then`, `if false; then`, "missing_repository_is_refused", "want"),
		p("only successful runs are listed", `event=push&head_sha`, `event=push&status=success&head_sha`, "nearest_ancestor_with_a_run_wins", "want"),
		p("the download asks for another artifact", `-n shard-weights -D`, `-n reach-store -D`, "nearest_ancestor_with_a_run_wins", "want"),
		p("a failed copy is a hit", `if ! mkdir -p "${out_dir}" 2>/dev/null || ! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null; then`,
			`mkdir -p "${out_dir}" || true; cp -R "${tmp}/." "${out_dir}/" 2>/dev/null || true; if false; then`, "an_out_dir_that_cannot_take_the_weights_is_an_error_exit_4", "want"),
		p("an api failure is a red exit", `2>/dev/null)" || fail "the run list of ${sha} could not be read"`, `)"`, "an_api_failure_is_an_error_exit_4", "want"),
		p("an api failure is a miss", `2>/dev/null)" || fail "the run list of ${sha} could not be read"`, `2>/dev/null)" || miss "the run list of ${sha} could not be read"`, "an_api_failure_is_an_error_exit_4", "want"),
		p("an error exits 3", "  exit 4\n}", "  exit 3\n}", "an_out_dir_that_cannot_take_the_weights_is_an_error_exit_4", "want"),
	})
}
