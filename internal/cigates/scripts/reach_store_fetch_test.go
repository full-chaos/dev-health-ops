package scripts_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// CHAOS-15209: ci/reach_store_fetch.sh picks the reach store artifact of the nearest first-parent ancestor of a merge base.
// The tests run it in a throwaway git repo with a stub `gh` (GH_BIN): no network, no token. Every sha, repository and run id
// here is synthetic.

type reachRun struct {
	id       int
	sha      string
	download bool // whether `gh run download` of this run succeeds
}

// reachRepo makes a repo of n linear commits and returns its directory and the shas, oldest first.
func reachRepo(work string, n int) (string, []string, error) {
	dir := filepath.Join(work, "repo")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", nil, err
	}
	git := func(args ...string) (string, error) {
		cmd := exec.Command("git", append([]string{"-c", "maintenance.auto=false", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"}, args...)...)
		cmd.Dir = dir
		cmd.Env = inheritedEnv([]string{"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"}, "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_SYSTEM="+os.DevNull)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	if out, err := git("init", "-q", "-b", "main"); err != nil {
		return "", nil, fmt.Errorf("git init: %v %s", err, out)
	}
	var shas []string
	for i := 0; i < n; i++ {
		if out, err := git("commit", "-q", "--allow-empty", "-m", fmt.Sprintf("c%d", i)); err != nil {
			return "", nil, fmt.Errorf("git commit: %v %s", err, out)
		}
		sha, err := git("rev-parse", "HEAD")
		if err != nil {
			return "", nil, err
		}
		shas = append(shas, sha)
	}
	return dir, shas, nil
}

type reachOpts struct {
	runs      func(shas []string) []reachRun // shas are oldest first; the merge base is the last one
	apiFail   bool
	dropToken bool
	dropRepo  bool
	depth     string
}

// runReachFetch builds the repo, derives the runs from its shas, and runs the script with the merge base at the tip.
func runReachFetch(script, work string, o reachOpts) (cmdResult, []string, error) {
	dir, shas, err := reachRepo(work, 5)
	if err != nil {
		return cmdResult{}, nil, err
	}
	var runs []reachRun
	if o.runs != nil {
		runs = o.runs(shas)
	}
	// the stub prints the runs table for the list call and succeeds a download only for the ids marked downloadable.
	var tsv, okIDs strings.Builder
	for _, r := range runs {
		fmt.Fprintf(&tsv, "%d\t%s\n", r.id, r.sha)
		if r.download {
			fmt.Fprintf(&okIDs, "%d\n", r.id)
		}
	}
	tsvPath := filepath.Join(work, "runs.tsv")
	okPath := filepath.Join(work, "ok-ids")
	for p, c := range map[string]string{tsvPath: tsv.String(), okPath: okIDs.String()} {
		if err := os.WriteFile(p, []byte(c), 0o644); err != nil {
			return cmdResult{}, nil, err
		}
	}
	gh := filepath.Join(work, "fake-gh")
	body := "#!/usr/bin/env bash\nset -eu\n" +
		"case \"$1\" in\n" +
		"  api) if [ -n \"${STUB_API_FAIL:-}\" ]; then exit 1; fi; cat '" + tsvPath + "' ;;\n" +
		"  run) id=\"$3\"; grep -qx \"${id}\" '" + okPath + "' || exit 1\n" +
		"       while [ \"$#\" -gt 0 ]; do if [ \"$1\" = -D ]; then mkdir -p \"$2\"; : > \"$2/reach-${id}.tsv\"; fi; shift; done ;;\n" +
		"  *) exit 9 ;;\nesac\n"
	if err := os.WriteFile(gh, []byte(body), 0o755); err != nil {
		return cmdResult{}, nil, err
	}
	drop := []string{"GH_TOKEN", "GITHUB_REPOSITORY", "GH_BIN", "REACH_STORE_DEPTH", "STUB_API_FAIL"}
	extra := []string{"GH_BIN=" + gh}
	if !o.dropToken {
		extra = append(extra, "GH_TOKEN=synthetic-token")
	}
	if !o.dropRepo {
		extra = append(extra, "GITHUB_REPOSITORY=example-org/example-repo")
	}
	if o.depth != "" {
		extra = append(extra, "REACH_STORE_DEPTH="+o.depth)
	}
	if o.apiFail {
		extra = append(extra, "STUB_API_FAIL=1")
	}
	res := cmdSpec{dir: dir, env: inheritedEnv(drop, extra...)}.run("bash", script, shas[len(shas)-1], filepath.Join(work, "out"))
	return res, shas, nil
}

func reachWant(res cmdResult, code int, stdout, stderr string) error {
	if res.code != code || res.stdout != stdout || !strings.Contains(res.stderr, stderr) {
		return fmt.Errorf("exit %d stdout %q stderr %q, want exit %d stdout %q stderr containing %q", res.code, res.stdout, res.stderr, code, stdout, stderr)
	}
	return nil
}

// reachCase runs one scenario: want derives the expected stdout from the shas ("" for a failure).
func reachCase(name string, o reachOpts, code int, pick func(shas []string) (sha string, id int), stderr string) scenario {
	return scenario{name, func(s, w string) error {
		res, shas, err := runReachFetch(s, w, o)
		if err != nil {
			return err
		}
		stdout := ""
		if pick != nil {
			sha, id := pick(shas)
			stdout = fmt.Sprintf("reach-store %s %d\n", sha, id)
		}
		return reachWant(res, code, stdout, stderr)
	}}
}

func reachFetchScenarios() []scenario {
	stray := strings.Repeat("a", 40)
	return []scenario{
		reachCase("nearest_ancestor_with_a_run_wins", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}, {30, h[3], true}}
		}}, 0, func(h []string) (string, int) { return h[3], 30 }, ""),
		reachCase("a_run_on_the_merge_base_itself_wins", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}, {30, h[3], true}, {40, h[4], true}}
		}}, 0, func(h []string) (string, int) { return h[4], 40 }, ""),
		reachCase("a_run_off_the_first_parent_list_is_skipped", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{99, stray, true}, {10, h[1], true}}
		}}, 0, func(h []string) (string, int) { return h[1], 10 }, ""),
		reachCase("a_failed_download_falls_to_the_next_ancestor", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{30, h[3], false}, {10, h[1], true}}
		}}, 0, func(h []string) (string, int) { return h[1], 10 }, ""),
		reachCase("every_download_failing_is_a_miss", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{30, h[3], false}, {10, h[1], false}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("no_candidate_run_is_a_miss_exit_3", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{99, stray, true}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("an_api_error_is_a_miss_exit_3", reachOpts{apiFail: true}, 3, nil, "reach-store: miss ("),
		reachCase("depth_bounds_the_ancestors", reachOpts{depth: "2", runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("missing_token_is_refused", reachOpts{dropToken: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 2, nil, "GH_TOKEN is not set"),
		reachCase("missing_repository_is_refused", reachOpts{dropRepo: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 2, nil, "GITHUB_REPOSITORY is not set"),
	}
}

func TestReachStoreFetchScript(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("ci/reach_store_fetch.sh needs git")
	}
	script := scriptPath(t, "ci/reach_store_fetch.sh")
	scenarios := reachFetchScenarios()
	assertAllPass(t, script, scenarios)
	assertPlantsCaught(t, script, scenarios, []plant{
		p("the nearest ancestor is no longer first", `done <<<"${ancestors}"`, `done <<<"$(printf '%s\n' "${ancestors}" | tac)"`,
			"nearest_ancestor_with_a_run_wins", "want"),
		p("a run off the first-parent list is accepted", `[ "${run_sha}" = "${sha}" ] || continue`, `true`,
			"a_run_off_the_first_parent_list_is_skipped", "want"),
		p("a failed download is a miss at once", `    rm -rf "${tmp}"
  done <<<"${runs}"`, `    rm -rf "${tmp}"
    miss "download failed"
  done <<<"${runs}"`,
			"a_failed_download_falls_to_the_next_ancestor", "want"),
		p("a miss exits 1", `  exit 3
}`, `  exit 1
}`, "no_candidate_run_is_a_miss_exit_3", "want"),
		p("the depth is ignored", `-n "${depth}"`, `-n 20`, "depth_bounds_the_ancestors", "want"),
		p("GH_TOKEN not required", `if [ -z "${GH_TOKEN:-}" ]; then`, `if false; then`, "missing_token_is_refused", "want"),
		p("GITHUB_REPOSITORY not required", `if [ -z "${GITHUB_REPOSITORY:-}" ]; then`, `if false; then`, "missing_repository_is_refused", "want"),
	})
}
