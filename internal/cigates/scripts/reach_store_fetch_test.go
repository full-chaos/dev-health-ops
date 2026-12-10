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
	tmpNotDir bool // TMPDIR names a regular file, so no staging directory can be made under it
	outClash  bool // OUT_DIR already holds a directory named like the file the download of run 10 writes
	ignoreSha bool // the API ignores the head_sha filter and answers with its first page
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
	// The stub logs each list call's URL, answers it like the API (the runs of the head_sha the URL names, else the first
	// page of 100 runs), and succeeds a download only for the ids marked downloadable.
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
	calls := filepath.Join(work, "calls")
	body := "#!/usr/bin/env bash\nset -eu\n" +
		"case \"$1\" in\n" +
		"  api) if [ -n \"${STUB_API_FAIL:-}\" ]; then exit 1; fi; printf '%s\\n' \"$2\" >> '" + calls + "'\n" +
		"       sha=\"$(printf '%s' \"$2\" | sed -n 's/.*[?&]head_sha=\\([0-9a-f]*\\).*/\\1/p')\"\n" +
		"       if [ -n \"${STUB_IGNORE_SHA:-}\" ]; then sha=''; fi\n" +
		"       if [ -n \"${sha}\" ]; then awk -F'\\t' -v s=\"${sha}\" '$2 == s' '" + tsvPath + "' | head -n 100; else head -n 100 '" + tsvPath + "'; fi ;;\n" +
		"  run) id=\"$3\"; grep -qx \"${id}\" '" + okPath + "' || exit 1\n" +
		"       while [ \"$#\" -gt 0 ]; do if [ \"$1\" = -D ]; then mkdir -p \"$2\"; : > \"$2/reach-${id}.tsv\"; fi; shift; done ;;\n" +
		"  *) exit 9 ;;\nesac\n"
	if err := os.WriteFile(gh, []byte(body), 0o755); err != nil {
		return cmdResult{}, nil, err
	}
	drop := []string{"GH_TOKEN", "GITHUB_REPOSITORY", "GH_BIN", "REACH_STORE_DEPTH", "STUB_API_FAIL", "STUB_IGNORE_SHA", "TMPDIR"}
	extra := []string{"GH_BIN=" + gh}
	// Staging directories go under the test's own directory, so a plant that stops the script leaves nothing behind.
	tmpDir := filepath.Join(work, "tmp")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return cmdResult{}, nil, err
	}
	if o.tmpNotDir {
		tmpDir = filepath.Join(work, "not-a-dir")
		if err := os.WriteFile(tmpDir, nil, 0o644); err != nil {
			return cmdResult{}, nil, err
		}
	}
	extra = append(extra, "TMPDIR="+tmpDir)
	if o.outClash {
		if err := os.MkdirAll(filepath.Join(work, "out", "reach-10.tsv", "x"), 0o755); err != nil {
			return cmdResult{}, nil, err
		}
	}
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
	if o.ignoreSha {
		extra = append(extra, "STUB_IGNORE_SHA=1")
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
			if err := reachWant(res, code, stdout, stderr); err != nil {
				return err
			}
			// A hit copies the downloaded store into OUT_DIR: the stub's download writes reach-<run id>.tsv.
			if fi, err := os.Stat(filepath.Join(w, "out", fmt.Sprintf("reach-%d.tsv", id))); err != nil || !fi.Mode().IsRegular() {
				return fmt.Errorf("OUT_DIR holds no reach-%d.tsv (%v), want the downloaded store", id, err)
			}
			return nil
		}
		return reachWant(res, code, stdout, stderr)
	}}
}

// reachPageCase: 150 newer runs of other commits fill the first page of the run list; the run of an ancestor is still
// found, because each request names one ancestor sha, nearest first, and stops at the hit.
func reachPageCase() scenario {
	return scenario{"a_full_page_of_newer_runs_does_not_hide_the_ancestor", func(s, w string) error {
		res, shas, err := runReachFetch(s, w, reachOpts{runs: func(h []string) []reachRun {
			var runs []reachRun
			for i := 0; i < 150; i++ {
				id := 1000 + i
				runs = append(runs, reachRun{id, fmt.Sprintf("%040x", id), true})
			}
			return append(runs, reachRun{10, h[1], true})
		}})
		if err != nil {
			return err
		}
		if err := reachWant(res, 0, fmt.Sprintf("reach-store %s 10\n", shas[1]), ""); err != nil {
			return err
		}
		b, err := os.ReadFile(filepath.Join(w, "calls"))
		if err != nil {
			return err
		}
		got := strings.Split(strings.TrimSpace(string(b)), "\n")
		want := []string{shas[4], shas[3], shas[2], shas[1]}
		if len(got) != len(want) {
			return fmt.Errorf("list calls %q, want one per ancestor sha %v", got, want)
		}
		for i, u := range got {
			for _, part := range []string{"branch=main", "event=push", "status=success", "head_sha=" + want[i]} {
				if !strings.Contains(u, part) {
					return fmt.Errorf("list call %d %q, want it to hold %q", i+1, u, part)
				}
			}
		}
		return nil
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
		reachCase("a_run_off_the_first_parent_list_is_skipped", reachOpts{ignoreSha: true, runs: func(h []string) []reachRun {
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
		reachCase("an_all_zero_depth_is_refused", reachOpts{depth: "00", runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], true}}
		}}, 2, nil, "REACH_STORE_DEPTH must be a positive integer"),
		reachCase("no_staging_directory_is_a_miss_exit_3", reachOpts{tmpNotDir: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("an_out_dir_that_cannot_take_the_store_is_a_miss_exit_3", reachOpts{outClash: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 3, nil, "reach-store: miss ("),
		reachPageCase(),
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
		p("a failed download is a miss at once", `    rm -rf "${tmp}" 2>/dev/null || true
  done <<<"${runs}"`, `    rm -rf "${tmp}" 2>/dev/null || true
    miss "download failed"
  done <<<"${runs}"`,
			"a_failed_download_falls_to_the_next_ancestor", "want"),
		p("a miss exits 1", `  exit 3
}`, `  exit 1
}`, "no_candidate_run_is_a_miss_exit_3", "want"),
		p("the depth is ignored", `-n "${depth}"`, `-n 20`, "depth_bounds_the_ancestors", "want"),
		p("GH_TOKEN not required", `if [ -z "${GH_TOKEN:-}" ]; then`, `if false; then`, "missing_token_is_refused", "want"),
		p("GITHUB_REPOSITORY not required", `if [ -z "${GITHUB_REPOSITORY:-}" ]; then`, `if false; then`, "missing_repository_is_refused", "want"),
		p("the list call names no head_sha", `&head_sha=${sha}`, ``, "a_full_page_of_newer_runs_does_not_hide_the_ancestor", "want"),
		p("an all-zero depth is accepted", "  *[1-9]*) depth_ok=true ;;\n  *) depth_ok=false ;;", "  *) depth_ok=true ;;", "an_all_zero_depth_is_refused", "want"),
		p("no staging directory stops the script", ` 2>/dev/null)" || miss "no staging directory under ${TMPDIR:-/tmp}"`, `)"`,
			"no_staging_directory_is_a_miss_exit_3", "want"),
		p("a failed copy stops the script", `if ! mkdir -p "${out_dir}" 2>/dev/null || ! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null; then`,
			`mkdir -p "${out_dir}"; cp -R "${tmp}/." "${out_dir}/"; if false; then`, "an_out_dir_that_cannot_take_the_store_is_a_miss_exit_3", "want"),
		p("the store is not copied", `! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null`, `! true`, "nearest_ancestor_with_a_run_wins", "want the downloaded store"),
	})
}
