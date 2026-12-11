package scripts_test

import (
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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
	runs       func(shas []string) []reachRun // shas are oldest first; the merge base is the last one
	apiFail    bool
	dropToken  bool
	dropRepo   bool
	depth      string
	depthEmpty bool   // REACH_STORE_DEPTH is set to the empty string
	tmpNotDir  bool   // TMPDIR names a regular file, so no staging directory can be made under it
	outClash   bool   // OUT_DIR already holds a directory named like the file the download of run 10 writes
	ignoreSha  bool   // the API ignores the head_sha filter and answers with its pages of every run
	outArg     string // OUT_DIR as given, relative to the repo (default: an absolute out directory)
	tmpArg     string // TMPDIR as given, relative to the repo; the directory is made first
}

// reachStub is the stand-in gh. api answers a run list like the API: the runs of the head_sha the query names (all runs
// when STUB_IGNORE_SHA is set), of every status (CHAOS-15343: a red, cancelled or still running run is listed too; the
// artifact is the proof), cut to the page that per_page and page select; run download writes the store of a downloadable
// run. It refuses (exit 9) any other endpoint, repository, query field (a status field too) or artifact name, and a query
// field given twice, so the request the script sends is pinned field by field. Each list call's URL is logged.
const reachStub = `#!/usr/bin/env bash
set -eu
case "$1" in
  api)
    if [ -n "${STUB_API_FAIL:-}" ]; then exit 1; fi
    printf '%s\n' "$2" >> @CALLS@
    path="${2%%\?*}"
    query="${2#*\?}"
    if [ "${path}" != repos/example-org/example-repo/actions/workflows/go-quality.yml/runs ]; then echo "stub: endpoint ${path}" >&2; exit 9; fi
    branch='' event='' sha='' per='' page=1 seen=' '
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
        page) page="${v}" ;;
        *) echo "stub: query field ${k}" >&2; exit 9 ;;
      esac
    done
    if [ "${branch}" != main ] || [ "${event}" != push ] || [ -z "${per}" ]; then echo "stub: query ${query}" >&2; exit 9; fi
    if [ -n "${STUB_IGNORE_SHA:-}" ]; then sha=''; fi
    first=$(( (page - 1) * per + 1 ))
    last=$(( page * per ))
    if [ -n "${sha}" ]; then awk -F'\t' -v s="${sha}" '$2 == s' @RUNS@; else cat @RUNS@; fi | sed -n "${first},${last}p"
    ;;
  run)
    if [ "$2" != download ] || [ "$4" != -R ] || [ "$5" != example-org/example-repo ] || [ "$6" != -n ] || [ "$7" != reach-store ] || [ "$8" != -D ]; then
      echo "stub: download $*" >&2
      exit 9
    fi
    grep -qx "$3" @OK@ || exit 1
    mkdir -p "$9"
    : > "$9/reach-$3.tsv"
    ;;
  *) exit 9 ;;
esac
`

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
	quote := func(p string) string { return "'" + p + "'" }
	body := strings.NewReplacer("@CALLS@", quote(filepath.Join(work, "calls")), "@RUNS@", quote(tsvPath), "@OK@", quote(okPath)).Replace(reachStub)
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
	switch {
	case o.tmpNotDir:
		tmpDir = filepath.Join(work, "not-a-dir")
		if err := os.WriteFile(tmpDir, nil, 0o644); err != nil {
			return cmdResult{}, nil, err
		}
	case o.tmpArg != "":
		if err := os.MkdirAll(filepath.Join(dir, o.tmpArg), 0o755); err != nil {
			return cmdResult{}, nil, err
		}
		tmpDir = o.tmpArg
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
	if o.depth != "" || o.depthEmpty {
		extra = append(extra, "REACH_STORE_DEPTH="+o.depth)
	}
	if o.apiFail {
		extra = append(extra, "STUB_API_FAIL=1")
	}
	if o.ignoreSha {
		extra = append(extra, "STUB_IGNORE_SHA=1")
	}
	out := filepath.Join(work, "out")
	if o.outArg != "" {
		out = o.outArg
	}
	res := cmdSpec{dir: dir, env: inheritedEnv(drop, extra...)}.run("bash", script, shas[len(shas)-1], out)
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
			out := filepath.Join(w, "out")
			if o.outArg != "" {
				out = filepath.Join(w, "repo", o.outArg)
			}
			if fi, err := os.Stat(filepath.Join(out, fmt.Sprintf("reach-%d.tsv", id))); err != nil || !fi.Mode().IsRegular() {
				return fmt.Errorf("OUT_DIR holds no reach-%d.tsv (%v), want the downloaded store", id, err)
			}
			return nil
		}
		return reachWant(res, code, stdout, stderr)
	}}
}

// reachListCall is the run list request the script must send for one ancestor sha and page: the endpoint and each query
// field exactly, no other field.
func reachListCall(call, sha, page string) error {
	u, err := url.Parse(call)
	if err != nil {
		return err
	}
	if u.Path != "repos/example-org/example-repo/actions/workflows/go-quality.yml/runs" {
		return fmt.Errorf("list call %q: endpoint %q", call, u.Path)
	}
	want := url.Values{"branch": {"main"}, "event": {"push"}, "head_sha": {sha}, "per_page": {"100"}, "page": {page}}
	if got := u.Query(); !reflect.DeepEqual(got, want) {
		return fmt.Errorf("list call %q: query %v, want %v", call, got, want)
	}
	return nil
}

func reachCalls(w string) ([]string, error) {
	b, err := os.ReadFile(filepath.Join(w, "calls"))
	if err != nil {
		return nil, err
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n"), nil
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
		got, err := reachCalls(w)
		if err != nil {
			return err
		}
		want := []string{shas[4], shas[3], shas[2], shas[1]}
		if len(got) != len(want) {
			return fmt.Errorf("list calls %q, want one per ancestor sha %v", got, want)
		}
		for i, call := range got {
			if err := reachListCall(call, want[i], "1"); err != nil {
				return err
			}
		}
		return nil
	}}
}

// reachSecondPageCase: the merge base has 101 runs and the first 100 downloads fail; the script reads the second page of
// the same commit's runs and takes run 2100 before it looks at the parent.
func reachSecondPageCase() scenario {
	return scenario{"a_hit_on_the_second_page_of_the_merge_base_wins_over_the_parent", func(s, w string) error {
		res, shas, err := runReachFetch(s, w, reachOpts{runs: func(h []string) []reachRun {
			var runs []reachRun
			for id := 2000; id <= 2100; id++ {
				runs = append(runs, reachRun{id, h[4], id == 2100})
			}
			return append(runs, reachRun{30, h[3], true})
		}})
		if err != nil {
			return err
		}
		if err := reachWant(res, 0, fmt.Sprintf("reach-store %s 2100\n", shas[4]), ""); err != nil {
			return err
		}
		got, err := reachCalls(w)
		if err != nil {
			return err
		}
		if len(got) != 2 {
			return fmt.Errorf("list calls %q, want pages 1 and 2 of the merge base", got)
		}
		for i, call := range got {
			if err := reachListCall(call, shas[4], fmt.Sprint(i+1)); err != nil {
				return err
			}
		}
		return nil
	}}
}

// reachPageBoundCase: the API answers every query with the same 1,001 runs (STUB_IGNORE_SHA): 999 of other commits,
// then the parent's run 30 (page 10), then the merge base's run 4000 (page 11). The script reads 10 pages of the merge
// base's runs, stops at the bound without reaching run 4000, and takes the parent's run.
func reachPageBoundCase() scenario {
	return scenario{"the_runs_of_one_commit_stop_after_ten_pages", func(s, w string) error {
		res, shas, err := runReachFetch(s, w, reachOpts{ignoreSha: true, runs: func(h []string) []reachRun {
			var runs []reachRun
			for i := 0; i < 999; i++ {
				id := 5000 + i
				runs = append(runs, reachRun{id, fmt.Sprintf("%040x", id), true})
			}
			return append(runs, reachRun{30, h[3], true}, reachRun{4000, h[4], true})
		}})
		if err != nil {
			return err
		}
		if err := reachWant(res, 0, fmt.Sprintf("reach-store %s 30\n", shas[3]), ""); err != nil {
			return err
		}
		got, err := reachCalls(w)
		if err != nil {
			return err
		}
		if len(got) != 20 {
			return fmt.Errorf("%d list calls, want pages 1-10 of the merge base and pages 1-10 of the parent", len(got))
		}
		for i, call := range got {
			sha := shas[4]
			if i >= 10 {
				sha = shas[3]
			}
			if err := reachListCall(call, sha, fmt.Sprint(i%10+1)); err != nil {
				return err
			}
		}
		return nil
	}}
}

// reachLineBreakCase: an OUT_DIR with a line break that is a regular file cannot take the store; the miss stays one line.
func reachLineBreakCase() scenario {
	return scenario{"a_line_break_in_out_dir_keeps_the_miss_on_one_line", func(s, w string) error {
		out := "out\nstore"
		if err := os.MkdirAll(filepath.Join(w, "repo"), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(w, "repo", out), nil, 0o644); err != nil {
			return err
		}
		res, _, err := runReachFetch(s, w, reachOpts{outArg: out, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}})
		if err != nil {
			return err
		}
		want := "reach-store: miss (the store of run 10 could not be copied into out\\nstore)\n"
		if res.code != 3 || res.stdout != "" || res.stderr != want {
			return fmt.Errorf("exit %d stdout %q stderr %q, want exit 3 and the one line %q", res.code, res.stdout, res.stderr, want)
		}
		return nil
	}}
}

// reachShellcheckPinCase: the ShellCheck self-test (ci/check_shellcheck_pin.sh) refuses a file list without this script.
// It runs on a copy of the self-test, its pinned list, its fixture and lefthook.yml, with a stand-in shellcheck.
func reachShellcheckPinCase() scenario {
	return scenario{"the_shellcheck_self_test_keeps_this_script_in_its_list", func(s, w string) error {
		root := filepath.Dir(filepath.Dir(s))
		bin := filepath.Join(w, "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(bin, "shellcheck"), []byte("#!/bin/sh\necho 'version: 0.11.0'\n"), 0o755); err != nil {
			return err
		}
		run := func(tree string, drop bool) (cmdResult, error) {
			for _, rel := range []string{"ci/check_shellcheck_pin.sh", "ci/shellcheck_pinned.sh", "ci/fixtures/shellcheck_unclean_fixture.sh", "lefthook.yml"} {
				b, err := os.ReadFile(filepath.Join(root, rel))
				if err != nil {
					return cmdResult{}, err
				}
				if drop && rel == "ci/shellcheck_pinned.sh" {
					line := "  \"${ROOT}/ci/reach_store_fetch.sh\"\n"
					if !strings.Contains(string(b), line) {
						return cmdResult{}, fmt.Errorf("%s has no line %q", rel, line)
					}
					b = []byte(strings.Replace(string(b), line, "", 1))
				}
				if err := os.MkdirAll(filepath.Dir(filepath.Join(tree, rel)), 0o755); err != nil {
					return cmdResult{}, err
				}
				if err := os.WriteFile(filepath.Join(tree, rel), b, 0o644); err != nil {
					return cmdResult{}, err
				}
			}
			env := inheritedEnv([]string{"PATH"}, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			return cmdSpec{dir: tree, env: env}.run("bash", filepath.Join(tree, "ci", "check_shellcheck_pin.sh")), nil
		}
		kept, err := run(filepath.Join(w, "kept"), false)
		if err != nil {
			return err
		}
		if !strings.Contains(kept.stdout, "ok: ci/reach_store_fetch.sh is in the shellcheck file list") {
			return fmt.Errorf("the list holds the script: want its ok line:\n%s%s", kept.stdout, kept.stderr)
		}
		dropped, err := run(filepath.Join(w, "dropped"), true)
		if err != nil {
			return err
		}
		if dropped.code != 1 || !strings.Contains(dropped.stderr, "FAIL: ci/reach_store_fetch.sh is not in the shellcheck file list") {
			return fmt.Errorf("the list lost the script: exit %d, want 1 and the FAIL line:\n%s%s", dropped.code, dropped.stdout, dropped.stderr)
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
		// CHAOS-15343: the list asks for runs of every status. Run 40 of the merge base is red (another leg failed) but its
		// plan-reads leg passed and uploaded the store: it is taken. A red run, or a run still in progress, with no store
		// yet fails its download and the walk goes on to the next ancestor at once (no wait, no miss).
		reachCase("a_red_run_with_the_store_is_taken", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], true}, {30, h[3], true}}
		}}, 0, func(h []string) (string, int) { return h[4], 40 }, ""),
		reachCase("a_red_run_without_the_store_falls_to_the_next_ancestor", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], false}, {30, h[3], true}}
		}}, 0, func(h []string) (string, int) { return h[3], 30 }, ""),
		reachCase("an_in_progress_run_without_the_store_falls_to_the_next_ancestor", reachOpts{runs: func(h []string) []reachRun {
			return []reachRun{{41, h[4], false}, {30, h[3], true}}
		}}, 0, func(h []string) (string, int) { return h[3], 30 }, ""),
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
		reachCase("an_empty_depth_is_refused", reachOpts{depthEmpty: true, runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], true}}
		}}, 2, nil, "REACH_STORE_DEPTH must be a positive integer"),
		reachCase("no_staging_directory_is_a_miss_exit_3", reachOpts{tmpNotDir: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("an_out_dir_that_cannot_take_the_store_is_a_miss_exit_3", reachOpts{outClash: true, runs: func(h []string) []reachRun {
			return []reachRun{{10, h[1], true}}
		}}, 3, nil, "reach-store: miss ("),
		reachCase("an_out_dir_that_starts_with_a_dash_takes_the_store", reachOpts{outArg: "-out", runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], true}}
		}}, 0, func(h []string) (string, int) { return h[4], 40 }, ""),
		reachCase("a_tmpdir_that_starts_with_a_dash_stages_the_store", reachOpts{tmpArg: "-stage", runs: func(h []string) []reachRun {
			return []reachRun{{40, h[4], true}}
		}}, 0, func(h []string) (string, int) { return h[4], 40 }, ""),
		reachPageCase(),
		reachSecondPageCase(),
		reachPageBoundCase(),
		reachLineBreakCase(),
		reachShellcheckPinCase(),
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
		p("a failed download is a miss at once", `      rm -rf "${tmp}" 2>/dev/null || true
    done <<<"${runs}"`, `      rm -rf "${tmp}" 2>/dev/null || true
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
		p("an all-zero depth is accepted", "    *[1-9]*) return 0 ;;\n    *) return 1 ;;", "    *) return 0 ;;", "an_all_zero_depth_is_refused", "want"),
		p("an empty depth takes the default", `depth="${REACH_STORE_DEPTH-20}"`, `depth="${REACH_STORE_DEPTH:-20}"`, "an_empty_depth_is_refused", "want"),
		p("no staging directory stops the script", ` 2>/dev/null)" || miss "no staging directory under ${tmp_base}"`, `)"`,
			"no_staging_directory_is_a_miss_exit_3", "want"),
		p("a failed copy stops the script", `if ! mkdir -p "${out_dir}" 2>/dev/null || ! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null; then`,
			`mkdir -p "${out_dir}"; cp -R "${tmp}/." "${out_dir}/"; if false; then`, "an_out_dir_that_cannot_take_the_store_is_a_miss_exit_3", "want"),
		p("the store is not copied", `! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null`, `! true`, "nearest_ancestor_with_a_run_wins", "want the downloaded store"),
		p("the list call asks for another branch", `branch=main&`, `branch=main-preview&`, "nearest_ancestor_with_a_run_wins", "want"),
		p("the success filter is back", `event=push&head_sha`, `event=push&status=success&head_sha`, "a_red_run_with_the_store_is_taken", "want"),
		p("the download asks for another artifact", `-n reach-store -D`, `-n wrong-name -D`, "nearest_ancestor_with_a_run_wins", "want"),
		p("a smaller page size", `per_page=100`, `per_page=50`, "a_hit_on_the_second_page_of_the_merge_base_wins_over_the_parent", "want"),
		p("the page bound is 11", "max_pages=10", "max_pages=11", "the_runs_of_one_commit_stop_after_ten_pages", "want"),
		p("the next page is never read", `    page=$((page + 1))`, `    break`, "a_hit_on_the_second_page_of_the_merge_base_wins_over_the_parent", "want"),
		p("an out dir that starts with a dash is an option", `  -*) out_dir="./${out_dir}" ;;`, `  -*) ;;`,
			"an_out_dir_that_starts_with_a_dash_takes_the_store", "want"),
		p("a tmpdir that starts with a dash is an option", `  -*) tmp_base="./${tmp_base}" ;;`, `  -*) ;;`,
			"a_tmpdir_that_starts_with_a_dash_stages_the_store", "want"),
		p("a line break splits the miss line", `  local why="${1//$'\n'/\\n}"`, `  local why="$1"`, "a_line_break_in_out_dir_keeps_the_miss_on_one_line", "want"),
	})
}
