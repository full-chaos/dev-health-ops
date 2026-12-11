package scripts_test

import (
	"strings"
	"testing"
)

// CHAOS-15338: ci/pr_effective_base.sh prints the one base a pull request is planned against: the changed list
// (ci/go_relevant_diff.sh), the planner build, the reach store lookup and --merge-base all use it. It is the base the
// diff range of ci/go_relevant_diff.sh starts at for the same input: the first parent of GitHub's test merge when the event
// base is behind it, else the event base (an ancestor of HEAD, so its own merge base with HEAD); with no base the previous
// commit; a sentinel or a non-ancestor base is refused.
func TestPrEffectiveBaseScript(t *testing.T) {
	script := scriptPath(t, "ci/pr_effective_base.sh")
	diff := scriptPath(t, "ci/go_relevant_diff.sh")
	base := func(t *testing.T, r *gitRepo, head string, env ...string) (string, cmdResult) {
		t.Helper()
		res, err := runDiff(script, r, head, env...)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(res.stdout), res
	}
	sameAsDiff := func(t *testing.T, r *gitRepo, head, got string, env ...string) {
		t.Helper()
		res, err := runDiff(diff, r, head, env...)
		if err != nil {
			t.Fatal(err)
		}
		if err := wantRange(res.stderr, got); err != nil {
			t.Errorf("ci/go_relevant_diff.sh does not diff from the base ci/pr_effective_base.sh prints: %v", err)
		}
	}
	t.Run("a_merge_ref_with_a_newer_first_parent_is_planned_against_that_parent", func(t *testing.T) {
		fx, err := buildMergeFixture(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		env := []string{"BASE_SHA=" + fx.eventBase, "GITHUB_EVENT_NAME=pull_request", "PR_HEAD_SHA=" + fx.feature2}
		got, res := base(t, fx.repo, fx.merge, env...)
		if res.code != 0 || got != fx.mainTip {
			t.Fatalf("exit %d, base %q, want 0 and the merge's first parent %s: %s", res.code, got, fx.mainTip, res.stderr)
		}
		sameAsDiff(t, fx.repo, fx.merge, got, env...)
	})
	t.Run("a_merge_ref_outside_a_pull_request_keeps_the_event_base", func(t *testing.T) {
		fx, err := buildMergeFixture(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		env := []string{"BASE_SHA=" + fx.eventBase, "GITHUB_EVENT_NAME=merge_group", "PR_HEAD_SHA=" + fx.feature2}
		got, res := base(t, fx.repo, fx.merge, env...)
		if res.code != 0 || got != fx.eventBase {
			t.Fatalf("exit %d, base %q, want 0 and the event base %s: %s", res.code, got, fx.eventBase, res.stderr)
		}
		sameAsDiff(t, fx.repo, fx.merge, got, env...)
	})
	t.Run("a_push_takes_its_before_sha_and_no_base_the_previous_commit", func(t *testing.T) {
		fx, err := buildDiffFixture(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if got, res := base(t, fx.repo, fx.feature2, "BASE_SHA="+fx.trunk); res.code != 0 || got != fx.trunk {
			t.Fatalf("BASE_SHA=trunk: exit %d, base %q, want %s: %s", res.code, got, fx.trunk, res.stderr)
		}
		if got, res := base(t, fx.repo, fx.pushHead); res.code != 0 || got != fx.trunk {
			t.Fatalf("no BASE_SHA: exit %d, base %q, want the previous commit %s: %s", res.code, got, fx.trunk, res.stderr)
		}
	})
	t.Run("a_sentinel_or_a_non_ancestor_base_is_refused", func(t *testing.T) {
		fx, err := buildDiffFixture(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range []string{strings.Repeat("0", 40), fx.feature2} {
			if got, res := base(t, fx.repo, fx.pushHead, "BASE_SHA="+b); res.code == 0 || got != "" {
				t.Errorf("BASE_SHA=%s: exit %d, base %q, want a refusal and no base", b, res.code, got)
			}
		}
	})
}
