package repouser

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The fixture below mirrors, field for field, the now-deleted
// generate_repo_user_commit_python_golden.py -- the values asserted here were
// read out of that generator's frozen output,
// tests/fixtures/repo_user_commit_python_golden.json, produced by running
// REAL Python (compute_daily_metrics, compute_rework_churn_ratio,
// compute_single_owner_file_ratio, compute_bus_factor,
// compute_code_ownership_gini) against this exact dataset.
//
// CHAOS-5308/CHAOS-3092: repo_user_commit's Python compute (and its
// generator) is DELETED, not merely un-called -- RepoUserCommitExecutor
// (native Go) is the sole producer now, same shape as the issueprlinks/
// filehotspots retirements in ci/check_go.sh. The live half of this parity
// guard (formerly golden_rot_guard_test.go's
// TestRepoUserCommitGoldenMatchesLivePython, which re-ran the Python
// generator and diffed it against the checked-in file) is retired with it --
// proving "Python still agrees with itself" stops being the protection that
// matters once Python is no longer in the loop. This frozen-golden test and
// TestComputeMatchesFrozenGoldenExhaustively (golden_full_test.go) are the
// regression guard going forward.
var (
	repoA = uuid.MustParse("00000000-0000-4000-8000-00000000000a")
	repoB = uuid.MustParse("00000000-0000-4000-8000-00000000000b")
	day   = time.Date(2026, 7, 20, 0, 0, 0, 0, time.UTC)
)

func fixtureCommits() []CommitStatRow {
	dt := func(hour, minute int) time.Time {
		return time.Date(2026, 7, 20, hour, minute, 0, 0, time.UTC)
	}
	return []CommitStatRow{
		{RepoID: repoA, CommitHash: "c1", AuthorEmail: "alice@example.com", AuthorName: "Alice",
			CommitterWhen: dt(9, 0), FilePath: "shared.py", Additions: 200, Deletions: 150},
		{RepoID: repoA, CommitHash: "c2", AuthorEmail: "alice@example.com", AuthorName: "Alice",
			CommitterWhen: dt(10, 0), FilePath: "alice_only.py", Additions: 10, Deletions: 5},
		{RepoID: repoA, CommitHash: "c3", AuthorEmail: "bob@example.com", AuthorName: "Bob",
			CommitterWhen: dt(11, 0), FilePath: "shared.py", Additions: 5, Deletions: 5},
		{RepoID: repoA, CommitHash: "c3", AuthorEmail: "bob@example.com", AuthorName: "Bob",
			CommitterWhen: dt(11, 0), FilePath: "bob_only.py", Additions: 3, Deletions: 1},
		{RepoID: repoB, CommitHash: "d1", AuthorEmail: "carol@example.com", AuthorName: "Carol",
			CommitterWhen: dt(14, 0), FilePath: "b_only.py", Additions: 4, Deletions: 2},
	}
}

func fixturePullRequests() []PullRequestRow {
	dt := func(hour, minute int) time.Time {
		return time.Date(2026, 7, 20, hour, minute, 0, 0, time.UTC)
	}
	firstReview := dt(9, 30)
	merged1 := dt(13, 0)
	merged2 := dt(12, 0)
	firstComment := dt(9, 0)
	return []PullRequestRow{
		{
			// Mixed-case email, unlike alice's lowercase commits below --
			// exercises DefaultNormalizeIdentity's lowercasing (matches
			// generate_repo_user_commit_python_golden.py's PR1).
			RepoID: repoA, Number: 1, AuthorEmail: "Alice@Example.com", AuthorName: "Alice",
			CreatedAt: dt(8, 0), MergedAt: &merged1, FirstReviewAt: &firstReview, FirstCommentAt: &firstComment,
			ChangesRequestedCount: 1, ReviewsCount: 2, CommentsCount: 3,
			Additions: 250, Deletions: 150, ChangedFiles: 4,
		},
		{
			RepoID: repoA, Number: 2, AuthorEmail: "bob@example.com", AuthorName: "Bob",
			CreatedAt: dt(10, 0), MergedAt: &merged2,
			Additions: 20, Deletions: 5, ChangedFiles: 1,
		},
		{
			RepoID: repoA, Number: 3, AuthorEmail: "alice@example.com", AuthorName: "Alice",
			CreatedAt: dt(15, 0), MergedAt: nil,
		},
	}
}

func fixtureReviews() []PullRequestReviewRow {
	return []PullRequestReviewRow{
		{RepoID: repoA, Number: 1, Reviewer: "bob@example.com",
			SubmittedAt: time.Date(2026, 7, 20, 9, 30, 0, 0, time.UTC), State: "APPROVED"},
	}
}

func fixtureBugItems() []BugWorkItem {
	return []BugWorkItem{
		{RepoID: repoA,
			StartedAt:   time.Date(2026, 7, 18, 6, 0, 0, 0, time.UTC),
			CompletedAt: time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC)},
	}
}

// knownReworkChurnRatio returns the ratio of a repository whose window has
// churned lines; an unknown ratio there fails the test.
func knownReworkChurnRatio(t *testing.T, repoID uuid.UUID, commits []CommitStatRow) float64 {
	t.Helper()
	ratio := ReworkChurnRatio(repoID, commits)
	if ratio == nil {
		t.Fatalf("rework churn ratio of %s is unknown; the window has churned lines", repoID)
	}
	return *ratio
}

func TestComputeMatchesFrozenPythonGolden(t *testing.T) {
	commits := fixtureCommits()
	computedAt := time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC)

	reworkByRepo := map[uuid.UUID]float64{
		repoA: knownReworkChurnRatio(t, repoA, commits),
		repoB: knownReworkChurnRatio(t, repoB, commits),
	}
	singleOwnerByRepo := map[uuid.UUID]float64{
		repoA: SingleOwnerFileRatio(repoA, commits, 0.75, NoResolverNormalizeIdentity),
		repoB: SingleOwnerFileRatio(repoB, commits, 0.75, NoResolverNormalizeIdentity),
	}
	busFactorByRepo := map[uuid.UUID]int{
		repoA: BusFactor(repoA, commits, 0.5),
		repoB: BusFactor(repoB, commits, 0.5),
	}
	giniByRepo := map[uuid.UUID]float64{
		repoA: CodeOwnershipGini(repoA, commits),
		repoB: CodeOwnershipGini(repoB, commits),
	}
	mttrByRepo := MTTRByRepo(day, fixtureBugItems())

	assertFloat(t, "rework_churn_ratio_by_repo[A]", reworkByRepo[repoA], 0.9498680738786279)
	assertFloat(t, "rework_churn_ratio_by_repo[B]", reworkByRepo[repoB], 0.0)
	assertFloat(t, "single_owner_file_ratio_by_repo[A]", singleOwnerByRepo[repoA], 0.6666666666666666)
	assertFloat(t, "single_owner_file_ratio_by_repo[B]", singleOwnerByRepo[repoB], 1.0)
	if busFactorByRepo[repoA] != 1 || busFactorByRepo[repoB] != 1 {
		t.Errorf("bus factor: got A=%d B=%d, want A=1 B=1", busFactorByRepo[repoA], busFactorByRepo[repoB])
	}
	assertFloat(t, "code_ownership_gini_by_repo[A]", giniByRepo[repoA], 0.46306068601583106)
	assertFloat(t, "code_ownership_gini_by_repo[B]", giniByRepo[repoB], 0.0)
	assertFloat(t, "mttr_by_repo[A]", mttrByRepo[repoA], 52.0)
	if _, ok := mttrByRepo[repoB]; ok {
		t.Errorf("mttr_by_repo[B] should be absent (no bug items for repo B), got %v", mttrByRepo[repoB])
	}

	result := Compute(
		day, commits, fixturePullRequests(), fixtureReviews(), computedAt,
		DefaultNormalizeIdentity, 1000,
		mttrByRepo, reworkByRepo, singleOwnerByRepo, busFactorByRepo, giniByRepo,
	)

	if len(result.CommitMetrics) != 4 {
		t.Fatalf("commit metrics: got %d rows, want 4", len(result.CommitMetrics))
	}
	c1 := findCommit(t, result.CommitMetrics, repoA, "c1")
	if c1.TotalLOC != 350 || c1.SizeBucket != "large" || c1.FilesChanged != 1 {
		t.Errorf("c1: got total_loc=%d size_bucket=%q files_changed=%d, want 350/large/1",
			c1.TotalLOC, c1.SizeBucket, c1.FilesChanged)
	}
	c3 := findCommit(t, result.CommitMetrics, repoA, "c3")
	if c3.TotalLOC != 14 || c3.FilesChanged != 2 || c3.SizeBucket != "small" {
		t.Errorf("c3: got total_loc=%d files_changed=%d size_bucket=%q, want 14/2/small",
			c3.TotalLOC, c3.FilesChanged, c3.SizeBucket)
	}

	if len(result.RepoMetrics) != 2 {
		t.Fatalf("repo metrics: got %d rows, want 2", len(result.RepoMetrics))
	}
	repoAMetric := findRepo(t, result.RepoMetrics, repoA)
	if repoAMetric.CommitsCount != 3 || repoAMetric.TotalLOCTouched != 379 || repoAMetric.PRsMerged != 2 {
		t.Errorf("repo A: got commits=%d loc=%d prs_merged=%d, want 3/379/2",
			repoAMetric.CommitsCount, repoAMetric.TotalLOCTouched, repoAMetric.PRsMerged)
	}
	assertFloat(t, "repo A avg_commit_size_loc", repoAMetric.AvgCommitSizeLOC, 126.33333333333333)
	assertFloat(t, "repo A large_commit_ratio", repoAMetric.LargeCommitRatio, 0.3333333333333333)
	// 0.0, not the intuitive-looking 0.5: revert-PR detection is parity-dead
	// (see PullRequestRow.Title's doc comment) -- Title is never populated
	// from ClickHouse, matching Python's own "title" column never being
	// selected by loaders/clickhouse.py's real pr_query.
	assertFloat(t, "repo A change_failure_rate (deprecated: the legacy revert ratio)", repoAMetric.ChangeFailureRate, 0.0)
	// Two pull requests merged, none with body text: the revert rate is
	// unknown, never the 0 of the deprecated column.
	if repoAMetric.RevertRate != nil {
		t.Errorf("repo A revert_rate = %v, want nil (unknown: no body text)", *repoAMetric.RevertRate)
	}
	// Compute has no deployment or incident input: the incident-based change
	// failure rate stays unknown until ApplyChangeFailure sets it.
	if repoAMetric.ChangeFailureRateIncident != nil {
		t.Errorf("repo A change_failure_rate_incident = %v, want nil before ApplyChangeFailure", *repoAMetric.ChangeFailureRateIncident)
	}
	assertFloat(t, "repo A median_pr_cycle_hours", repoAMetric.MedianPRCycleHours, 3.5)
	assertFloat(t, "repo A pr_cycle_p75_hours", repoAMetric.PRCycleP75Hours, 4.25)
	assertFloat(t, "repo A pr_cycle_p90_hours", repoAMetric.PRCycleP90Hours, 4.7)
	assertFloatPtr(t, "repo A pr_first_review_p50_hours", repoAMetric.PRFirstReviewP50Hours, 1.5)
	assertFloatPtr(t, "repo A pr_pickup_time_p50_hours", repoAMetric.PRPickupTimeP50Hours, 1.0)
	assertFloatPtr(t, "repo A pr_review_time_p50_hours", repoAMetric.PRReviewTimeP50Hours, 3.5)
	assertFloatPtr(t, "repo A pr_comments_per_100_loc", repoAMetric.PRCommentsPer100LOC, 0.7058823529411765)
	assertFloatPtr(t, "repo A pr_reviews_per_100_loc", repoAMetric.PRReviewsPer100LOC, 0.4705882352941176)
	assertFloatPtr(t, "repo A pr_size_p50_loc", repoAMetric.PRSizeP50LOC, 212.5)
	assertFloatPtr(t, "repo A pr_size_p90_loc", repoAMetric.PRSizeP90LOC, 362.5)
	assertFloatPtr(t, "repo A mttr_hours", repoAMetric.MTTRHours, 52.0)
	assertFloat(t, "repo A review_load_top_reviewer_ratio", repoAMetric.ReviewLoadTopReviewerRatio, 1.0)

	repoBMetric := findRepo(t, result.RepoMetrics, repoB)
	if repoBMetric.CommitsCount != 1 || repoBMetric.PRsMerged != 0 {
		t.Errorf("repo B: got commits=%d prs_merged=%d, want 1/0", repoBMetric.CommitsCount, repoBMetric.PRsMerged)
	}
	if repoBMetric.MTTRHours != nil {
		t.Errorf("repo B mttr_hours: got %v, want nil", *repoBMetric.MTTRHours)
	}
	// The deprecated column keeps the forced 0 that older readers know, and
	// there is no revert rate here either (no merged pull request).
	if repoBMetric.RevertRate != nil {
		t.Errorf("repo B revert_rate: got %v, want nil", *repoBMetric.RevertRate)
	}
	assertFloat(t, "repo B change_failure_rate (deprecated)", repoBMetric.ChangeFailureRate, 0.0)
	if repoBMetric.PRSizeP50LOC != nil || repoBMetric.PRCommentsPer100LOC != nil {
		t.Errorf("repo B: expected nil PR-derived percentile fields for a PR-less repo")
	}

	if len(result.UserMetrics) != 3 {
		t.Fatalf("user metrics: got %d rows, want 3", len(result.UserMetrics))
	}
	alice := findUser(t, result.UserMetrics, repoA, "alice@example.com")
	assertFloat(t, "alice active_hours", alice.ActiveHours, 7.0)
	if alice.PRsAuthored != 2 || alice.PRsMerged != 1 || alice.ReviewsReceived != 1 {
		t.Errorf("alice: got prs_authored=%d prs_merged=%d reviews_received=%d, want 2/1/1",
			alice.PRsAuthored, alice.PRsMerged, alice.ReviewsReceived)
	}
	if alice.TeamID != "unassigned" || alice.TeamName != "Unassigned" {
		t.Errorf("alice: team should default to unassigned/Unassigned, got %q/%q", alice.TeamID, alice.TeamName)
	}

	bob := findUser(t, result.UserMetrics, repoA, "bob@example.com")
	assertFloat(t, "bob active_hours", bob.ActiveHours, 1.5)
	if bob.ReviewsGiven != 1 || bob.PRInterruptionLoad != 1 {
		t.Errorf("bob: got reviews_given=%d pr_interruption_load=%d, want 1/1", bob.ReviewsGiven, bob.PRInterruptionLoad)
	}

	carol := findUser(t, result.UserMetrics, repoB, "carol@example.com")
	if carol.CommitsCount != 1 || carol.PRsAuthored != 0 {
		t.Errorf("carol: got commits=%d prs_authored=%d, want 1/0", carol.CommitsCount, carol.PRsAuthored)
	}
}

func TestCommitSizeBucket(t *testing.T) {
	cases := []struct {
		loc  int
		want string
	}{{0, "small"}, {50, "small"}, {51, "medium"}, {300, "medium"}, {301, "large"}}
	for _, tc := range cases {
		if got := CommitSizeBucket(tc.loc); got != tc.want {
			t.Errorf("CommitSizeBucket(%d) = %q, want %q", tc.loc, got, tc.want)
		}
	}
}

func TestDefaultNormalizeIdentity(t *testing.T) {
	cases := []struct{ email, name, want string }{
		{" a@b.com ", "A B", "a@b.com"},
		{"", " A B ", "A B"},
		{"", "", "unknown"},
	}
	for _, tc := range cases {
		if got := DefaultNormalizeIdentity(tc.email, tc.name); got != tc.want {
			t.Errorf("DefaultNormalizeIdentity(%q, %q) = %q, want %q", tc.email, tc.name, got, tc.want)
		}
	}
}

func assertFloat(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Errorf("%s: got %v, want %v", label, got, want)
	}
}

func assertFloatPtr(t *testing.T, label string, got *float64, want float64) {
	t.Helper()
	if got == nil {
		t.Errorf("%s: got nil, want %v", label, want)
		return
	}
	assertFloat(t, label, *got, want)
}

func findCommit(t *testing.T, rows []CommitMetric, repoID uuid.UUID, hash string) CommitMetric {
	t.Helper()
	for _, row := range rows {
		if row.RepoID == repoID && row.CommitHash == hash {
			return row
		}
	}
	t.Fatalf("commit metric %s/%s not found", repoID, hash)
	return CommitMetric{}
}

func findRepo(t *testing.T, rows []RepoMetric, repoID uuid.UUID) RepoMetric {
	t.Helper()
	for _, row := range rows {
		if row.RepoID == repoID {
			return row
		}
	}
	t.Fatalf("repo metric %s not found", repoID)
	return RepoMetric{}
}

func findUser(t *testing.T, rows []UserMetric, repoID uuid.UUID, email string) UserMetric {
	t.Helper()
	for _, row := range rows {
		if row.RepoID == repoID && row.AuthorEmail == email {
			return row
		}
	}
	t.Fatalf("user metric %s/%s not found", repoID, email)
	return UserMetric{}
}

func bodyPR(number int, title, body string) PullRequestRow {
	merged := time.Date(2026, 7, 20, 12, 0, 0, 0, time.UTC)
	hasText, reverts := ClassifyBody(body, number)
	return PullRequestRow{
		RepoID: repoA, Number: number, AuthorEmail: "bob@example.com", AuthorName: "Bob",
		CreatedAt: time.Date(2026, 7, 20, 8, 0, 0, 0, time.UTC), MergedAt: &merged,
		Title: title, HasText: hasText, RevertsPR: reverts,
	}
}

func computeRepoA(t *testing.T, pullRequests []PullRequestRow) RepoMetric {
	t.Helper()
	result := Compute(day, fixtureCommits(), pullRequests, fixtureReviews(),
		time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC), DefaultNormalizeIdentity, 1000, nil, nil, nil, nil, nil)
	return findRepo(t, result.RepoMetrics, repoA)
}

func TestComputeRevertRateCountsOnlyExplicitRevertBodies(t *testing.T) {
	metric := computeRepoA(t, []PullRequestRow{
		bodyPR(1, "Fix retry", "Reverts acme/app#12"),
		bodyPR(2, "Fix cache", "This reverts merge request !7"),
		bodyPR(3, `Revert "Add retry"`, ""),
		bodyPR(4, "Fix queue", "This reverts commit abc123"),
	})
	if metric.PRsMerged != 4 {
		t.Fatalf("merged pull requests = %d, want 4", metric.PRsMerged)
	}
	if metric.RevertRate == nil {
		t.Fatalf("revert_rate = nil, want 0.5")
	}
	assertFloat(t, "revert_rate", *metric.RevertRate, 0.5)
}

// The deprecated change_failure_rate column holds the ported rule exactly: a
// merged pull request whose title names a revert counts, and the ratio is
// reverted / merged. The production loader never reads the title, so there the
// count is 0 and the ratio is 0 for every row. That is why it is not a
// revert rate: with or without a title, Compute sets no RevertRate.
func TestComputeKeepsThePortedRatioInTheDeprecatedColumnAndSetsNoRevertRate(t *testing.T) {
	compute := func(pullRequests []PullRequestRow) RepoMetric {
		t.Helper()
		result := Compute(day, fixtureCommits(), pullRequests, fixtureReviews(),
			time.Date(2026, 7, 21, 0, 0, 0, 0, time.UTC), DefaultNormalizeIdentity, 1000, nil, nil, nil, nil, nil)
		return findRepo(t, result.RepoMetrics, repoA)
	}
	asLoaded := compute(fixturePullRequests())
	withTitles := fixturePullRequests()
	withTitles[0].Title = `Revert "Add checkout retry"`
	withTitles[1].Title = "Add checkout retry"
	titled := compute(withTitles)

	if asLoaded.PRsMerged != 2 || titled.PRsMerged != 2 {
		t.Fatalf("merged pull requests = %d and %d, want 2 and 2", asLoaded.PRsMerged, titled.PRsMerged)
	}
	assertFloat(t, "deprecated ratio, titles not loaded", asLoaded.ChangeFailureRate, 0.0)
	assertFloat(t, "deprecated ratio, one of two merged pull requests titled as a revert", titled.ChangeFailureRate, 0.5)
	if asLoaded.RevertRate != nil || titled.RevertRate != nil {
		t.Errorf("revert_rate = %v and %v, want nil for both: no body text, and a title never counts", asLoaded.RevertRate, titled.RevertRate)
	}
}

func TestComputeRevertRateIsNullWithoutBodyText(t *testing.T) {
	if got := computeRepoA(t, []PullRequestRow{bodyPR(1, "Revert x", ""), bodyPR(2, "Fix y", "  ")}).RevertRate; got != nil {
		t.Errorf("merged pull requests with empty bodies: revert_rate = %v, want nil", *got)
	}
	if got := computeRepoA(t, nil).RevertRate; got != nil {
		t.Errorf("no merged pull request: revert_rate = %v, want nil", *got)
	}
	got := computeRepoA(t, []PullRequestRow{bodyPR(1, "Fix x", "Adds a retry."), bodyPR(2, "Fix y", "")}).RevertRate
	if got == nil {
		t.Fatal("bodies present, no revert: revert_rate = nil, want measured 0")
	}
	assertFloat(t, "measured zero", *got, 0.0)
}
