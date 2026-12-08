package daily

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/changefailure"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily/repouser"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/prrework"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/teamkeytables"
)

// repoUserCommitWindowDays mirrors job_daily.py's h_start_date = d - timedelta(days=29):
// a 30-day INCLUSIVE window ending on the target day, used by the
// rework-churn/single-owner-file/bus-factor/code-ownership-gini kernels.
const repoUserCommitWindowDays = 30

// RepoUserCommitExecutor is the NATIVE implementation of the repo_user_commit
// metrics.daily family (CHAOS-4275) -- Wave 1's OTHER reference
// implementation alongside CHAOS-4276's TeamWellbeingExecutor, and the first
// to register against the per-family native-family cutover mechanism
// (PartitionHandler.SetNativeFamilies) that CHAOS-4276 built.
//
// Fidelity is documented on internal/jobs/metrics/daily/repouser's package
// doc comment (team attribution and identity alias resolution are NOT
// ported; PR-title revert detection is parity-DEAD on both sides, by
// design) -- this type is a thin ClickHouse-connection adapter over that
// package's pure Compute kernel and loader/writer, and carries no
// additional fidelity notes of its own.
type RepoUserCommitExecutor struct {
	conn   driver.Conn
	loader *repouser.ClickHouseLoader
	writer *repouser.Writer
	nowUTC func() time.Time
}

var errRepoUserCommitUnavailable = fmt.Errorf("repo_user_commit native executor unavailable")

// NewRepoUserCommitExecutor fails closed on a nil connection, matching
// NewTeamWellbeingExecutor's construction-time policy: a refused executor
// simply never enters PartitionHandler's native family map, and
// repo_user_commit stays on the Python compatibility bridge for every
// partition until the worker restarts with a healthy connection.
func NewRepoUserCommitExecutor(conn driver.Conn) (*RepoUserCommitExecutor, error) {
	if conn == nil {
		return nil, errRepoUserCommitUnavailable
	}
	loader, err := repouser.NewClickHouseLoader(conn)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errRepoUserCommitUnavailable, err)
	}
	writer, err := repouser.NewWriter(conn)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errRepoUserCommitUnavailable, err)
	}
	return &RepoUserCommitExecutor{
		conn: conn, loader: loader, writer: writer,
		nowUTC: func() time.Time { return time.Now().UTC() },
	}, nil
}

// ComputeFamily implements NativeFamilyExecutor.
func (executor *RepoUserCommitExecutor) ComputeFamily(
	ctx context.Context, run Run, partition Partition,
) (int, error) {
	if executor == nil || executor.conn == nil || executor.loader == nil || executor.writer == nil {
		return 0, errRepoUserCommitUnavailable
	}
	if run.OrganizationID == "" || run.TargetDay.IsZero() {
		return 0, fmt.Errorf("%w: partition %s run has no organization or target day", ErrInvalidState, partition.ID)
	}

	// Validated before any ClickHouse round-trip -- a malformed durable
	// partition scope is a precondition failure, not a transient dependency
	// error, and must not spend a query proving that. parseRepositoryUUIDs
	// is shared with TeamWellbeingExecutor (wellbeing_native_executor.go).
	repoIDs, err := parseRepositoryUUIDs(partition.RepoIDs)
	if err != nil {
		return 0, fmt.Errorf("%w: partition %s repo_ids: %v", ErrInvalidState, partition.ID, err)
	}
	if len(repoIDs) == 0 {
		// No repositories in this partition: nothing to compute, and not an
		// error -- MaterializeScheduledFanout already terminalizes the
		// no_repositories case upstream.
		return 0, nil
	}

	dayStart := time.Date(run.TargetDay.UTC().Year(), run.TargetDay.UTC().Month(), run.TargetDay.UTC().Day(), 0, 0, 0, 0, time.UTC)
	dayEnd := dayStart.AddDate(0, 0, 1)
	windowStart := dayStart.AddDate(0, 0, -(repoUserCommitWindowDays - 1))

	// The instant of the first read, taken before it: the version of a repo_metrics_daily row that retires a key (below).
	snapshot := executor.nowUTC().UTC().Truncate(time.Second)
	commits, prs, reviews, err := executor.loader.LoadGitRows(ctx, run.OrganizationID, repoIDs, dayStart, dayEnd)
	if err != nil {
		return 0, err
	}
	windowCommits, err := executor.loader.LoadWindowCommitStats(ctx, run.OrganizationID, repoIDs, windowStart, dayEnd)
	if err != nil {
		return 0, err
	}
	bugItems, err := executor.loader.LoadBugWorkItems(ctx, run.OrganizationID, repoIDs, dayStart, dayEnd)
	if err != nil {
		return 0, err
	}

	mttrByRepo := repouser.MTTRByRepo(dayStart, bugItems)
	repairHoursByRepo := repouser.RepairHoursByRepo(dayStart, bugItems)
	reworkByRepo := make(map[uuid.UUID]float64, len(repoIDs))
	singleOwnerByRepo := make(map[uuid.UUID]float64, len(repoIDs))
	busFactorByRepo := make(map[uuid.UUID]int, len(repoIDs))
	giniByRepo := make(map[uuid.UUID]float64, len(repoIDs))
	for _, repoID := range repoIDs {
		if ratio := repouser.ReworkChurnRatio(repoID, windowCommits); ratio != nil {
			reworkByRepo[repoID] = *ratio
		}
		singleOwnerByRepo[repoID] = repouser.SingleOwnerFileRatio(repoID, windowCommits, 0.75, repouser.NoResolverNormalizeIdentity)
		busFactorByRepo[repoID] = repouser.BusFactor(repoID, windowCommits, 0.5)
		giniByRepo[repoID] = repouser.CodeOwnershipGini(repoID, windowCommits)
	}

	computedAt := executor.nowUTC()

	// Change failure rate (CHAOS-8981): the day's deployments, the incidents
	// that started on the day with their direct repository tie, and the
	// persisted via-deployment tier. The same clock reading is the mapping
	// as-of, as in the work_graph_edges family.
	deployments, err := LoadWorkGraphEdgeDeployments(ctx, executor.conn, run.OrganizationID, repoIDs, dayStart, dayEnd)
	if err != nil {
		return 0, err
	}
	startedIncidents, err := LoadIncidentsStarted(ctx, executor.conn, run.OrganizationID, repoIDs, dayStart, dayEnd, computedAt, nil)
	if err != nil {
		return 0, err
	}
	viaDeployment, err := LoadViaDeploymentIncidentLinks(ctx, executor.conn, run.OrganizationID, repoIDs, dayStart, dayEnd, computedAt)
	if err != nil {
		return 0, err
	}
	changeFailure, err := changeFailureCounts(ctx, deployments, startedIncidents, viaDeployment, run.OrganizationID, computedAt)
	if err != nil {
		return 0, err
	}
	storedChangeFailure, err := LoadStoredChangeFailureRepositories(ctx, executor.conn, run.OrganizationID, repoIDs, dayStart)
	if err != nil {
		return 0, err
	}
	var changeFailureTotal changefailure.Counts
	for _, counts := range changeFailure {
		changeFailureTotal = changeFailureTotal.Add(counts)
	}
	slog.Default().DebugContext(ctx, "metrics daily: change failure counts",
		"org_id", run.OrganizationID, "day", dayStart.Format(time.DateOnly), "partition_id", partition.ID,
		"repositories", len(changeFailure), "deployments", changeFailureTotal.Deployments,
		"failed_native", changeFailureTotal.FailedNative, "failed_heuristic", changeFailureTotal.FailedHeuristic,
		"failed_status", changeFailureTotal.FailedStatus, "status_known", changeFailureTotal.StatusKnown,
		"incidents_direct", changeFailureTotal.IncidentsDirect, "incidents_via_deployment", changeFailureTotal.IncidentsViaDeployment,
		"ambiguous_links", viaDeployment.Ambiguous, "stored_repositories", len(storedChangeFailure))

	result := repouser.Compute(
		dayStart, commits, prs, reviews, computedAt,
		repouser.DefaultNormalizeIdentity, 1000,
		mttrByRepo, reworkByRepo, singleOwnerByRepo, busFactorByRepo, giniByRepo,
	)
	repouser.ApplyChangeFailure(&result, dayStart, changeFailure, storedChangeFailure, computedAt)
	for i := range result.RepoMetrics {
		row := &result.RepoMetrics[i]
		row.BugRepairHoursSamples = repairHoursByRepo[row.RepoID]
		if !pooledSamplesFit(ctx, "repo_user_commit", run.OrganizationID, row.RepoID.String(), dayStart,
			max(len(row.PRSizeLOCSamples), len(row.BugRepairHoursSamples))) {
			row.PRSizeLOCSamples, row.BugRepairHoursSamples = nil, nil
			row.PooledSamplesOverCap = true
		}
	}
	// The rework ratio counts reviewed pull requests only, and only of a
	// provider that can store a changes-requested review. That capability is
	// the provider layer's declaration, asked for each repository's provider;
	// no provider is named here.
	repoProviders, err := LoadRepoProviders(ctx, executor.conn, run.OrganizationID, repoIDs)
	if err != nil {
		return 0, err
	}
	reworkSignal := make(map[uuid.UUID]bool, len(repoProviders))
	for repoID, provider := range repoProviders {
		reworkSignal[repoID] = providerfoundation.EmitsPullRequestReviewState(provider, providerfoundation.ReviewStateChangesRequested)
	}
	repouser.ApplyPRRework(&result, dayStart, prs, reworkSignal)
	var reworkTotal prrework.Counts
	for _, row := range result.RepoMetrics {
		if row.PRRework != nil {
			reworkTotal = reworkTotal.Add(*row.PRRework)
		}
	}
	slog.Default().DebugContext(ctx, "metrics daily: pull request rework counts",
		"org_id", run.OrganizationID, "day", dayStart.Format(time.DateOnly), "partition_id", partition.ID,
		"repositories", len(result.RepoMetrics), "repositories_with_provider", len(repoProviders),
		"merged", reworkTotal.Merged, "reviewed", reworkTotal.Reviewed, "rework", reworkTotal.Rework,
		"no_rework_signal", reworkTotal.NoSignal)

	repoRows, userRows, commitRows, err := executor.writer.WriteResult(ctx, result, run.OrganizationID)
	if err != nil {
		// codex sweep (CHAOS-5190 r3 follow-up, team-lead-requested):
		// WriteResult's OWN return values already correctly thread the true
		// partial count through every one of its three sequential-table
		// failure paths (repoRows on a userMetrics failure, repoRows+userRows
		// on a commitMetrics failure) -- but this call site used to discard
		// all of that with a bare `return 0, err`, exactly the class already
		// fixed in work_item_state/work_item/work_item_estimate/
		// work_graph_edges/ai_governance. A later table's failure after an
		// earlier one already landed rows must not read as a full refusal.
		return wrapRepoUserCommitPartialWrite(repoRows+userRows+commitRows, err)
	}
	changeFailureRows, err := executor.writer.WriteChangeFailure(ctx, result.ChangeFailure, run.OrganizationID)
	if err != nil {
		return wrapRepoUserCommitPartialWrite(repoRows+userRows+commitRows+changeFailureRows, fmt.Errorf("write change failure: %w", err))
	}
	// The stale-key rule of user_metrics_daily (CHAOS-9135): a (repository,
	// person) key of the day and of this partition's repositories that this
	// compute did not produce gets a row of zeros that carries the retraction
	// marker. The sorting key holds no team, so a key that was given to another
	// team is replaced by the row itself; only a key that is no longer produced
	// at all needs the row.
	produced := make([]staleKey, 0, len(result.UserMetrics))
	for _, row := range result.UserMetrics {
		produced = append(produced, staleKey{row.RepoID.String(), row.AuthorEmail})
	}
	repositories := make([][]string, 0, len(repoIDs))
	for _, repoID := range repoIDs {
		repositories = append(repositories, []string{repoID.String()})
	}
	superseded, err := supersedeStaleTeamKeys(ctx, executor.conn, teamkeytables.UserMetricsDaily, run.OrganizationID, dayStart,
		newStaleKeyScope(repositories...), produced, computedAt)
	total := repoRows + userRows + commitRows + changeFailureRows + superseded
	if err != nil {
		return wrapRepoUserCommitPartialWrite(total, fmt.Errorf("retract stale user_metrics_daily keys: %w", err))
	}
	// A repository of this partition whose stored repo_metrics_daily row of the day is live and that has no commit and no
	// pull request on the day now gets a row that retires the key, at the instant of the first read: the day then reads as
	// absent, never 0. A repository with no stored row gets nothing; only the partition's own repositories.
	producedRepos := make([]staleKey, 0, len(result.RepoMetrics))
	for _, row := range result.RepoMetrics {
		producedRepos = append(producedRepos, staleKey{row.RepoID.String()})
	}
	retired, err := supersedeStaleTeamKeys(ctx, executor.conn, teamkeytables.RepoMetricsDaily, run.OrganizationID, dayStart,
		newStaleKeyScope(repositories...), producedRepos, snapshot)
	total += retired
	if err != nil {
		return wrapRepoUserCommitPartialWrite(total, fmt.Errorf("retire stale repo_metrics_daily days: %w", err))
	}
	return total, nil
}

// wrapRepoUserCommitPartialWrite mirrors wrapAIGovernancePartialWrite's/
// wrapWorkGraphEdgesPartialWrite's exact shape: total == 0 returns the
// error unwrapped (nothing landed); total > 0 wraps ErrPartialWrite naming
// the true row count already durable across repo_metrics_daily/
// user_metrics_daily/commit_metrics.
func wrapRepoUserCommitPartialWrite(total int, err error) (int, error) {
	if total == 0 {
		return 0, err
	}
	return total, fmt.Errorf(
		"%w: repo_user_commit failed after %d row(s) already landed across repo_metrics_daily/user_metrics_daily/commit_metrics: %w",
		ErrPartialWrite, total, err)
}

var _ NativeFamilyExecutor = (*RepoUserCommitExecutor)(nil)
