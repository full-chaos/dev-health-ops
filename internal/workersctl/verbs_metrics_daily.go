package workersctl

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/cli"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
	"github.com/full-chaos/dev-health-ops/internal/jobs/repair"
	platformconfig "github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/google/uuid"
)

// dispatchMetrics handles `metrics daily-redrive` (CHAOS-4358): the operator
// entry point that repairs a daily-metrics run stranded because River
// discarded every daily_partition job it ever dispatched for it, and nothing
// else ever re-enqueues metrics.daily_dispatch for that run on its own.
//
// This deliberately bypasses joboperator.Service's Action/audit pipeline
// (Cancel/Retry's path) -- it is gated only by the operator boundary
// configureRuntime already applies to every workerctl command (exec access
// plus the database DSNs). See the PR's RISK-NOTES for why that scope limit was accepted
// here rather than adding a new Action end-to-end under time pressure.
func dispatchMetrics(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "remaining":
		return dispatchMetricsRemaining(ctx, runtime, args[1:], stdout, stderr)
	case "daily-start":
		return dispatchMetricsDailyStart(ctx, runtime, args[1:], stdout, stderr)
	case "testops-slot-recompute":
		return dispatchMetricsTestopsSlotRecompute(ctx, runtime, args[1:], stdout, stderr)
	case "daily-redrive":
		return dispatchMetricsDailyRedrive(ctx, runtime, args[1:], stdout, stderr)
	case "daily-blocked":
		return dispatchMetricsDailyBlocked(ctx, runtime, args[1:], stdout, stderr)
	case "daily-marker-backfill":
		return dispatchMetricsDailyMarkerBackfill(ctx, runtime, args[1:], stdout, stderr)
	case "daily-finalize":
		return dispatchMetricsDailyFinalize(ctx, runtime, args[1:], stdout, stderr)
	case "finalize-redrive":
		return dispatchMetricsFinalizeRedrive(ctx, runtime, args[1:], stdout, stderr)
	case "partition-recompute":
		return dispatchMetricsPartitionRecompute(ctx, runtime, args[1:], stdout, stderr)
	case "generation-repair":
		return dispatchMetricsGenerationRepair(ctx, runtime, args[1:], stdout, stderr)
	case "execution-repair":
		return dispatchMetricsExecutionRepair(ctx, runtime, args[1:], stdout, stderr)
	case "list-ambiguous-executions":
		return dispatchMetricsListAmbiguousExecutions(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// canonicalDedupedRepositoryIDs canonicalizes AND de-duplicates rawIDs
// (codex adversarial review round 3, P1). Both steps matter: canonicalizing
// alone (as an earlier fix already did) is not enough, because
// ManualDailyRunGeneration hashes this returned slice verbatim BEFORE
// daily.normalizeRepositoryPartitions deduplicates the persisted partition
// set downstream. `--repo-id R --repo-id R` used to mint a DIFFERENT
// generation than a single `--repo-id R`, even though both persist the
// identical single-repository partition -- and because a repository-scoped
// request skips StartManualDailyRun's cross-generation coverage check
// entirely (that check is deferred-discovery-only by design), the two
// generations dispatched two independent, genuinely duplicate computations
// of the same (org, day, repo) scope.
func canonicalDedupedRepositoryIDs(rawIDs []string) ([]daily.RepositoryID, error) {
	seen := make(map[daily.RepositoryID]struct{}, len(rawIDs))
	repositoryIDs := make([]daily.RepositoryID, 0, len(rawIDs))
	for _, id := range rawIDs {
		canonical, err := canonicalUUID(id)
		if err != nil {
			return nil, err
		}
		repositoryID := daily.RepositoryID(canonical)
		if _, duplicate := seen[repositoryID]; duplicate {
			continue
		}
		seen[repositoryID] = struct{}{}
		repositoryIDs = append(repositoryIDs, repositoryID)
	}
	return repositoryIDs, nil
}

// dispatchMetricsDailyStart handles `metrics daily-start` (CHAOS-5055): the
// operator entry point that dispatches a daily-metrics run for one
// (organization, day-range[, repository set]) through the SAME StartRunTx
// coordinator transaction the post-sync and fixed-schedule fanout paths use.
// This is the intended replacement for `dev-hops metrics daily`/`rebuild`
// calling run_daily_metrics_job directly: that bare-Python path never passed
// skip_families the way worker_metrics.py's own bridge call does, so it
// recomputed AND rewrote every native family (file_hotspots included -- a
// SUM-aggregated, non-dedup table) on top of whatever the worker had already
// written for the same scope. Dispatching through the worker instead means
// the worker decides the native/bridge split, exactly as it does for every
// other trigger source.
func dispatchMetricsDailyStart(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics daily-start")
	org := flags.String("org", "", "organization id (uuid)")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	day := flags.String("day", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC) -- defaults to --day for a single day")
	var repoIDs stringList
	flags.Var(&repoIDs, "repo-id", "repository uuid to scope this run to (repeatable); omit for every org repository (deferred discovery, same as the fixed-schedule fanout)")
	rerunTag := flags.String("rerun-tag", "", "optional tag (1-32 characters of A-Z a-z 0-9 . _ -) that is part of the run generation: the same tag for the same org, day and repository set starts nothing a second time, a new tag starts a new run for a day that already has one (a recompute after a data repair)")
	var excludeFamilies []string
	flags.Func("exclude-family", "optional family the run leaves out; the only value is testops_test: the run computes every other family and leaves the stored rows of testops_test as they are (the scope is part of the run generation)", func(value string) error {
		excludeFamilies = append(excludeFamilies, value)
		return nil
	})
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	rerunTagSet := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "rerun-tag" {
			rerunTagSet = true
		}
	})
	if rerunTagSet && !daily.ValidRerunTag(*rerunTag) {
		return writeError(stderr, "invalid_request")
	}
	excludeTestopsTest := len(excludeFamilies) == 1
	if len(excludeFamilies) > 1 || (excludeTestopsTest && excludeFamilies[0] != daily.ExcludeTestopsTestFamily) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, code := resolveOrgFlag(runtime, *org, *orgStdin, stderr)
	if code != 0 {
		return code
	}
	*org = canonicalOrg
	fromDay, err := time.Parse("2006-01-02", *day)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toRaw := *to
	if toRaw == "" {
		toRaw = *day
	}
	toDay, err := time.Parse("2006-01-02", toRaw)
	if err != nil || toDay.Before(fromDay) {
		return writeError(stderr, "invalid_request")
	}
	// Reuses `metrics remaining start`'s own range bound (manualBackfillMaxDays,
	// 31): both are operator-triggered day-range fanouts over the same
	// per-day StartRunTx-style dispatch shape, so a single mistyped year
	// cannot silently create a month's worth of runs beyond that either.
	if int(toDay.Sub(fromDay).Hours()/24)+1 > manualBackfillMaxDays {
		return writeError(stderr, "invalid_request")
	}
	repositoryIDs, err := canonicalDedupedRepositoryIDs(repoIDs)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		results, err := startDailyDaysExcluding(ctx, store, publisher, *org, fromDay, toDay, repositoryIDs, *rerunTag, rerunTagSet, excludeTestopsTest)
		if errors.Is(err, daily.ErrDayAlreadyCovered) {
			// A clean, distinguishable code (codex adversarial review round
			// 2, P1) rather than the generic operator_request_failed
			// writeServiceError would otherwise report -- an operator
			// re-running `metrics daily` over a range needs to see WHICH
			// day was already covered by a different trigger, not just
			// that the range as a whole failed partway through.
			return writeError(stderr, "already_covered")
		}
		if err != nil {
			return writeServiceError(stderr, err)
		}
		result := dailyStartResult(*rerunTag, rerunTagSet, results, len(repositoryIDs) == 0)
		if excludeTestopsTest {
			result["exclude_family"] = daily.ExcludeTestopsTestFamily
		}
		return writeResult(stdout, stderr, result)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyStart, "organization", *org, !*orgStdin, perform)
}

// manualDailyStarter is the part of daily.PostgresStore that
// `metrics daily-start` calls once per day.
type manualDailyStarter interface {
	StartManualDailyRun(
		ctx context.Context, organizationID, day, generation string,
		repositoryIDs []daily.RepositoryID, publisher daily.RunPublisher,
	) (daily.ManualDailyRunOutcome, error)
	StartManualDailyRerun(
		ctx context.Context, organizationID, day, generation string,
		repositoryIDs []daily.RepositoryID, publisher daily.RunPublisher, rerunTag string,
	) (daily.ManualDailyRunOutcome, error)
}

// startDailyDays starts one manual daily run per day of [fromDay, toDay]. The
// rerun tag (when set) is part of every day's generation. It stops at the first
// error and returns the days started before it.
func startDailyDays(
	ctx context.Context, starter manualDailyStarter, publisher daily.RunPublisher, org string,
	fromDay, toDay time.Time, repositoryIDs []daily.RepositoryID, rerunTag string, rerunTagSet bool,
) ([]daily.ManualDailyRunOutcome, error) {
	return startDailyDaysExcluding(ctx, starter, publisher, org, fromDay, toDay, repositoryIDs, rerunTag, rerunTagSet, false)
}

// startDailyDaysExcluding is startDailyDays for a call that may leave testops_test out: the exclusion is part of every day's
// generation (daily.ManualDailyExcludeTestopsTestGeneration).
func startDailyDaysExcluding(
	ctx context.Context, starter manualDailyStarter, publisher daily.RunPublisher, org string,
	fromDay, toDay time.Time, repositoryIDs []daily.RepositoryID, rerunTag string, rerunTagSet, excludeTestopsTest bool,
) ([]daily.ManualDailyRunOutcome, error) {
	var results []daily.ManualDailyRunOutcome
	for cursor := fromDay; !cursor.After(toDay); cursor = cursor.AddDate(0, 0, 1) {
		dayString := cursor.Format("2006-01-02")
		generation := daily.ManualDailyRerunGeneration(org, dayString, repositoryIDs, rerunTag)
		if excludeTestopsTest {
			generation = daily.ManualDailyExcludeTestopsTestGeneration(org, dayString, repositoryIDs, rerunTag)
		}
		var (
			outcome daily.ManualDailyRunOutcome
			err     error
		)
		if rerunTagSet {
			outcome, err = starter.StartManualDailyRerun(ctx, org, dayString, generation, repositoryIDs, publisher, rerunTag)
		} else {
			outcome, err = starter.StartManualDailyRun(ctx, org, dayString, generation, repositoryIDs, publisher)
		}
		if rerunTagSet {
			logRerunOutcome(ctx, rerunTag, dayString, outcome, err)
		}
		if err != nil {
			return results, err
		}
		results = append(results, outcome)
	}
	return results, nil
}

// dailyStartResult is the output of `metrics daily-start`. Only a tagged call
// changes the shape: the plain call prints exactly what it printed before the
// option existed. deferred_discovery is true when no --repo-id was given: the
// run(s) cover every org repository, resolved later by the worker from live
// ClickHouse identity, not this command's own (possibly stale) view of the
// org's repository set.
func dailyStartResult(tag string, tagSet bool, results []daily.ManualDailyRunOutcome, deferredDiscovery bool) map[string]any {
	if !tagSet {
		return map[string]any{"days": results, "deferred_discovery": deferredDiscovery}
	}
	return taggedDailyStartResult(tag, results, deferredDiscovery)
}

// taggedDailyStartResult is the output of a tagged call: the plain fields of
// each day plus whether this call started it.
func taggedDailyStartResult(tag string, results []daily.ManualDailyRunOutcome, deferredDiscovery bool) map[string]any {
	days := make([]map[string]any, 0, len(results))
	for _, outcome := range results {
		day := map[string]any{
			"Day": outcome.Day, "RunID": outcome.RunID, "Generation": outcome.Generation,
			"started": !outcome.AlreadyStarted,
		}
		if outcome.CoveredDayOverriddenBy != "" {
			day["covered_day_overridden_by"] = outcome.CoveredDayOverriddenBy
		}
		days = append(days, day)
	}
	return map[string]any{"days": days, "rerun_tag": tag, "deferred_discovery": deferredDiscovery}
}

// logRerunOutcome is the loud line of a tagged `metrics daily-start` day: one
// line when a rerun run is started, one when the same tag finds the run
// already there (nothing started), one with the reason when a guard refuses.
// A one-shot CLI has no metrics endpoint to scrape (see the note on
// dispatchMetricsRemaining), so the signal is this line, the result JSON and
// the durable run row (generation hashed from the tag) plus the audit row.
// The organization id is never logged (--org-stdin rule).
func logRerunOutcome(ctx context.Context, tag, day string, outcome daily.ManualDailyRunOutcome, err error) {
	attrs := []slog.Attr{slog.String("rerun_tag", tag), slog.String("day", day)}
	switch {
	case errors.Is(err, daily.ErrDayAlreadyCovered):
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun refused",
			append(attrs, slog.String("reason", "already_covered"))...)
	case err != nil:
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun refused",
			append(attrs, slog.String("reason", "start_failed"), slog.Any("error", err))...)
	case outcome.CoveredDayOverriddenBy != "":
		// The tag lifted the coverage check: say which run covered the day.
		slog.Default().LogAttrs(ctx, slog.LevelWarn, "dho workers: metrics daily-start rerun admitted on a covered day",
			append(attrs, slog.String("run_id", outcome.RunID), slog.String("overrides_run_id", outcome.CoveredDayOverriddenBy),
				slog.Bool("already_started", outcome.AlreadyStarted))...)
	case outcome.AlreadyStarted:
		slog.Default().LogAttrs(ctx, slog.LevelInfo, "dho workers: metrics daily-start rerun already started, nothing new",
			append(attrs, slog.String("run_id", outcome.RunID))...)
	default:
		slog.Default().LogAttrs(ctx, slog.LevelInfo, "dho workers: metrics daily-start rerun started",
			append(attrs, slog.String("run_id", outcome.RunID))...)
	}
}

// dispatchMetricsDailyBlocked handles `metrics daily-blocked` (CHAOS-5040):
// the read-only operator view of runs that can never reach finalize. It
// writes nothing -- there is deliberately no --repair here, because the only
// safe way out is `metrics daily-redrive`, which requires the operator to
// state what they verified first.
//
// "blocked_runs" is the level the CHAOS-5041 alert names as its
// human-checkable counterpart: the marked/cleared metrics are counters (a
// per-organization pass cannot correctly SET a fleet-wide gauge), so the
// alert fires on increase(..._marked_total[24h]) > 0 and an operator answers
// "how many right now" with this command.
func dispatchMetricsDailyBlocked(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-blocked")
	org := flags.String("org", "", "organization id (uuid)")
	limit := flags.Int("limit", 0, "maximum runs to list (default: the sweep limit)")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if code, ok := authorizeRead(ctx, runtime, stderr, "daily_metrics_run", *org); !ok {
		return code
	}
	if runtime.pools == nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	store, err := daily.NewPostgresStore(runtime.pools.Domain)
	if err != nil {
		return writeError(stderr, "operator_backend_unavailable")
	}
	blocked, err := store.BlockedRuns(ctx, *org, *limit)
	if err != nil {
		return writeServiceError(stderr, err)
	}
	runs := make([]map[string]any, 0, len(blocked))
	for _, run := range blocked {
		runs = append(runs, map[string]any{
			"run_id":     run.RunID,
			"target_day": run.TargetDay.UTC().Format("2006-01-02"),
			"blocked_at": run.BlockedAt.UTC().Format(time.RFC3339),
			"reason":     run.Reason,
			// The bounded failure_reason values on the failed_permanent
			// partitions -- what actually refused, not just that something
			// did.
			"partition_failure_reasons": run.FailureReasons,
			// How much real output a redrive would recompute. Families whose
			// readers SUM raw rows rather than deduplicating by computed_at
			// inflate on a duplicate write, so this is the number that
			// decides whether a redrive is safe.
			"failed_permanent_partitions": run.PermanentPartitions,
			"succeeded_partitions":        run.SucceededPartitions,
			"failed_partitions":           run.FailedPartitions,
		})
	}
	return writeResult(stdout, stderr, map[string]any{
		"blocked_runs": len(runs),
		"runs":         runs,
	})
}

// finalizeRedriveWritesMarker reports whether a finalize-redrive pass can append
// a run marker: only a real (not dry-run) reset of a succeeded run does.
func finalizeRedriveWritesMarker(dryRun, includeSucceeded bool) bool {
	return !dryRun && includeSucceeded
}

// attachRunMarker opens ClickHouse and gives the store the CHAOS-8710 run
// marker writer. A verb that reopens a succeeded run needs it: the reopen
// appends 'reopened' first and is refused when that append fails.
func attachRunMarker(
	ctx context.Context, runtime *operatorRuntime, store *daily.PostgresStore, stderr io.Writer,
) (func(), int) {
	markerStore, closeConn, err := openRunMarkerStore(ctx, runtime, stderr)
	if err != nil {
		return nil, writeRunMarkerStoreError(stderr, err)
	}
	store.SetRunMarkerWriter(markerStore)
	store.SetRunMarkerReader(markerStore)
	return closeConn, 0
}

// writeRunMarkerStoreError keeps the stable operator_backend_unavailable code
// and adds the setting openRunMarkerStore connects with and the redacted
// cause, so a process whose CLICKHOUSE_URI does not reach ClickHouse says so.
func writeRunMarkerStoreError(stderr io.Writer, err error) int {
	payload := struct {
		Error struct {
			Code   string `json:"code"`
			DSNKey string `json:"dsn_key"`
			Detail string `json:"detail"`
		} `json:"error"`
	}{}
	payload.Error.Code = "operator_backend_unavailable"
	payload.Error.DSNKey = "CLICKHOUSE_URI"
	payload.Error.Detail = logging.RedactText(err.Error())
	_ = json.NewEncoder(stderr).Encode(payload)
	return cli.ExitFailure
}

func openRunMarkerStore(
	ctx context.Context, runtime *operatorRuntime, stderr io.Writer,
) (*daily.ClickHouseRunMarkerStore, func(), error) {
	if runtime.lookup == nil {
		return nil, nil, errors.New("operator lookup unavailable")
	}
	dsn, err := resolveDSNRequired("CLICKHOUSE_URI", platformconfig.ClickHouseSpec, runtime.lookup)
	if err != nil {
		return nil, nil, err
	}
	logResolvedDatabase(stderr, runtime.lookup, platformconfig.ClickHouseSpec, "clickhouse", dsn)
	conn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(dsn.Reveal()))
	if err != nil {
		return nil, nil, err
	}
	markerStore, err := daily.NewClickHouseRunMarkerStore(conn)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return markerStore, func() { _ = conn.Close() }, nil
}

// dispatchMetricsDailyMarkerBackfill handles `metrics daily-marker-backfill`
// (CHAOS-8710): makes the ClickHouse daily_metrics_run_marker agree with
// Postgres daily_metrics_runs for one organization and a day range. It is a
// verb and not a migration because a ClickHouse migration cannot read
// Postgres, and because the same pass repairs a day whose live append failed.
// Idempotent: a second pass appends nothing. It writes ClickHouse marker rows
// only and changes no Postgres state besides its audit row: a real pass
// needs --reason and --correlation-id and runs as one audited operator
// write; --dry-run needs the same authority and writes no row.
func dispatchMetricsDailyMarkerBackfill(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-marker-backfill")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	dryRun := flags.Bool("dry-run", false, "report what a real pass would append without writing")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	parsedOrg, err := uuid.Parse(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	// One spelling of the organization reaches the marker path.
	canonicalOrg := parsedOrg.String()
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		markerStore, closeConn, err := openRunMarkerStore(ctx, runtime, stderr)
		if err != nil {
			return writeRunMarkerStoreError(stderr, err)
		}
		defer closeConn()
		store.SetRunMarkerWriter(markerStore)
		store.SetRunMarkerReader(markerStore)
		outcome, err := store.BackfillRunMarkers(ctx, canonicalOrg, fromDay, toDay, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{"marker_backfill": outcome, "dry_run": *dryRun})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsDailyMarkerBackfill, "organization", canonicalOrg, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyMarkerBackfill, "organization", canonicalOrg, perform)
}

// dispatchMetricsDailyFinalize handles `metrics daily-finalize` (CHAOS-4389):
// the operator entry point that repairs a daily-metrics run stranded because
// River discarded the ONE metrics.daily_finalize job CompletePartition ever
// enqueues for it (fixed idempotency key, permanently deduped by the
// outbox), leaving the run status='running' forever despite 100% of its
// partitions having succeeded. Exactly one of --run/--all-complete selects
// the scope: --run repairs one named run; --all-complete sweeps every
// organization for runs in this exact stranded shape (bounded by --limit)
// and redrives each one found. Mirrors `metrics daily-redrive`'s shape
// (the configureRuntime operator boundary, --review-evidence required,
// quiet flags, JSON result) and, like it,
// deliberately bypasses joboperator.Service's Action/audit pipeline.
//
// CHAOS-4409: a run's finalize ledger row (metric_compatibility_executions,
// worker_kind='daily', operation='finalize') can be stuck 'ambiguous' or
// stuck-'executing' the exact same way a partition row can -- the api
// process that owned the original finalize claim died before any exception
// handler ran, or a progress-having finalize failure never got a human
// /repair call. Before CHAOS-4409, this command republished a fresh
// metrics.daily_finalize job straight into that wall: ClaimFinalize->
// Finalize reaches the Python bridge fine, but _reserve_execution refuses
// the IDENTICAL execution identity 409 ambiguous_refused forever, because
// nothing had ever repaired the finalize row specifically (the bridge's own
// bulk-redrive endpoint only ever selected operation='partition' rows).
// Prod evidence: 13 daily_metrics_runs stuck in exactly the CHAOS-4389
// stranded shape whose finalize ledger row was the thing actually blocking
// them -- `daily-finalize --run` answered JobCancelError ambiguous_refused
// on every one, forever. This now calls the SAME bulk-redrive endpoint
// `daily-redrive` already calls for partitions (CHAOS-4304's ordering
// requirement applies identically here: the ledger repair MUST land before
// any finalize job publishes, not after) and aborts on the same
// skipped_claim_active>0 signal daily-redrive already treats as unsafe to
// proceed past.
func dispatchMetricsDailyFinalize(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics daily-finalize")
	run := flags.String("run", "", "single daily_metrics_runs id (uuid) to finalize")
	allComplete := flags.Bool("all-complete", false, "sweep every organization for runs status='running' with 100% partitions succeeded whose finalize was NEVER attempted (finalization_status='pending'), and redrive each one found -- see --run for a run whose finalize already ran at least once")
	limit := flags.Int("limit", 0, "max runs one --all-complete sweep pass redrives (default 500)")
	// codex review round 3 on daily-redrive (CHAOS-4358) established the bar
	// this mirrors: an operator authorizing a repeat execution must state in
	// their own words what they verified, no default, no generic hardcoded
	// string. Finalize is not a mechanical retry either -- the finalize-scope
	// native families (ic_finalize and its siblings; CHAOS-3092 PR-A' deleted
	// the CompatibilityExecutor.Finalize call this comment used to name)
	// write user_metrics_daily/ic_landscape_rolling_30d directly, so the
	// evidence an operator should state here is that the ORIGINAL finalize
	// never durably wrote (e.g. no completion fence, no rows for the run's
	// target_day yet) rather than the partition-redrive concern about
	// per-row output_evidence.
	//
	// codex review (CHAOS-4389, P1): finalization_status='failed' does NOT
	// mean finalize never ran -- FinalizeHandler.Work sets it both when the
	// native finalize families themselves failed AND when they SUCCEEDED (writing real
	// user_metrics_daily/compounding_risk_daily/team_cognitive_load_daily
	// rows) but the bookkeeping CompleteFinalize write failed afterward.
	// --all-complete's bulk sweep only ever redrives the provably-safe
	// 'pending' (never attempted) subset for exactly this reason; a run
	// whose finalize was already claimed at least once needs a human to
	// name it individually with --run, after actually checking whether it
	// already wrote real output -- mirrors `daily-redrive`'s own split
	// between its bulk retry_safe path and confirm_succeeded's
	// single-execution-only endpoint.
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: what you verified before authorizing a repeat finalize -- for --run, state whether the run's finalize already wrote real output (e.g. \"confirmed all partitions succeeded and no user_metrics_daily/ic_landscape_rolling_30d/compounding_risk_daily rows exist yet for this run's target_day -- the prior metrics.daily_finalize job never reached CompleteFinalize\"); for --all-complete, why this sweep is authorized now (--all-complete never touches a run whose finalize already ran at least once, regardless of this text)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	hasRun := strings.TrimSpace(*run) != ""
	if hasRun == *allComplete {
		// Exactly one of --run/--all-complete must be set: neither named a
		// scope, or both did and this command cannot tell which one governs.
		return writeError(stderr, "invalid_request")
	}
	if hasRun {
		parsedRun, err := uuid.Parse(*run)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		// codex review (P2, round 2): uuid.Parse accepts uppercase/mixed-case
		// input, but jobcontract.MarshalCanonical rejects a non-lowercase
		// domain id -- passing the raw (possibly uppercase) *run through
		// would pass this validation and then fail later inside
		// PublishRedriveFinalizeTx, turning a legitimately valid --run into
		// a confusing publish-time error instead of a repair. Canonicalize
		// once, here, so every downstream use (the DB query, the envelope)
		// sees the same lowercase string.
		canonicalRun := parsedRun.String()
		run = &canonicalRun
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		var candidates []string
		if hasRun {
			candidates = []string{*run}
		} else {
			// CHAOS-4405 (team-lead escalation, 2026-08-28): close the residual
			// silent-exclusion gap before scanning for stranded runs -- a
			// finalize-redrive event whose published River job was
			// discarded/cancelled (or never reached River at all) before
			// ClaimFinalize ever ran for it stays 'open' forever otherwise,
			// permanently excluding its run from the scan below. Only this
			// branch runs it: --run never consults FindStrandedFinalizeRuns or
			// this table's exclusion at all, so it has nothing to reconcile.
			// riverSchema is resolved directly from the env var here (matching
			// configureRuntime's own default) rather than threading a new field
			// through operatorRuntime, since this is the ONLY call site that
			// needs it.
			riverSchema := os.Getenv("RIVER_DATABASE_SCHEMA")
			if strings.TrimSpace(riverSchema) == "" {
				riverSchema = "river"
			}
			if _, err := store.ReconcileOrphanedFinalizeRedriveRuns(ctx, runtime.pools.QueueControl, riverSchema); err != nil {
				return writeServiceError(stderr, err)
			}
			candidates, err = store.FindStrandedFinalizeRuns(ctx, *limit)
			if err != nil {
				return writeServiceError(stderr, err)
			}
		}
		// CHAOS-4409: repair the named candidate's finalize ledger row BEFORE
		// publishing anything -- see this function's own doc comment for why
		// the ordering matters (a stuck row answers ambiguous_refused the
		// instant the redriven job reaches it, permanently, undoing this same
		// pass). ledgerRepair/abort are reported/checked the identical way
		// daily-redrive already does for its partition-ledger repair.
		//
		// codex review (round 1, P1): this ONLY ever runs for --run, mirroring
		// RedriveStrandedFinalize's own allowPriorAttempt=hasRun boundary
		// exactly. FindStrandedFinalizeRuns' candidates (--all-complete's own
		// input) deliberately include 'failed'/expired-running runs for
		// VISIBILITY, not redrive -- RedriveStrandedFinalize below already
		// refuses to publish for any of them. Repairing their ledger rows
		// anyway (the pre-fix behavior) would authorize retry_authorized for a
		// run --all-complete itself never touches, letting some LATER
		// unrelated call redrive it without an operator ever having reviewed
		// that specific run's output -- exactly the shape --all-complete's own
		// 'pending'-only safety split exists to prevent. A truly
		// never-attempted 'pending' run cannot have a stuck ledger row in the
		// first place (ClaimFinalize never claimed this generation to attempt
		// Finalize() at all), so --all-complete loses no real repair capacity
		// here -- only the unauthorized side effect.
		ledgerRepair := map[string]any{"repaired": 0, "skipped_claim_active": 0}
		if hasRun {
			var abort bool
			redrive, redriveErr := ledgerRedriverFor(ctx, runtime)
			if redriveErr != nil {
				return writeRepairSetupError(stderr, redriveErr)
			}
			ledgerRepair, abort, err = finalizeLedgerRepairGate(ctx, redrive, candidates, *reviewEvidence)
			if err != nil {
				return writeError(stderr, "ledger_repair_unavailable")
			}
			if abort {
				return writeResult(stdout, stderr, map[string]any{
					"candidates":    candidates,
					"ledger_repair": ledgerRepair,
					"finalize":      nil,
					"status":        "ledger_repair_incomplete_retry_after_claims_settle",
				})
			}
		}
		// allowPriorAttempt = hasRun: a specific --run is an explicit, reviewed,
		// single-target operator action that MAY authorize redriving a run whose
		// finalize already ran at least once; --all-complete's bulk sweep never
		// does, regardless of --review-evidence's text (see the flag's own help
		// and RedriveStrandedFinalize's doc comment for why).
		outcome, err := store.RedriveStrandedFinalize(ctx, publisher, candidates, uuid.NewString(), hasRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"candidates":    candidates,
			"ledger_repair": ledgerRepair,
			"finalize":      outcome,
		})
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyFinalize, "daily_metrics_run", scopeOrAll(strings.TrimSpace(*run)), perform)
}

// finalizeLedgerRepairGate repairs the compatibility-bridge finalize ledger
// for candidates and reports whether the caller must abort rather than
// proceed to republish (CHAOS-4409) -- pulled out of
// dispatchMetricsDailyFinalize as its own function, mirroring
// ledgerRepairWasIncomplete's own reasoning, so the gating decision is unit
// testable against a mock bridge without needing a real Postgres store.
func finalizeLedgerRepairGate(
	ctx context.Context, redrive ledgerRedriver, candidates []string, reviewEvidence string,
) (ledgerRepair map[string]any, abort bool, err error) {
	// "finalize" (codex review, round 1, P1): this call's review_evidence is
	// about finalize output, never partition output -- it must never repair
	// an unrelated partition ledger row under the DailyMetricsRedriveRequest
	// default. See that field's own doc comment.
	ledgerRepair, err = redriveDailyMetricsLedger(ctx, redrive, candidates, reviewEvidence, "finalize")
	if err != nil {
		return nil, false, err
	}
	return ledgerRepair, ledgerRepairWasIncomplete(ledgerRepair), nil
}

// dispatchMetricsFinalizeRedrive handles `metrics finalize-redrive`
// (CHAOS-4405): the historical-backfill operator entry point that re-runs
// metrics.daily_finalize for one organization across [--from, --to], one
// calendar day at a time. Distinct from `daily-finalize` (CHAOS-4389, which
// only ever repairs a run still stuck non-terminal): this command's whole
// point is to re-execute a day's finalize AFTER it already completed,
// because run_daily_metrics_finalize now also writes
// compounding_risk_daily(scope='team') and team_cognitive_load_daily
// (CHAOS-4399, #1963) -- a day finalized before that landed has zero rows
// in either table and needs finalize re-run purely to backfill them.
//
// --include-succeeded defaults true (this verb exists specifically to touch
// already-succeeded days); pass --include-succeeded=false to restrict this
// pass to the same safe never-attempted/failed/expired-lease subset
// `daily-finalize --all-complete` uses, scoped to this org+day-range --
// useful as a dry run of the eligibility scan before authorizing the
// state-mutating succeeded case. See RedriveFinalizeForRange's doc comment
// for exactly why an already-'succeeded' row needs a transient state reset
// (not a bare republish) to reach FinalizeHandler.Work again at all.
func dispatchMetricsFinalizeRedrive(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics finalize-redrive")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	includeSucceeded := flags.Bool("include-succeeded", true, "also redrive a day whose run already reached status='succeeded' -- the whole point of this verb; set false to restrict to the never-attempted/failed/expired-lease subset")
	// codex review round 3 on daily-redrive (CHAOS-4358) established the bar
	// every operator-authorized repeat execution in this CLI mirrors: state
	// in your own words what you verified, no default, no generic hardcoded
	// string. This verb is the most consequential of the three (it
	// deliberately re-executes a day that already completed, across a
	// potentially wide date range), so the bar applies here too, not just
	// to the narrower single-run daily-finalize --run case. Not required
	// under --dry-run: a preview makes no durable write, so there is
	// nothing yet to justify.
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: why this historical re-run is authorized (e.g. \"CHAOS-4405: backfilling compounding_risk_daily(team)/team_cognitive_load_daily for days finalized before #1963 landed the team-aggregation write\")")
	// Team-lead's approval condition (4): list days + current state before
	// any write. Computes and reports the identical eligibility scan a real
	// pass would, under the identical row lock, but every transaction it
	// opens is rolled back, never committed -- see
	// RedriveFinalizeForRange's dryRun doc comment.
	dryRun := flags.Bool("dry-run", false, "report what a real pass would do (which days, which runs, which would need a terminal-state reset) without writing anything -- no reset, no provenance row, no publish")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		nonce := ""
		if !*dryRun {
			nonce = uuid.NewString()
		}
		// Only a reset of a succeeded run writes a marker, and that happens
		// only with --include-succeeded, so ClickHouse is opened (and its
		// credential read) only on that path.
		if finalizeRedriveWritesMarker(*dryRun, *includeSucceeded) {
			closeMarker, code := attachRunMarker(ctx, runtime, store, stderr)
			if code != 0 {
				return code
			}
			defer closeMarker()
		}
		outcome, err := store.RedriveFinalizeForRange(ctx, publisher, *org, fromDay, toDay, nonce, *includeSucceeded, *reviewEvidence, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"finalize_redrive": outcome,
			"dry_run":          *dryRun,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsFinalizeRedrive, "organization", *org, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsFinalizeRedrive, "organization", *org, perform)
}

// dispatchMetricsGenerationRepair handles `metrics generation-repair`
// (CHAOS-10072): restores the scheduled fan-out generation of runs the
// pre-CHAOS-4442 finalize redrive rewrote to "redrive:<nonce>". A row is
// rewritten only when its run id proves the original generation; every other
// row is counted and left alone. Idempotent. Audited under the
// finalize-redrive action: the damage and its repair are the same family.
// Telemetry: dho is a one-shot CLI with no exporter (as with the remaining
// backfill counter above), so the dev_health_generation_repair_* counters are
// not observed here; the Warn failure line and the Info partial line carry
// the counter name in their "metric" attribute and are the telemetry.
func dispatchMetricsGenerationRepair(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics generation-repair")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	dryRun := flags.Bool("dry-run", false, "report which rows a real pass would restore, and which cannot be proven, without writing")
	budget := flags.Duration("timeout", 10*time.Minute, "time budget of this pass (at most 1h); when it ends the command exits 0 with generation_repair.partial=true and resume_from, and a rerun with --from set to resume_from continues")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) || *budget <= 0 || *budget > time.Hour {
		return writeError(stderr, "invalid_request")
	}
	parsedOrg, err := uuid.Parse(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg := parsedOrg.String()
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil || toDay.Before(fromDay) {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		budgetCtx, cancelBudget := context.WithTimeout(ctx, *budget)
		defer cancelBudget()
		outcome, err := store.RepairLegacyRedriveGenerations(budgetCtx, canonicalOrg, fromDay, toDay, *dryRun, *mutation.reason)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{"generation_repair": outcome, "dry_run": *dryRun})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsFinalizeRedrive, "organization", canonicalOrg, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsFinalizeRedrive, "organization", canonicalOrg, perform)
}

// dispatchMetricsPartitionRecompute handles `metrics partition-recompute`
// (CHAOS-4459): the operator entry point that repairs the class
// `daily-redrive`/`finalize-redrive` cannot touch -- a daily_metrics_run
// whose partitions are ALL status='succeeded' (the ledger reports the day
// complete) but whose family output was computed under a writer that is now
// known to have been wrong (CHAOS-4341: the native repo_user_commit
// executor wrote org_id="" on repo_metrics_daily/user_metrics_daily/
// commit_metrics before PR #1960 -- historical partitions computed under
// the old writer stay wrong forever, since a 'succeeded' partition is never
// dispatchable again through any existing path). Mirrors
// `metrics finalize-redrive`'s command shape exactly (the configureRuntime
// operator boundary, --review-evidence required unless
// --dry-run, quiet invalid_request on any malformed input).
//
// --family is restricted to daily.SupportedPartitionRecomputeFamilies --
// see that var's doc comment for why the reset itself recomputes every
// family in the partition, not just the named one, and why --family is
// audit/intent scoping rather than a real narrowing of the blast radius.
func dispatchMetricsPartitionRecompute(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics partition-recompute")
	org := flags.String("org", "", "organization id (uuid)")
	orgStdin := flags.Bool("org-stdin", false, orgStdinUsage)
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	family := flags.String("family", "", "metrics.daily family this recompute is repairing (supported: repo_user_commit) -- recorded for audit; every family in the partition is recomputed, not just this one (see docs)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: why this historical re-run is authorized (e.g. \"CHAOS-4459: org-scoped commit_metrics/repo_metrics_daily/user_metrics_daily rows are 0 for this day because the partition succeeded under the pre-#1960 writer that stamped org_id=''\")")
	dryRun := flags.Bool("dry-run", false, "report what a real pass would do (which days, which runs would be reset) without writing anything -- no reset, no provenance row, no publish")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if *orgStdin {
		stdinOrg, code := resolveOrgFlag(runtime, *org, true, stderr)
		if code != 0 {
			return code
		}
		*org = stdinOrg
	} else if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(daily.SupportedPartitionRecomputeFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		nonce := ""
		if !*dryRun {
			nonce = uuid.NewString()
		}
		if !*dryRun {
			closeMarker, code := attachRunMarker(ctx, runtime, store, stderr)
			if code != 0 {
				return code
			}
			defer closeMarker()
		}
		outcome, err := store.RedrivePartitionsForRange(ctx, publisher, *org, fromDay, toDay, nonce, *family, *reviewEvidence, *dryRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"partition_recompute": outcome,
			"dry_run":             *dryRun,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsPartitionRecompute, "organization", *org, perform)
	}
	return auditedWriteWith(ctx, runtime, stderr, mutation, joboperator.ActionMetricsPartitionRecompute, "organization", *org, !*orgStdin, perform)
}

const dailyMetricsRedriveMaxRunIDsPerRequest = repair.MaxRedriveRuns

// ledgerRedriver authorises retries for stranded daily ledger rows; production
// runs it on the coordinator pool (repair.RedriveDaily).
type ledgerRedriver func(ctx context.Context, request repair.RedriveRequest) (repair.RedriveResult, error)

// ledgerRedriverFor binds the bulk redrive to the coordinator pool: the role
// the operator verbs run as, which alone holds the ledger repair grants.
func ledgerRedriverFor(ctx context.Context, runtime *operatorRuntime) (ledgerRedriver, error) {
	pool, err := coordinatorPoolOf(ctx, runtime)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, request repair.RedriveRequest) (repair.RedriveResult, error) {
		return repair.RedriveDaily(ctx, pool, request, false)
	}, nil
}

// redriveDailyMetricsLedger repairs the compatibility ledger for every run id,
// chunking into calls no larger than the repair's own bound and summing the
// aggregate outcome across chunks.
//
// operations scopes which metric_compatibility_executions.operation this call
// is authorized to repair -- omit it (the daily-redrive call site does) for
// partition rows only; pass "finalize" (the daily-finalize call site does, via
// finalizeLedgerRepairGate) to repair finalize rows instead. A caller's
// review_evidence means something different for each operation, so this is
// never a caller-set default: daily-redrive must never repair finalize rows
// under its own partition-scoped review_evidence.
func redriveDailyMetricsLedger(ctx context.Context, redrive ledgerRedriver, runIDs []string, reviewEvidence string, operations ...string) (map[string]any, error) {
	totalRepaired, totalSkipped := 0, 0
	for start := 0; start < len(runIDs); start += dailyMetricsRedriveMaxRunIDsPerRequest {
		end := min(start+dailyMetricsRedriveMaxRunIDsPerRequest, len(runIDs))
		ids := make([]uuid.UUID, 0, end-start)
		for _, raw := range runIDs[start:end] {
			id, err := uuid.Parse(raw)
			if err != nil {
				return nil, fmt.Errorf("run id %q is not a uuid", raw)
			}
			ids = append(ids, id)
		}
		outcome, err := redrive(ctx, repair.RedriveRequest{RunIDs: ids, ReviewEvidence: reviewEvidence, Operations: operations})
		if err != nil {
			return nil, err
		}
		totalRepaired += outcome.Repaired
		totalSkipped += outcome.SkippedClaimActive
	}
	return map[string]any{"repaired": totalRepaired, "skipped_claim_active": totalSkipped}, nil
}

// ledgerRepairWasIncomplete reports whether any ambiguous/stuck-executing
// ledger row was left unrepaired (the abort gate), pulled out of
// dispatchMetrics as its own function so it can be unit tested directly
// against redriveDailyMetricsLedger's actual return shape (plain Go ints).
func ledgerRepairWasIncomplete(ledgerRepair map[string]any) bool {
	skipped, _ := ledgerRepair["skipped_claim_active"].(int)
	return skipped > 0
}

// dispatchMetricsDailyRedrive handles `metrics daily-redrive`: it repairs
// the compatibility ledger for an org/day window, then redrives the stranded
// partitions.
func dispatchMetricsDailyRedrive(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics daily-redrive")
	org := flags.String("org", "", "organization id (uuid)")
	from := flags.String("from", "", "first target_day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target_day, inclusive (YYYY-MM-DD, UTC)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: what you verified before authorizing retry for ambiguous/stuck-executing ledger rows in this window (e.g. \"confirmed zero output rows for the affected families via ClickHouse readback\") -- see CHAOS-4304 note below")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	// codex review round 3: "ambiguous" means a progress-having failure
	// MAY have partially written real output -- claim expiration alone
	// is explicitly not evidence retry is safe (worker_metrics.py's own
	// _repair_execution requires a human to pick retry_safe vs
	// confirm_succeeded per execution, based on actual review). A bulk
	// path cannot inspect per-row evidence, so it stays restricted to
	// retry_safe only (never confirm_succeeded, which needs per-row
	// output_evidence) and REQUIRES the operator to state in their own
	// words what they verified -- no default, no generic hardcoded
	// string. This is friction by design: an operator who has not
	// actually checked (e.g. the redriven families' zero-row counters,
	// or a fresh ClickHouse readback showing no output yet for these
	// partitions) should not be able to bulk-authorize retries for
	// non-argMax-deduped families (file_hotspots is the known example
	// where a retry-caused duplicate silently inflates scores).
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	fromDay, err := time.Parse("2006-01-02", *from)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	toDay, err := time.Parse("2006-01-02", *to)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := daily.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := daily.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		// CHAOS-4304 ordering requirement (codex review, round 1): a
		// partition whose Python compatibility-bridge ledger row is still
		// 'ambiguous'/stuck-'executing' answers ambiguous_refused the
		// instant a redriven job reaches it, which Go classifies Permanent
		// and re-terminalizes failed_permanent -- undoing this same pass's
		// own reset. The ledger repair MUST land before any partition job
		// publishes, not after, so this repairs the ledger through the
		// coordinator role first, over every run this org+day window's runs (not
		// just the ones with a currently-dispatchable partition -- a run
		// can carry an ambiguous ledger row on a partition already
		// terminalized failed_permanent, which step 2 below is about to
		// reset back into the redrive set).
		runIDs, err := store.RunningRunIDs(ctx, *org, fromDay, toDay)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		redrive, err := ledgerRedriverFor(ctx, runtime)
		if err != nil {
			return writeRepairSetupError(stderr, err)
		}
		ledgerRepair, err := redriveDailyMetricsLedger(ctx, redrive, runIDs, *reviewEvidence)
		if err != nil {
			return writeError(stderr, "ledger_repair_unavailable")
		}
		// codex review round 2: a nonzero skipped_claim_active means at
		// least one ambiguous/stuck-executing ledger row was left
		// unrepaired because its original claim still read as active at
		// that moment. Publishing partition jobs anyway is unsafe -- if
		// that claim is released between this call and the redriven job
		// reaching the bridge (a real, observed race, not hypothetical),
		// the unrepaired row answers ambiguous_refused immediately and the
		// partition is re-terminalized failed_permanent, undoing this same
		// pass. Stop here and report it; the operator re-runs once those
		// claims have settled (their own owning job will finish or expire).
		if ledgerRepairWasIncomplete(ledgerRepair) {
			return writeResult(stdout, stderr, map[string]any{
				"ledger_repair": ledgerRepair,
				"partitions":    nil,
				"status":        "ledger_repair_incomplete_retry_after_claims_settle",
			})
		}
		// codex review round 3 (residual, accepted risk): the ledger repair
		// above takes a SNAPSHOT of run ids and repairs whatever is
		// ambiguous/stuck-executing at that instant; a partition that
		// starts a NEW execution and reaches ambiguous in the window
		// between that call and this one is not covered by it, and this
		// query will still pick it up (still 'failed'/'pending'/expired-
		// lease at the moment it runs). Closing that window fully would
		// need a single fenced transaction spanning both the Python ledger
		// and the Go partition tables across a network call, which does
		// not exist today. This is self-healing, not silent: a fresh
		// ambiguous row here still surfaces as a 409/failed_permanent, and
		// the NEXT invocation of this same command repairs it (the ledger
		// repair step is idempotent by construction -- a row already
		// 'retry_authorized' or 'succeeded' is simply not selected again).
		outcome, err := store.RedriveStrandedPartitions(ctx, publisher, *org, fromDay, toDay, uuid.NewString())
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"ledger_repair": ledgerRepair,
			"partitions":    outcome,
		})
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsDailyRedrive, "organization", *org, perform)
}
