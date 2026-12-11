package workersctl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/remaining"
	"github.com/google/uuid"
)

// manualBackfillGeneration derives a deterministic generation for one
// `metrics remaining start` request from its own request shape (codex
// review, P1) -- NOT from wall-clock time, so a retried CLI invocation with
// identical flags reuses the SAME generation and lands on
// remaining.PostgresStore's ON CONFLICT DO NOTHING idempotency instead of
// inserting a second run per day while the first is still pending/running
// (StartManualBackfillRun's coverage check only recognizes SUCCEEDED
// partitions). remaining.maxGenerationLength is 128 runes; the widest inputs
// here (a 15-rune family, a 36-rune UUID, two 10-rune dates) fit with room
// to spare.
func manualBackfillGeneration(family, org, day, to string) string {
	return "manual-backfill:" + family + ":" + org + ":" + day + ".." + to
}

// manualBackfillDayResult is one day's outcome from `metrics remaining
// start`, in the shape printed under the response's "days" array.
type manualBackfillDayResult struct {
	Day         string `json:"day"`
	Status      string `json:"status"`
	RunID       string `json:"run_id,omitempty"`
	PartitionID string `json:"partition_id,omitempty"`
	// Generation is the ACTUAL generation this day's run was inserted (or
	// found) under -- codex review round 3, P2: it can differ from the
	// top-level request generation printed once for the whole command, if
	// StartManualBackfillRun had to bump past an exhausted 0-row/failed
	// generation. Use THIS value, not the top-level one, when building a
	// durable lookup query for this specific day's run.
	Generation string `json:"generation,omitempty"`
	Error      string `json:"error,omitempty"`
}

// anyManualBackfillDayErrored reports whether any day's result is an
// unexpected error or a generation-exhaustion failure (codex review, P2:
// both mean no new work was dispatched for that day) -- pulled out of
// dispatchMetricsRemaining as its own function so it can be unit tested
// directly against realistic
// result shapes, the same testability reasoning
// redriveDailyMetricsLedger's ledgerRepairWasIncomplete documents.
func anyManualBackfillDayErrored(results []manualBackfillDayResult) bool {
	for _, result := range results {
		if result.Status == "error" || result.Status == "exhausted" {
			return true
		}
	}
	return false
}

// manualBackfillReadbackTable names the primary ClickHouse table each
// day-scoped remaining-metrics family writes (families.json's "writes"
// list), for the readback hint dispatchMetricsRemaining prints after
// starting a run. All three tables carry an org_id String and a day Date
// column (migrations 023b/024, 007/024, 034), so the same hint shape works
// for all of them.
var manualBackfillReadbackTable = map[string]string{
	"complexity":     "repo_complexity_daily",
	"dora":           "dora_metrics_daily",
	"release_impact": "release_impact_daily",
}

// manualBackfillMaxDays bounds a single `metrics remaining start` command's
// [--day, --to] span. This is a manual, human-invoked recovery tool for a
// handful of never-dispatched historical days (CHAOS-4254's motivating case
// is 3 days), not a bulk backfill mechanism -- an operator who wants more
// than a month of days should be reconsidering whether this is the right
// tool, not stepping through a larger constant.
const manualBackfillMaxDays = 31

// dispatchMetricsRemaining handles `metrics remaining start` (CHAOS-4254):
// the operator entry point that dispatches a NEW remaining-metrics run for a
// historical (organization, family, day) that no automatic trigger
// (post-sync or fixed-schedule) ever dispatched -- the day was never
// computed at all, which is outside what `jobs retry` or `metrics
// daily-redrive` can recover (those both require a run that was dispatched
// and then discarded/stranded). This is also the prod recovery path for
// CHAOS-4384: a day frozen at 0 rows by the pre-fix same-day coverage bug is
// backfillable here even though it already has a "succeeded" partition,
// because that partition wrote nothing.
//
// Mirrors `metrics daily-redrive`'s command shape (the configureRuntime
// operator boundary, --review-evidence required, quiet
// invalid_request on any malformed input) but does NOT wire a
// jobruntime.MetricsCollector to remaining.PostgresStore's
// SetManualBackfillObserver: workerctl is a one-shot CLI with no metrics
// endpoint to scrape, so a counter incremented in this process before exit
// is never observed. dev_health_remaining_metrics_manual_backfill_total
// exists in internal/jobruntime for when a long-running process calls
// StartManualBackfillRun; daily-redrive's own SetRedriveObserver is wired
// the identical way (internal/workerservice/daily.go only, never here) for
// the same reason -- see this command's PR RISK-NOTES.
func dispatchMetricsRemaining(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return writeError(stderr, "invalid_request")
	}
	switch args[0] {
	case "start":
		return dispatchMetricsRemainingStart(ctx, runtime, args[1:], stdout, stderr)
	case "trigger-backstop":
		return dispatchMetricsRemainingTriggerBackstop(ctx, runtime, args[1:], stdout, stderr)
	case "redrive":
		return dispatchMetricsRemainingRedrive(ctx, runtime, args[1:], stdout, stderr)
	default:
		return writeError(stderr, "invalid_request")
	}
}

// dispatchMetricsRemainingRedrive handles `metrics remaining redrive`: the
// operator entry point that closes the gap `metrics daily-redrive` already
// closes for the daily family -- a remaining_metric_runs row stuck
// status='running' forever behind a 'failed' partition nothing will ever
// automatically retry (River permanently discarded the one job it ever
// published for that partition, or the run predates the automatic
// last-partition terminalize this same change adds -- see
// ReleasePartitionTerminally), AND a remaining_metric_runs row stuck
// status='pending' forever because its handoff to a worker never delivered
// and never can (no worker_job_outbox row for its partition, the row is
// 'dead', or it is still 'pending' behind a prerequisite completion key
// whose fence will never be written -- see UnstartableRuns). Scoped to
// --org, optionally narrowed to one --family and/or one --run.
//
// Always prints both read-only tables first (StrandedRuns and
// UnstartableRuns), in both --dry-run and real invocations, mirroring
// `metrics daily-blocked`'s read-first shape. Exactly one action then runs:
// by default, a fresh job is published for every currently-'failed'
// partition of every matching StrandedRuns run (re-enqueue) -- an
// UnstartableRuns row has no failed partition to re-enqueue and is
// untouched by this path; with --terminalize, every matching StrandedRuns
// run with no partition still pending/running AND every matching
// UnstartableRuns run are instead moved straight to status='failed' (a
// one-way trip with no automatic path back). --review-evidence is REQUIRED
// unless --dry-run -- required doubly so for --terminalize, since
// terminalizing a run destroys nothing but forecloses ever automatically
// finishing it.
func dispatchMetricsRemainingRedrive(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics remaining redrive")
	org := flags.String("org", "", "organization id (uuid)")
	family := flags.String("family", "", "optional remaining-metrics family to narrow the scope to ("+strings.Join(remainingRedriveFamilyNames(), ", ")+")")
	run := flags.String("run", "", "optional single remaining_metric_runs id (uuid) to narrow the scope to")
	terminalize := flags.Bool("terminalize", false, "move every matching run with no partition still pending/running straight to status='failed', instead of re-enqueuing its failed partitions")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED unless --dry-run: what you verified before authorizing this action (for --terminalize, why no automatic or manual redrive will ever finish this run)")
	dryRun := flags.Bool("dry-run", false, "print the run/partition table without publishing or terminalizing anything")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, err := canonicalUUID(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	*org = canonicalOrg
	if *family != "" && !slices.Contains(remainingRedriveFamilyNames(), *family) {
		return writeError(stderr, "invalid_request")
	}
	canonicalRun := ""
	if strings.TrimSpace(*run) != "" {
		canonicalRun, err = canonicalUUID(*run)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
	}
	if !*dryRun && strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		candidates, err := store.StrandedRuns(ctx, *org, *family, canonicalRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		// UnstartableRuns is the OTHER class this same verb now surfaces: a
		// 'pending' run (never claimed at all) whose handoff is provably dead,
		// rather than a 'running' run stranded behind a 'failed' partition.
		// Always printed alongside StrandedRuns, mirroring the same
		// read-first-in-both-modes shape.
		unstartable, err := store.UnstartableRuns(ctx, *org, *family, canonicalRun)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		if *dryRun {
			status := "would_redrive"
			if *terminalize {
				status = "would_terminalize"
			}
			return writeResult(stdout, stderr, map[string]any{
				"stranded_runs":    candidates,
				"unstartable_runs": unstartable,
				"terminalize":      *terminalize,
				"status":           status,
			})
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		outcome, err := store.Redrive(ctx, publisher, *org, *family, canonicalRun, uuid.NewString(), *terminalize, *reviewEvidence)
		if err != nil {
			return writeServiceError(stderr, err)
		}
		return writeResult(stdout, stderr, map[string]any{
			"stranded_runs":    candidates,
			"unstartable_runs": unstartable,
			"outcome":          outcome,
		})
	}
	if *dryRun {
		return dryRunPreview(ctx, runtime, stderr, joboperator.ActionMetricsRemainingRedrive, "organization", *org, perform)
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingRedrive, "organization", *org, perform)
}

// remainingRedriveFamilyNames returns every family name `metrics remaining
// redrive`'s --family flag accepts, derived from families.json -- the
// single source for the family list this CLI already uses elsewhere,
// rather than a second hand-maintained copy. A families.json load failure
// here means the embedded artifact itself is corrupt -- the same
// build-time-defect condition remaining.Load's other callers panic on --
// so this does too, rather than silently accepting every --family value.
func remainingRedriveFamilyNames() []string {
	inventory, err := remaining.Load()
	if err != nil {
		panic(fmt.Sprintf("remaining metrics redrive: families.json failed to load: %v", err))
	}
	names := make([]string, len(inventory.Families))
	for index, family := range inventory.Families {
		names[index] = family.Name
	}
	return names
}

// manualBackstopTriggerReadbackHint returns the ClickHouse readback query
// for one trigger-backstop family. A switch, not a map: a family added to
// remaining.ManualBackstopTriggerFamilies without a case here fails loud
// (dispatchMetricsRemainingTriggerBackstop below refuses to print a result
// with no hint) instead of silently printing an empty/broken query the way
// a map-with-no-entry would (manualBackfillReadbackTable has exactly that
// gap for families outside complexity/dora/release_impact -- see
// remaining.ManualBackfillDayScopedFamilies's doc comment). day is UNUSED
// deliberately: work_item_attribution_backstop_runs has no day column (it is
// keyed on completed_at, not a calendar day) -- see
// manualBackfillDayScope's work_item_attribution case.
func manualBackstopTriggerReadbackHint(family, org string) (string, bool) {
	switch family {
	case "work_item_attribution":
		return fmt.Sprintf(
			"ClickHouse: SELECT run_id, completed_at, promoted_reason FROM work_item_attribution_backstop_runs FINAL WHERE org_id = '%s' ORDER BY completed_at DESC LIMIT 5",
			org,
		), true
	case "complexity":
		// repo_complexity_daily is a plain MergeTree (not Replacing) -- no
		// FINAL needed, every row is a distinct write.
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, computed_at FROM repo_complexity_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "dora":
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, metric_name, computed_at FROM dora_metrics_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "release_impact":
		return fmt.Sprintf(
			"ClickHouse: SELECT repo_id, day, computed_at FROM release_impact_daily WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "capacity":
		// capacity_forecasts IS ReplacingMergeTree(computed_at) -- FINAL
		// collapses to the latest forecast per key.
		return fmt.Sprintf(
			"ClickHouse: SELECT forecast_id, team_id, computed_at FROM capacity_forecasts FINAL WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "recommendations":
		// recommendations_daily IS ReplacingMergeTree(computed_at).
		return fmt.Sprintf(
			"ClickHouse: SELECT team_id, rule_id, fired, computed_at FROM recommendations_daily FINAL WHERE org_id = '%s' ORDER BY computed_at DESC LIMIT 5",
			org,
		), true
	case "membership_backfill":
		// work_unit_membership_runs IS ReplacingMergeTree(completed_at); a
		// run is visible to readers only once its marker row is written.
		return fmt.Sprintf(
			"ClickHouse: SELECT run_id, completed_at FROM work_unit_membership_runs FINAL WHERE org_id = '%s' ORDER BY completed_at DESC LIMIT 5",
			org,
		), true
	default:
		return "", false
	}
}

// canonicalUUID parses s as a UUID and returns its canonical lowercase
// string form (codex adversarial review round 2, P1). Any caller that
// folds a UUID's TEXT verbatim into a generation string or persisted scope
// JSON -- rather than only ever passing it through as a `$N::uuid`-typed SQL
// parameter, which Postgres itself case-normalizes -- MUST canonicalize
// first: dispatchMetricsDailyStart's `--org`/`--repo-id` and
// dispatchMetricsRemainingTriggerBackstop's `--org`/`--team` all do exactly
// that (ManualDailyRunGeneration's hash, manualBackstopTriggerGeneration's
// concatenation, and the capacity/recommendations scope JSON's "team_id"
// field are all plain string operations with no type-level normalization).
// Without this, two callers of the identical logical request differing only
// in UUID case (uppercase vs lowercase) mint two DIFFERENT generations (or
// two different scope JSON values) and dispatch two separate computations
// for the same scope -- reopening the exact duplicate-write class this
// dispatch migration exists to close.
func canonicalUUID(s string) (string, error) {
	parsed, err := uuid.Parse(s)
	if err != nil {
		return "", err
	}
	return parsed.String(), nil
}

// manualBackstopTriggerGeneration derives a deterministic generation for one
// `metrics remaining trigger-backstop` request, distinct from BOTH the
// fixed-schedule fanout's own "fixed-schedule:<schedule-id>:<time>" format
// (internal/scheduler/fixed/producers.go) and `metrics remaining start`'s
// "manual-backfill:" prefix -- so a trigger-backstop run is identifiable as
// its own trigger source in remaining_metric_runs.generation without
// resorting to a side table, and a retried CLI invocation with identical
// flags lands on insertRun's ON CONFLICT DO NOTHING idempotency path instead
// of inserting a second run for the same org/day (same reasoning as
// manualBackfillGeneration above).
//
// scopeDiscriminator MUST be non-empty for any family whose real scope is
// not fully described by (org, day) -- see
// manualBackstopTriggerScopeDiscriminator below -- or two genuinely distinct
// requests (different team, different recommendations window) collide onto
// the SAME deterministic run identity (codex adversarial review round 1,
// P1): remaining.deterministicRunID hashes (org, family, generation,
// scope_key), scope_key is unconditionally the day for every trigger-backstop
// family (startManualTriggerRun's own doc comment), so generation was the
// ONLY axis available to keep team-A's and team-B's same-day capacity
// triggers from being treated as the identical retried request.
func manualBackstopTriggerGeneration(family, org, day, scopeDiscriminator string) string {
	generation := "manual-trigger:" + family + ":" + org + ":" + day
	if scopeDiscriminator != "" {
		generation += ":" + scopeDiscriminator
	}
	return generation
}

// manualBackstopTriggerScopeDiscriminator returns the extra text
// manualBackstopTriggerGeneration folds into a trigger-backstop generation
// for families whose real scope is not fully described by (org, day):
// capacity and recommendations, both scoped by team (or explicitly "every
// team"), and recommendations additionally by an evaluation window.
// Day-scoped families (complexity/dora/release_impact/work_item_attribution)
// return "" unchanged -- day IS their complete scope, and widening their
// generation format would needlessly risk the existing
// TestManualBackstopTriggerGenerationsAreStableAndRequestScoped contract for
// no benefit.
func manualBackstopTriggerScopeDiscriminator(family string, teamID *string, allTeams bool, window int) string {
	switch family {
	case "capacity":
		if allTeams {
			return "all-teams"
		}
		return "team:" + *teamID
	case "recommendations":
		scope := "all-teams"
		if teamID != nil {
			scope = "team:" + *teamID
		}
		return fmt.Sprintf("%s:window:%d", scope, window)
	default:
		return ""
	}
}

// dispatchMetricsRemainingTriggerBackstop handles `metrics remaining
// trigger-backstop` (CHAOS-5016): a same-day-capable manual trigger for a
// fixed-schedule backstop family (currently only work_item_attribution) so
// an operator does not have to wait for the family's own daily cron
// occurrence -- work_item_attribution_daily_fanout runs once at 02:30Z, and
// the FIRST occurrence after any cold start (a fresh schedule row, or one
// whose anchor was reset) is always skipped as cold_start_baseline
// (internal/scheduler/fixed/producers.go's coldStartBaselineReason,
// engine.go's stepSchedule), so without this command the very first real run
// is invisible until the SECOND 02:30Z after deploy.
//
// This deliberately reuses remaining.PostgresStore.StartManualBackfillRun --
// the SAME core `metrics remaining start` uses -- rather than adding any new
// path through internal/scheduler/fixed's Engine/Ledger. That choice IS the
// anchor-safety design: StartManualBackfillRun only ever reads/writes
// remaining_metric_runs and remaining_metric_partitions; it has no reference
// to fixed_schedule_occurrences (internal/scheduler/fixed/ledger.go) or to
// Engine.lastRecorded's anchor at all. A trigger-backstop run can therefore
// never become the schedule's own lastRecorded anchor, never marks a real
// occurrence as satisfied, and never disturbs cold_start_baseline/DueOccurrence
// bookkeeping for the SAME schedule the operator is impatient about -- the
// 02:30Z cron keeps firing on its own unmodified cadence regardless of how
// many manual triggers ran in between.
//
// Idempotency reuses StartManualBackfillRun's own findManualBackfillBlocker
// coverage check, keyed on (org, family, day) via remaining_metric_runs.scope_key
// (manual_backfill.go) -- a repeat trigger for the same org/day either finds
// the prior run already succeeded (ErrDayAlreadyCovered) or still in flight
// under the same generation (surfaced as "already_ran", not a new run) --
// the same dedup key the automatic 02:30Z occurrence uses for that day, so a
// manual trigger and that night's real occurrence for the SAME day cannot
// both dispatch a live ComputeOrg run.
//
// day is a DEDUP KEY, not a compute window: WorkItemAttributionExecutor.ComputeOrg
// (internal/jobs/metrics/remaining/work_item_attribution_native_clickhouse.go)
// takes only an org id and always recomputes from its own live watermark
// (work_item_attribution_backstop_runs.completed_at) -- --day only labels
// which remaining_metric_runs row this trigger becomes/dedupes against, it
// never scopes or windows what gets recomputed. Two different --day values
// dispatch the exact same computation; the value only changes which prior
// run (if any) findManualBackfillBlocker matches against.
//
// --day defaults to yesterday UTC, mirroring `start`'s day-scoping caution
// (main.go's "today itself is ALSO excluded" comment on dispatchMetricsRemaining)
// without inheriting its hard refusal: work_item_attribution's Scope carries
// no day-window (manualBackfillDayScope's case), and ComputeOrg is
// watermark-driven and safely re-entrant, so --today (an explicit flag,
// never silently inferred from an operator typing today's date) is
// supported here where `start` refuses it outright for every family it
// serves.
//
// Manual-vs-schedule interaction, answered precisely (team-lead's review
// note) -- a manual trigger COEXISTS with the schedule's own 02:30Z
// occurrence, it never SUPPRESSES it, on EITHER side of a --day match:
//   - StartRunTx (the automatic path's own call, via
//     RemainingMetricsFanoutProducer.Produce) has a coverage-merging
//     advisory-lock block ONLY for family=="dora" (postgres.go); for
//     work_item_attribution it falls straight through to insertRun's plain
//     ON CONFLICT DO NOTHING on (org_id, family, generation, scope_key).
//   - The automatic generation ("fixed-schedule:work_item_attribution_daily_fanout:<time>")
//     and this command's ("manual-trigger:work_item_attribution:<org>:<day>",
//     manualBackstopTriggerGeneration below) are NEVER equal, so that
//     uniqueness constraint never fires between them -- even when --day
//     happens to equal the UTC calendar date the 02:30Z boundary falls on
//     (rare: 02:30Z is 19:30 PDT the PRIOR PDT day, so "today" here and
//     "tonight's" occurrence usually land on DIFFERENT UTC dates already).
//   - Verified in TestStartManualBackfillRunWorkItemAttributionCoexistsWithASameDayAutomaticOccurrence
//     (manual_backstop_trigger_integration_test.go): a manual trigger
//     followed by a same-day simulated automatic StartRunTx call both
//     succeed as two DISTINCT runs/partitions, neither blocked nor merged.
//
// This is safe, not merely permitted: ComputeOrg is watermark-driven, so a
// second dispatch (whichever runs second) finds nothing changed since the
// first one's watermark write and either no-ops (SkippedNoop) or writes a
// benign, redundant completion marker -- it never double-counts or corrupts
// work_item_team_attributions. The real cost of triggering --today right
// before the schedule's own occurrence is CONTENTION, not correctness:
// work_item_attribution's max_concurrency is 1 (families.json), so two
// independent runs queue behind each other for the family's single worker
// slot, and whichever one loses that race is delayed, not lost. That
// tradeoff -- and not a data-safety concern -- is the actual reason --day
// defaults to yesterday and today needs an explicit ask.
func dispatchMetricsRemainingTriggerBackstop(
	ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer,
) int {
	flags := quietFlags("metrics remaining trigger-backstop")
	family := flags.String("family", "work_item_attribution", "fixed-schedule backstop family to trigger now ("+strings.Join(remaining.ManualBackstopTriggerFamilies, ", ")+")")
	org := flags.String("org", "", "organization id (uuid)")
	day := flags.String("day", "", "dedup key for the run this trigger becomes, NOT a compute window (YYYY-MM-DD, UTC) -- defaults to yesterday UTC; today requires --today")
	today := flags.Bool("today", false, "REQUIRED to target today's UTC date -- otherwise --day=today is refused; a same-day manual run COEXISTS with (never suppresses) tonight's own 02:30Z occurrence, but both compete for this family's max_concurrency=1 worker slot (families.json), so today should be an explicit choice, not an accident")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED: why this backstop is being triggered manually (e.g. \"CHAOS-5016 -- chris wants same-day confirmation, not waiting for the 02:30Z schedule\")")
	team := flags.String("team", "", "team id (uuid) to scope this trigger to -- capacity/recommendations only, exactly one of --team/--all-teams required for those families; ignored for every other family")
	allTeams := flags.Bool("all-teams", false, "scope this trigger to every team in the organization -- capacity/recommendations only; ignored for every other family")
	window := flags.Int("window", 14, "evaluation window in days -- recommendations only, ignored for every other family (default: 14, matching the fixed-schedule fanout)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(false) {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(remaining.ManualBackstopTriggerFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	canonicalOrg, err := canonicalUUID(*org)
	if err != nil {
		return writeError(stderr, "invalid_request")
	}
	*org = canonicalOrg
	if strings.TrimSpace(*reviewEvidence) == "" {
		return writeError(stderr, "invalid_request")
	}
	// capacity/recommendations scope by team, not by day-window -- exactly
	// one of --team/--all-teams is required for them (mirroring
	// capacityScope's own all_teams-XOR-team_id validation, scopes.go);
	// every other family ignores both flags entirely. Canonicalized for the
	// same reason *org is above -- it ends up in both the generation string
	// and the persisted capacity/recommendations scope JSON's "team_id".
	var teamID *string
	if strings.TrimSpace(*team) != "" {
		canonicalTeam, err := canonicalUUID(*team)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		teamID = &canonicalTeam
	}
	if (*family == "capacity" || *family == "recommendations") && (teamID != nil) == *allTeams {
		return writeError(stderr, "invalid_request")
	}
	todayUTC := time.Now().UTC().Truncate(24 * time.Hour)
	var targetDay time.Time
	if strings.TrimSpace(*day) == "" {
		if *today {
			targetDay = todayUTC
		} else {
			targetDay = todayUTC.AddDate(0, 0, -1)
		}
	} else {
		parsed, err := time.Parse("2006-01-02", *day)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		targetDay = parsed
	}
	if targetDay.After(todayUTC) {
		// A future day carries no intent this command can act on -- there is
		// nothing to have missed yet.
		return writeError(stderr, "invalid_request")
	}
	if targetDay.Equal(todayUTC) && !*today {
		// codex-review-shaped guard, matching `start`'s round-3 P1 fix: an
		// operator who wants today MUST say so explicitly via --today, never
		// by --day's value alone -- so this command's help text and its
		// actual gate agree, and a scripted caller cannot silently target
		// today by constructing today's date string.
		return writeError(stderr, "invalid_request")
	}
	dayString := targetDay.Format("2006-01-02")
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		readbackHint, ok := manualBackstopTriggerReadbackHint(*family, *org)
		if !ok {
			// Unreachable while ManualBackstopTriggerFamilies and this switch stay
			// in sync (mirrors the *_test.go sync test guarding the `start` verb's
			// own family list against manualBackfillDayScope) -- refuse loud
			// rather than print a result with a missing readback hint.
			return writeError(stderr, "operator_backend_unavailable")
		}
		scopeDiscriminator := manualBackstopTriggerScopeDiscriminator(*family, teamID, *allTeams, *window)
		generation := manualBackstopTriggerGeneration(*family, *org, dayString, scopeDiscriminator)
		var outcome remaining.ManualBackfillOutcome
		var startErr error
		switch *family {
		case "capacity":
			outcome, startErr = store.StartManualCapacityTriggerRun(ctx, *org, dayString, generation, teamID, *allTeams, publisher)
		case "recommendations":
			outcome, startErr = store.StartManualRecommendationsTriggerRun(ctx, *org, dayString, generation, teamID, *window, publisher)
		case "membership_backfill":
			graphBuild, err := newManualMembershipGraphBuild(runtime.registry, *org)
			if err != nil {
				return writeError(stderr, "operator_backend_unavailable")
			}
			outcome, startErr = store.StartManualMembershipTriggerRun(ctx, *org, dayString, generation, graphBuild, publisher)
		default:
			outcome, startErr = store.StartManualBackfillRun(ctx, *family, *org, dayString, generation, publisher)
		}
		status := "started"
		switch {
		case errors.Is(startErr, remaining.ErrDayAlreadyCovered):
			status = "already_covered"
		case errors.Is(startErr, remaining.ErrDayInProgress):
			status = "in_progress"
		case errors.Is(startErr, remaining.ErrManualBackfillGenerationExhausted):
			status = "exhausted"
		case startErr != nil:
			status = "error"
		case outcome.AlreadyRan:
			status = "already_ran"
		}
		// A ":retry-N" run carries its own generation; print the one the run
		// (and, for membership, its graph build) is stored under.
		printedGeneration := generation
		if outcome.Generation != "" {
			printedGeneration = outcome.Generation
		}
		result := map[string]any{
			"family":          *family,
			"org":             *org,
			"day":             dayString,
			"generation":      printedGeneration,
			"review_evidence": *reviewEvidence,
			"status":          status,
			"run_id":          outcome.RunID,
			"readback_hint":   readbackHint,
		}
		if startErr != nil && status == "error" {
			result["error"] = startErr.Error()
		}
		if outcome.PartitionID != "" {
			result["partition_id"] = outcome.PartitionID
		}
		code := writeResult(stdout, stderr, result)
		if code == 0 && (status == "error" || status == "exhausted") {
			return 1
		}
		return code
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingTriggerBackstop, "organization", *org, perform)
}

// dispatchMetricsRemainingStart handles `metrics remaining start`: a
// manual backfill of one day-scoped remaining-metrics family over a day range.
func dispatchMetricsRemainingStart(ctx context.Context, runtime *operatorRuntime, args []string, stdout, stderr io.Writer) int {
	flags := quietFlags("metrics remaining start")
	// CHAOS-4254: derived from the family list itself so this help text
	// can never silently drift from ManualBackfillDayScopedFamilies again
	// (capacity/recommendations/membership_backfill are deliberately NOT
	// in that list -- see its own doc comment -- and work_item_attribution
	// has its own separate `trigger-backstop` verb/family list below).
	family := flags.String("family", "", "day-scoped remaining-metrics family ("+strings.Join(remaining.ManualBackfillDayScopedFamilies, ", ")+")")
	day := flags.String("day", "", "first target day, inclusive (YYYY-MM-DD, UTC)")
	to := flags.String("to", "", "last target day, inclusive (YYYY-MM-DD, UTC) -- defaults to --day for a single day")
	org := flags.String("org", "", "organization id (uuid)")
	reviewEvidence := flags.String("review-evidence", "", "REQUIRED (unless --dry-run with --recompute): why this historical day needs a manual backfill or recompute (e.g. \"CHAOS-4384 -- day frozen at 0 rows by the pre-fix same-day coverage bug, source data has since landed\")")
	recompute := flags.Bool("recompute", false, recomputeUsage)
	basis := flags.String("basis", "", "REQUIRED with --recompute: label of the basis change being applied (1-40 of a-z 0-9 . _ -, e.g. cfr-125). The same basis never recomputes a day twice; a new basis change takes a new label")
	dryRun := flags.Bool("dry-run", false, "only with --recompute: report the outcome each day would reach without writing anything (no run, no audit row)")
	mutation := addMutationFlags(flags)
	if flags.Parse(args) != nil || flags.NArg() != 0 || !mutation.valid(*dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if !slices.Contains(remaining.ManualBackfillDayScopedFamilies, *family) {
		return writeError(stderr, "invalid_request")
	}
	if _, err := uuid.Parse(*org); err != nil {
		return writeError(stderr, "invalid_request")
	}
	if *recompute {
		canonicalOrg, err := canonicalUUID(*org)
		if err != nil {
			return writeError(stderr, "invalid_request")
		}
		*org = canonicalOrg
	}
	if !*recompute && (*basis != "" || *dryRun) {
		return writeError(stderr, "invalid_request")
	}
	if *recompute && (!remaining.ValidRecomputeBasis(*basis) || *to == "" || !slices.Contains(remaining.ManualRecomputeFamilies, *family)) {
		return writeError(stderr, "invalid_request")
	}
	if strings.TrimSpace(*reviewEvidence) == "" && !(*recompute && *dryRun) {
		return writeError(stderr, "invalid_request")
	}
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
	if int(toDay.Sub(fromDay).Hours()/24)+1 > manualBackfillMaxDays {
		return writeError(stderr, "invalid_request")
	}
	// codex review round 2, P2: this is a HISTORICAL recovery tool -- a
	// future --day/--to (a mistyped year, most likely) would still
	// create a durable run and, for release_impact/dora's
	// backfill_days window, silently compute PAST days as a side
	// effect of an operator error that should have been an
	// invalid_request instead.
	//
	// codex review round 3, P1: today itself is ALSO excluded, not just
	// the future. dora's automatic triggers (post-sync's first-sync-of-
	// day, the fixed-schedule dora_daily_fanout occurrence) both only
	// ever target the current UTC day -- never a closed one. A manual
	// backfill for today could therefore commit its own pending run,
	// release the advisory lock, and then race an automatic trigger
	// that starts a SEPARATE generation for the same day (StartRunTx's
	// dora coverage check only recognizes SUCCEEDED runs, so a manual
	// run still pending is invisible to it): both eventually execute
	// and append duplicate dora_metrics_daily rows. Restricting this
	// command to strictly closed days removes the race entirely --
	// automatic triggers never revisit a day once it has closed -- and
	// matches the command's whole purpose (a day that was never
	// dispatched at all is, by construction, already in the past).
	if !toDay.Before(time.Now().UTC().Truncate(24 * time.Hour)) {
		return writeError(stderr, "invalid_request")
	}
	if *recompute {
		return dispatchMetricsRemainingRecompute(ctx, runtime, stdout, stderr, remainingRecomputeRequest{
			family: *family, org: *org, from: fromDay, to: toDay, fromRaw: *day, toRaw: toRaw,
			basis: *basis, reviewEvidence: *reviewEvidence, dryRun: *dryRun, mutation: mutation,
		})
	}
	perform := func(ctx context.Context) int {
		if runtime.pools == nil || runtime.registry == nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		store, err := remaining.NewPostgresStore(runtime.pools.Domain)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		publisher, err := remaining.NewPostgresPublisher(runtime.pools.Domain, runtime.registry)
		if err != nil {
			return writeError(stderr, "operator_backend_unavailable")
		}
		// codex review, P1: a wall-clock generation made a retried CLI
		// invocation (identical flags, rerun after the first commit but
		// before its result was observed) indistinguishable from a
		// genuinely new request -- coverage only recognizes SUCCEEDED
		// partitions, so the retry could insert and dispatch a second run
		// per day while the first was still pending/running. Deriving
		// generation from the request's own shape makes an identical rerun
		// land on insertRun's ON CONFLICT DO NOTHING path (surfaced as
		// "already_ran") instead of a duplicate.
		generation := manualBackfillGeneration(*family, *org, *day, toRaw)
		var results []manualBackfillDayResult
		for cursor := fromDay; !cursor.After(toDay); cursor = cursor.AddDate(0, 0, 1) {
			dayString := cursor.Format("2006-01-02")
			outcome, startErr := store.StartManualBackfillRun(ctx, *family, *org, dayString, generation, publisher)
			switch {
			case errors.Is(startErr, remaining.ErrDayAlreadyCovered):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "already_covered", RunID: outcome.RunID,
				})
			case errors.Is(startErr, remaining.ErrDayInProgress):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "in_progress", RunID: outcome.RunID,
				})
			case errors.Is(startErr, remaining.ErrManualBackfillGenerationExhausted):
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "exhausted", RunID: outcome.RunID, Generation: outcome.Generation,
				})
			case startErr != nil:
				results = append(results, manualBackfillDayResult{Day: dayString, Status: "error", Error: startErr.Error()})
			case outcome.AlreadyRan:
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "already_ran", RunID: outcome.RunID, PartitionID: outcome.PartitionID, Generation: outcome.Generation,
				})
			default:
				results = append(results, manualBackfillDayResult{
					Day: dayString, Status: "started", RunID: outcome.RunID, PartitionID: outcome.PartitionID, Generation: outcome.Generation,
				})
			}
		}
		// codex review, P2: an "error" status buried in one day's result
		// object must not read as overall success -- a caller that checks
		// only the process exit code (a shell script, a scheduled job)
		// would otherwise treat a partially or completely undispatched
		// backfill as clean. Print the same full JSON to stdout either way
		// (the per-day detail is the actual diagnostic), but fail the
		// process if anything errored.
		hadDayError := anyManualBackfillDayErrored(results)
		code := writeResult(stdout, stderr, map[string]any{
			"family":          *family,
			"org":             *org,
			"generation":      generation,
			"review_evidence": *reviewEvidence,
			"days":            results,
			"readback_hint": fmt.Sprintf(
				"ClickHouse: SELECT day, count() FROM %s WHERE org_id = '%s' AND day BETWEEN '%s' AND '%s' GROUP BY day ORDER BY day",
				manualBackfillReadbackTable[*family], *org, *day, toRaw,
			),
		})
		if code == 0 && hadDayError {
			return 1
		}
		return code
	}
	return auditedWrite(ctx, runtime, stderr, mutation, joboperator.ActionMetricsRemainingStart, "organization", *org, perform)
}
