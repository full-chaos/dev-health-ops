package joboutbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

const (
	strandRecoveryCode   = "daily_strand_rearmed"
	strandRecoveryDetail = "terminal delivery rearmed while domain work was unfinished"

	// providerUnitShapeName is the shape whose rearms are reported
	// individually (ProviderUnitRearms) rather than only in aggregate. It is
	// compared by value in stepShape, so it is a named constant rather than a
	// string literal repeated at the registration site and the comparison.
	providerUnitShapeName = "provider_unit"

	dispositionRearm       = "rearm"
	dispositionSkipJobLive = "skip_job_live"

	// insufficientPrivilege is PostgreSQL's SQLSTATE for a denied statement.
	// This repair is the first queue-role path to read the daily-metrics and
	// work-graph tables, so a missing grant is a live deployment risk rather
	// than a theoretical one: the grant ships solely from
	// internal/storage/river/migrate.go, applied by go-river-migrate (CHAOS-4261
	// removed scripts/worker/provision_river_roles.sql as a second, drifting
	// copy of this same list), while the posture assertion ships in
	// the Go binaries. Returning ErrNotAuthorized rather than ErrUnavailable
	// keeps that failure legible; the sibling sync package's single opaque
	// error made a 42501 read as "database unavailable" for a component that
	// was not even involved.
	insufficientPrivilege = "42501"
)

// ErrNotAuthorized reports a statement a runtime role is not granted. It is
// separate from ErrUnavailable because the two demand different operator
// actions: one is a database outage, the other is a missing grant that no
// amount of retrying will fix.
var ErrNotAuthorized = errors.New("worker outbox role is not authorized")

// StrandRepairResult counts one pass. Every refusal is counted rather than
// merely omitted: each one sits between a stranded run and a manufactured
// duplicate success, and a guard whose refusals are invisible cannot be told
// apart from one that never fires.
//
//   - SkippedJobLive climbing while nothing is rearmed is the signature of a
//     River rescuer that has stopped running, which would otherwise look
//     identical to "no strands exist".
//   - SkippedClaimLive is the execution-state refusal. This design could not
//     implement it at all until the domain-pool read replaced the lease proxy.
//   - SkippedClaimSettled is a case a lease-based proxy could never have seen:
//     an idempotency row already marked succeeded or terminal, where a rearmed
//     job is ACKed as a duplicate without running. Those rows need a different
//     remedy, and counting them is how anyone finds out they exist.
type StrandRepairResult struct {
	Rearmed             int
	SkippedJobLive      int
	SkippedClaimLive    int
	SkippedClaimSettled int
	// SkippedRaceLost counts candidates that survived the survey and the claim
	// check but no longer matched under the phase-3 lock -- another replica
	// rearmed the row, or its delivery stopped being terminal, in between.
	// Without this the loser of a two-replica race returns a successful zero
	// and the contention is invisible, breaking the same "counted, not
	// filtered" rule the other refusals follow.
	SkippedRaceLost int
	// SkippedJobIdentity counts delivered outbox rows whose domain row is
	// unfinished but whose River job's args do not name that domain row (an id
	// reused after a partial restore, a job edited by hand). The shape surveys
	// bind job.args to the domain row, so they never select such a row; this
	// count is the only trace of it. JobIdentityMismatches names the rows.
	SkippedJobIdentity    int
	JobIdentityMismatches []JobIdentityMismatch
	// RetiredKindObservations (r1 finding F1, codex, CHAOS-4438): rows in
	// worker_job_outbox whose job_kind names a Go kind that has since been
	// deleted outright (investment.dispatch/chunk/finalize -- registered
	// handlers with zero producer anywhere, retired under CHAOS-4438). None
	// of the three shapes above select these kinds any more, so a row like
	// this would otherwise be invisible to every recovery path this repair
	// runs -- exactly the swallowed-error class this whole result type
	// exists to avoid for every OTHER refusal. This is a SEPARATE,
	// lightweight survey (retiredKindsSQL), not a fourth shape: there is
	// nothing to rearm or reclaim here, only something to make visible.
	// Populated even though production should have zero producers for these
	// kinds (per their own retired_kinds.reason in registry.json) -- the
	// check costs one bounded query and proves that claim rather than
	// assuming it.
	RetiredKindObservations []RetiredKindObservation
	// ProviderUnitRearms names every sync.provider_unit row this pass rearmed,
	// in addition to counting it in Rearmed.
	//
	// The other three shapes recover a daily-metrics or work-graph strand,
	// where the domain row itself carries the whole story and the aggregate
	// counter is enough. A provider-unit strand is different: it is the
	// restore-window class CHAOS-4097 describes, where every durable trace of
	// WHY the delivery died is River's fixed "dev-health job failed
	// [retryable]" string (internal/jobruntime/errors.go safeError), so the
	// unit id at the moment of recovery is the only handle an operator gets
	// for correlating a rearm back to the incident that caused it. Reported
	// as identities rather than logged here for the same reason
	// RetiredKindObservations is: this package stays DB-only, and
	// ReconcilerLoop is the layer that holds a logger.
	ProviderUnitRearms []ProviderUnitRearm
	// RetiredKindObservationsTruncated (r2 finding F3, P2, codex,
	// CHAOS-4438): true when the observation query returned exactly
	// retiredKindsObservationCap rows -- meaning there may be MORE retired-
	// kind rows this pass could not see at all, not just later ones queued
	// for a future pass. The query orders by id with no cursor between
	// calls, so unlike the real repair shapes (bounded by the reconciler's
	// own claim/lease state machine, which naturally drains), a kind with
	// no producer can only ever accumulate outbox rows, never resolve them
	// -- the SAME first page would repeat forever without this signal.
	RetiredKindObservationsTruncated bool
	// UndeliveredResolutions names every outbox row that could never reach
	// River -- gated on a completion fence that cannot or did not arrive, or
	// dead while its work-graph request stayed pending -- and that this pass
	// moved to a terminal state with a reason (see undelivered_repair.go).
	UndeliveredResolutions []UndeliveredResolution
	// UndeliveredBlocked counts fenced rows still inside the undelivered
	// ceiling (or whose request a lease or the ambiguous contract owns). It is
	// a per-pass level, not an action.
	UndeliveredBlocked int
	// UndeliveredRaceLost counts undelivered candidates whose writes both
	// refused under their own re-proved predicate -- the fence arrived, or the
	// request moved, between the survey and the write.
	UndeliveredRaceLost int
	// PassSkippedIdle is true when no survey ran at all: IdleBackoffStrandRepair
	// held this pass back because the passes before it saw nothing
	// (strand_repair_backoff.go). StrandRepair itself never sets it. It is
	// reported, and counted by ReconcilerLoop, because a pass that did not run
	// must not read as a pass that ran and found nothing.
	PassSkippedIdle bool
	// StaleFinalizeRedriven names the runs the stale-finalize stage redrove
	// this pass (stale_finalize_repair.go).
	StaleFinalizeRedriven []string
	// StaleFinalizeFailures are the stage's counted failures; the stage never
	// returns an error.
	StaleFinalizeFailures []StaleFinalizeFailure
	// StaleFinalizeDeferred counts candidates left for a later pass because
	// the pass budget ended or two redrives hit their deadline.
	StaleFinalizeDeferred int
	// StaleFinalizeLevels is a LEVEL: the standing refusals of the last pass
	// that read them, nil when this pass did not.
	StaleFinalizeLevels *StaleFinalizeLevels
}

// JobIdentityMismatch names one delivered outbox row and the River job it
// points at. Neither value is read from the row's args.
type JobIdentityMismatch struct {
	OutboxID   string
	RiverJobID int64
	JobKind    string
}

// retiredKindsObservationCap is deliberately independent of the reconciler's
// own operational limit (minReconcilerLimit..maxReconcilerLimit, currently
// capped at 100): this query is read-only and diagnostic, not a repair
// batch a claim/lease state machine will drain over successive passes, so
// it can afford a much larger single read. Kept far below "unbounded" only
// so a truly pathological accumulation cannot make one tick scan an
// unreasonable number of rows.
const retiredKindsObservationCap = 1000

// retiredKindObservationsLikelyTruncated is a heuristic, not a proof: exactly
// reaching the cap does not GUARANTEE more rows exist (the true count could
// happen to equal the cap), but falling short of it DOES guarantee nothing
// was missed, since the query has no other filter that could hide a row.
// Fail-closed direction: an occasional false alarm at the boundary is far
// cheaper than a silent gap, so this is deliberately "biased toward warning".
func retiredKindObservationsLikelyTruncated(observed int) bool {
	return observed >= retiredKindsObservationCap
}

// RetiredKindObservation is one worker_job_outbox row referencing a kind that
// no longer has any Go handler. jobKind/organizationID are exactly what an
// operator needs to find and manually resolve the row; outboxID lets them
// look it up directly.
type RetiredKindObservation struct {
	OutboxID       string
	JobKind        string
	OrganizationID string
}

// ProviderUnitRearm is one sync.provider_unit outbox row this pass returned to
// 'pending'. DedupeKey is 'sync.provider_unit:<unit id>', so it carries the
// unit identity without this struct having to re-derive it; RiverJobID is the
// dead delivery that was deleted in the same transaction, which is what ties
// the log line to the discarded job an operator is looking at.
type ProviderUnitRearm struct {
	OutboxID   string
	DedupeKey  string
	RiverJobID int64
}

// StrandRepair rearms a daily-metrics or work-graph outbox row whose River
// delivery is terminal while the authoritative domain row proves the work
// never finished.
//
// It exists because a job that reports success is deleted by River, and the
// reclaim path that would have recovered the domain lease is only ever reached
// by a job (CHAOS-3991). Nothing else re-drives that work: the operator retry
// verb is refused unconditionally by a fail-closed Phase 1 domain guard
// (CHAOS-4030), and republishing is a no-op because the outbox row still holds
// its dedupe key. Rearming the row and deleting the dead delivery in one
// transaction is the only path that produces a fresh, executable job.
//
// # Two pools, on purpose
//
// Selection and rearm run on the QUEUE-CONTROL pool, which owns the outbox and
// the River schema. The execution-state check runs on the DOMAIN pool, before
// the queue transaction opens. That split is not incidental: the queue-control
// role must never be granted access to execution state or external-effect
// evidence (internal/jobruntime/idempotency_postgres.go), and the domain role
// already holds SELECT on worker_job_runs
// (internal/storage/river/migrate.go), so the read needs no new privilege
// anywhere.
//
// An earlier design inferred the execution state from the domain lease instead,
// to avoid reading worker_job_runs at all. That inference was unsound on the
// exact path this repair exists for -- see the note above the queries.
type StrandRepair struct {
	beginQueue  func(context.Context) (pgx.Tx, error)
	queryQueue  func(context.Context, string, ...any) (pgx.Rows, error)
	queryDomain func(context.Context, string, ...any) (pgx.Rows, error)
	client      interface {
		JobDeleteTx(context.Context, pgx.Tx, int64) (*rivertype.JobRow, error)
	}
	shapes []strandShape
	// undeliveredCeiling enables the undelivered sweep (undelivered_repair.go)
	// and bounds how long a fenced row may wait. NewStrandRepair always sets
	// it; zero disables the sweep for fixtures that exercise the shapes alone.
	undeliveredCeiling time.Duration
	// riverJobTable is the sanitized river_job identifier the shapes use.
	riverJobTable string
	// staleFinalize is the stale-finalize stage (stale_finalize_repair.go);
	// nil until SetStaleFinalizeRedriver enables it.
	staleFinalize *staleFinalizeStage
	// identityInterval is the least time between two job-identity surveys. Zero
	// disables the survey.
	identityInterval time.Duration
	identityMu       sync.Mutex
	identityLast     time.Time
}

// defaultIdentitySurveyInterval spaces the job-identity survey. That survey
// cannot use River's args index (a mismatched job is by definition not
// reachable through it), so it walks delivered outbox rows of the shape's
// kind; CHAOS-8421 removed exactly such a walk from the every-second pass.
const defaultIdentitySurveyInterval = 10 * time.Minute

// strandShape is one domain's predicate in both the forms a pass needs: an
// unlocked survey that gathers candidates for the execution-state check, and a
// locked re-read that re-proves the same predicate before anything is mutated.
// Both are generated from ONE template so the two can never drift into
// disagreeing about what is eligible.
type strandShape struct {
	name   string
	survey string
	lock   string
	// identity is the survey with the River job's domain binding negated: the
	// delivered rows the shape survey cannot reach because their job's args do
	// not name the row's domain row. Empty for a shape that does not bind
	// job.args.
	identity string
}

const jobArgsDomainBinding = "AND job.args @> jsonb_build_object"

// identitySurveyFor derives the identity survey from the shape's own template,
// so the two cannot disagree about which domain rows are unfinished.
func identitySurveyFor(template, jobTable string) string {
	if strings.Count(template, jobArgsDomainBinding) != 1 {
		return ""
	}
	negated := strings.Replace(template, jobArgsDomainBinding, "AND NOT job.args @> jsonb_build_object", 1)
	return fmt.Sprintf(negated, jobTable, "", "")
}

func newStrandShape(name, template, jobTable string) strandShape {
	return strandShape{
		name:     name,
		survey:   fmt.Sprintf(template, jobTable, "", ""),
		identity: identitySurveyFor(template, jobTable),
		// Phase 3 matches the surveyed (outbox id, river_job_id) PAIR, not the
		// id alone. Matching on the id would be an ABA hole: between the survey
		// and the lock another replica can rearm the row and the relay can mint
		// a REPLACEMENT delivery in the same pass, so an id-only match would
		// re-read whatever job is current and delete a delivery that was never
		// surveyed. The pair is the delivery generation, and requiring it makes
		// phase 3 a true CAS.
		lock: fmt.Sprintf(template, jobTable,
			`AND EXISTS (
				SELECT 1 FROM unnest($3::uuid[], $4::bigint[]) AS approved(outbox_id, river_job_id)
				WHERE approved.outbox_id = outbox.id
					AND approved.river_job_id = outbox.river_job_id
			)`, "FOR UPDATE OF outbox, job SKIP LOCKED"),
	}
}

func NewStrandRepair(
	queueControlPool *pgxpool.Pool,
	domainPool *pgxpool.Pool,
	riverSchema string,
) (*StrandRepair, error) {
	if queueControlPool == nil || domainPool == nil || !riverSchemaPattern.MatchString(riverSchema) {
		return nil, ErrInvalidConfiguration
	}
	jobTable := pgx.Identifier{riverSchema, "river_job"}.Sanitize()
	client, err := river.NewClient(riverpgxv5.New(queueControlPool), &river.Config{Schema: riverSchema, Logger: slog.Default()})
	if err != nil {
		return nil, ErrInvalidConfiguration
	}
	return &StrandRepair{
		beginQueue:  queueControlPool.Begin,
		queryQueue:  queueControlPool.Query,
		queryDomain: domainPool.Query,
		client:      riverDeleteAdapter{client: client},
		shapes: []strandShape{
			newStrandShape("partition", repairStrandedPartitionSQL, jobTable),
			newStrandShape("finalize", repairStrandedFinalizeSQL, jobTable),
			newStrandShape("workgraph", repairStrandedWorkGraphSQL, jobTable),
			newStrandShape(providerUnitShapeName, repairStrandedProviderUnitSQL, jobTable),
		},
		undeliveredCeiling: DefaultUndeliveredCeiling,
		riverJobTable:      jobTable,
		identityInterval:   defaultIdentitySurveyInterval,
	}, nil
}

// strandCandidate is one outbox row under consideration, carrying the identity
// the execution-state check needs. jobKind and dedupeKey are exactly the pair
// worker_job_runs is unique on (job_kind, idempotency_key), because the outbox
// dedupe_key IS the envelope's idempotency key.
type strandCandidate struct {
	outboxID    string
	riverJobID  int64
	jobKind     string
	dedupeKey   string
	disposition string
}

// Step runs one bounded pass over every shape.
func (repair *StrandRepair) Step(
	ctx context.Context,
	now time.Time,
	limit int,
) (StrandRepairResult, error) {
	if repair == nil || repair.beginQueue == nil || repair.queryQueue == nil ||
		repair.queryDomain == nil || repair.client == nil || ctx == nil || now.IsZero() ||
		limit < minReconcilerLimit || limit > maxReconcilerLimit {
		return StrandRepairResult{}, ErrInvalidConfiguration
	}
	if err := ctx.Err(); err != nil {
		return StrandRepairResult{}, err
	}
	result := StrandRepairResult{}
	for _, shape := range repair.shapes {
		shapeResult, err := repair.stepShape(ctx, shape, now, limit)
		// r3 finding F2 (P2, codex, CHAOS-4438): an EARLIER shape's rearm
		// already committed in its own queue-pool transaction (phase 3 of
		// stepShape) before a LATER shape can fail here -- shapes run in a
		// fixed order (partition, finalize, workgraph). Accumulate this
		// shape's counts into `result` BEFORE checking err, same fix
		// shape as the trailing observeRetiredKinds error below, so a
		// later shape's failure cannot erase an earlier shape's already-
		// committed work a second time.
		result.Rearmed += shapeResult.Rearmed
		result.SkippedJobLive += shapeResult.SkippedJobLive
		result.SkippedClaimLive += shapeResult.SkippedClaimLive
		result.SkippedClaimSettled += shapeResult.SkippedClaimSettled
		result.SkippedRaceLost += shapeResult.SkippedRaceLost
		// Same rule as every counter above: these name rows whose rearm
		// already COMMITTED in stepShape's phase-3 transaction, so a later
		// shape's error must not erase them.
		result.ProviderUnitRearms = append(result.ProviderUnitRearms, shapeResult.ProviderUnitRearms...)
		if err != nil {
			return result, err
		}
	}
	if repair.undeliveredCeiling > 0 {
		undelivered, err := repair.stepUndelivered(ctx, now, limit)
		// Same rule as the shapes above: what the sweep committed is kept even
		// when a later write in it fails.
		result.UndeliveredResolutions = undelivered.resolutions
		result.UndeliveredBlocked = undelivered.blocked
		result.UndeliveredRaceLost = undelivered.raceLost
		if err != nil {
			return result, err
		}
	}
	if repair.staleFinalize != nil {
		// Fail-open: the stage counts its own failures and returns none.
		pass := repair.staleFinalize.step(ctx, now, limit)
		result.StaleFinalizeRedriven = pass.redriven
		result.StaleFinalizeFailures = pass.failures
		result.StaleFinalizeDeferred = pass.deferred
		result.StaleFinalizeLevels = pass.levels
	}
	observed, err := repair.observeRetiredKinds(ctx)
	if err != nil {
		// r2 finding F2 (P2, codex, CHAOS-4438): the 3 shapes above already
		// COMMITTED their rearms by this point (rearm() runs inside its own
		// queue-pool transaction, phase 3 of stepShape) -- discarding
		// `result` here would report zero repair activity for work that
		// really happened, matching Relay.stepRecovery's own principle one
		// layer up (it returns its accumulated `result` on a seam error
		// too, never a fresh zero value). This is a read-only OBSERVABILITY
		// query failing after the real repair work is done; it must never
		// erase evidence of that work. Wrapped with a static identifier
		// (team-lead's discard-on-error sweep, CHAOS-4438) so the eventual
		// log line at the ReconcilerLoop caller names which of Step's two
		// query stages failed, without this package taking on a logger of
		// its own (see the observeRetiredKinds doc comment on staying
		// DB-only by design).
		return result, fmt.Errorf("observe retired kinds: %w", err)
	}
	result.RetiredKindObservations = observed
	result.RetiredKindObservationsTruncated = retiredKindObservationsLikelyTruncated(len(observed))
	mismatches, err := repair.surveyJobIdentity(ctx, now, limit)
	result.SkippedJobIdentity = len(mismatches)
	result.JobIdentityMismatches = mismatches
	if err != nil {
		return result, fmt.Errorf("job identity survey: %w", err)
	}
	return result, nil
}

// surveyJobIdentity counts delivered rows whose River job does not name the
// row's domain row. It is read-only: nothing here can rearm such a row, since
// the job it points at belongs to something else.
func (repair *StrandRepair) surveyJobIdentity(
	ctx context.Context,
	now time.Time,
	limit int,
) ([]JobIdentityMismatch, error) {
	if repair.identityInterval <= 0 {
		return nil, nil
	}
	repair.identityMu.Lock()
	due := repair.identityLast.IsZero() || !now.Before(repair.identityLast.Add(repair.identityInterval))
	if due {
		repair.identityLast = now
	}
	repair.identityMu.Unlock()
	if !due {
		return nil, nil
	}
	var mismatches []JobIdentityMismatch
	for _, shape := range repair.shapes {
		if shape.identity == "" {
			continue
		}
		found, err := repair.survey(ctx, shape.identity, now, limit)
		if err != nil {
			return mismatches, fmt.Errorf("shape %q: %w", shape.name, err)
		}
		for _, candidate := range found {
			mismatches = append(mismatches, JobIdentityMismatch{
				OutboxID: candidate.outboxID, RiverJobID: candidate.riverJobID, JobKind: candidate.jobKind,
			})
		}
	}
	return mismatches, nil
}

// observeRetiredKinds surveys for any worker_job_outbox row naming a kind
// that has no Go handler at all any more (retiredWorkgraphKinds). It is
// deliberately read-only -- there is nothing this repair can rearm or
// reclaim for a kind with no worker, only something an operator needs told
// about. A caller with a logger (ReconcilerLoop) is responsible for actually
// emitting one log line per observation; this package stays DB-only by
// design (see the StrandRepair doc comment on the two-pool split).
func (repair *StrandRepair) observeRetiredKinds(
	ctx context.Context,
) ([]RetiredKindObservation, error) {
	rows, err := repair.queryQueue(ctx, retiredKindsSQL, retiredKindsObservationCap)
	if err != nil || rows == nil {
		return nil, classifyStrandError(err)
	}
	defer rows.Close()
	// nil, not make([]T, 0): a StepResult/StrandRepairResult with every field
	// at its zero value (the common "nothing happened" case an integration
	// test asserts against directly) must stay reflect.DeepEqual-comparable
	// to a bare zero-value literal -- an allocated empty slice here would
	// silently break that for every caller, not just the ones that inspect
	// this specific field.
	var observations []RetiredKindObservation
	for rows.Next() {
		var found RetiredKindObservation
		if err := rows.Scan(&found.OutboxID, &found.JobKind, &found.OrganizationID); err != nil {
			return nil, ErrUnavailable
		}
		observations = append(observations, found)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, classifyStrandError(rows.Err())
	}
	return observations, nil
}

func (repair *StrandRepair) stepShape(
	ctx context.Context,
	shape strandShape,
	now time.Time,
	limit int,
) (StrandRepairResult, error) {
	result := StrandRepairResult{}

	// Phase 1 -- survey on the queue pool, WITHOUT locking. Locking here would
	// hold outbox rows across the domain round-trip for no benefit: nothing is
	// mutated until phase 3 re-proves the predicate under a lock anyway.
	// Nothing is counted yet at this phase (a survey error means zero
	// candidates were even classified), so a plain zero-result return here
	// is correct, not a discard -- unlike phases 2/3 below.
	candidates, err := repair.survey(ctx, shape.survey, now, limit)
	if err != nil {
		// team-lead ruling (CHAOS-4438, discard-on-error sweep): every error
		// this function returns must name the shape it happened in --
		// classifyStrandError already collapses the real DB error down to a
		// bare sentinel (ErrUnavailable/ErrNotAuthorized) to avoid leaking
		// raw PG detail, so the shape name is the only identifier left to
		// carry once that classification has happened. Wrapping (not
		// replacing) keeps errors.Is(_, ErrUnavailable) true for every
		// existing caller.
		return StrandRepairResult{}, fmt.Errorf("shape %q: survey: %w", shape.name, err)
	}
	eligible := make([]strandCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		switch candidate.disposition {
		case dispositionSkipJobLive:
			result.SkippedJobLive++
		case dispositionRearm:
			eligible = append(eligible, candidate)
		default:
			// confirmation-pass finding F1 (P3, codex, CHAOS-4438): an EARLIER
			// candidate in this same loop can already have incremented
			// result.SkippedJobLive before a LATER candidate hits this
			// default branch -- "nothing is counted yet at phase 1" is only
			// true up to the first classified candidate, not for the whole
			// loop. Return the accumulated `result`, not a fresh zero, same
			// fix shape as every other seam in this file.
			return result, fmt.Errorf(
				"shape %q: outbox %s (job_kind=%q): %w",
				shape.name, candidate.outboxID, candidate.jobKind, ErrUnavailable,
			)
		}
	}
	if len(eligible) == 0 {
		return result, nil
	}

	// Phase 2 -- execution state, on the DOMAIN pool, before any queue
	// transaction is open. r3 finding F2 (P2, codex, CHAOS-4438), applied
	// here too: `result` already carries real SkippedJobLive counts from
	// phase 1's classification above -- a phase 2 error must not discard
	// those.
	approved, live, settled, err := repair.filterByClaim(ctx, eligible, now)
	// confirmation pass 2 finding (P3, codex, CHAOS-4438): filterByClaim can
	// now return a non-zero live/settled alongside its own default-branch
	// error (an earlier candidate's counts, preserved for the same reason as
	// every other seam here) -- accumulate BEFORE checking err, not after,
	// or this call site silently re-introduces the exact discard the callee
	// was just fixed to avoid, one layer up.
	result.SkippedClaimLive += live
	result.SkippedClaimSettled += settled
	if err != nil {
		return result, fmt.Errorf("shape %q: filterByClaim: %w", shape.name, err)
	}
	if len(approved) == 0 {
		return result, nil
	}

	// Phase 3 -- lock, re-prove, and rearm on the queue pool. Same
	// reasoning: `result` already carries phases 1-2's real counts.
	rearmedRows, lost, err := repair.rearm(ctx, shape.lock, now, limit, approved)
	// confirmation pass 3 finding (P3, codex, CHAOS-4438): rearm can now
	// return a non-zero `lost` alongside its own write-loop error (an
	// observation of another transaction's already-committed race, preserved
	// for the same reason as every other seam here) -- accumulate BEFORE
	// checking err, not after, or this call site silently re-introduces the
	// exact discard the callee was just fixed to avoid, one layer up.
	result.Rearmed += len(rearmedRows)
	result.SkippedRaceLost += lost
	// Identities are reported for the provider-unit shape only -- see
	// StrandRepairResult.ProviderUnitRearms for why that shape and not the
	// other three. Populated from the SAME slice Rearmed is counted from, so
	// the two can never disagree about how many rows this pass recovered.
	if shape.name == providerUnitShapeName {
		for _, row := range rearmedRows {
			result.ProviderUnitRearms = append(result.ProviderUnitRearms, ProviderUnitRearm{
				OutboxID:   row.outboxID,
				DedupeKey:  row.dedupeKey,
				RiverJobID: row.riverJobID,
			})
		}
	}
	if err != nil {
		return result, fmt.Errorf("shape %q: rearm: %w", shape.name, err)
	}
	return result, nil
}

func (repair *StrandRepair) survey(
	ctx context.Context,
	query string,
	now time.Time,
	limit int,
) ([]strandCandidate, error) {
	rows, err := repair.queryQueue(ctx, query, now.UTC(), limit)
	if err != nil || rows == nil {
		return nil, classifyStrandError(err)
	}
	defer rows.Close()
	candidates := make([]strandCandidate, 0, limit)
	for rows.Next() {
		var found strandCandidate
		if err := rows.Scan(&found.outboxID, &found.riverJobID, &found.jobKind,
			&found.dedupeKey, &found.disposition); err != nil ||
			!uuidPattern.MatchString(found.outboxID) || found.riverJobID <= 0 ||
			found.jobKind == "" || found.dedupeKey == "" {
			return nil, ErrUnavailable
		}
		candidates = append(candidates, found)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(candidates) > limit {
		return nil, classifyStrandError(rows.Err())
	}
	return candidates, nil
}

// filterByClaim is the execution-state check the lease proxy used to stand in
// for. It reads worker_job_runs on the DOMAIN pool and refuses any candidate
// whose logical job either still holds a live claim or has already settled.
func (repair *StrandRepair) filterByClaim(
	ctx context.Context,
	candidates []strandCandidate,
	now time.Time,
) ([]strandCandidate, int, int, error) {
	kinds := make([]string, 0, len(candidates))
	keys := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		kinds = append(kinds, candidate.jobKind)
		keys = append(keys, candidate.dedupeKey)
	}
	rows, err := repair.queryDomain(ctx, claimStateSQL, now.UTC(), kinds, keys)
	if err != nil || rows == nil {
		return nil, 0, 0, classifyStrandError(err)
	}
	defer rows.Close()
	type claimKey struct{ kind, key string }
	claims := make(map[claimKey]string, len(candidates))
	for rows.Next() {
		var kind, key, disposition string
		if err := rows.Scan(&kind, &key, &disposition); err != nil {
			return nil, 0, 0, ErrUnavailable
		}
		claims[claimKey{kind, key}] = disposition
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, 0, classifyStrandError(rows.Err())
	}
	approved := make([]strandCandidate, 0, len(candidates))
	liveCount, settledCount := 0, 0
	for _, candidate := range candidates {
		switch claims[claimKey{candidate.jobKind, candidate.dedupeKey}] {
		case claimLive:
			liveCount++
		case claimSettled:
			settledCount++
		case "", claimReclaimable:
			// No row at all, or a row whose claim is reclaimable. Both mean a
			// fresh delivery reaches the handler rather than being ACKed as a
			// duplicate.
			approved = append(approved, candidate)
		default:
			// confirmation pass 2 finding (P3, codex, CHAOS-4438): an EARLIER
			// candidate in this same loop can already have incremented
			// liveCount/settledCount before a LATER candidate hits this
			// default branch -- unlike stepShape's phase-1 survey error, this
			// is a pure in-memory read-derived observation with no
			// transaction to roll back, so there is no state-consistency
			// reason to zero it. Return the accumulated counts, not a fresh
			// zero, same fix shape as every other seam in this file. approved
			// is still discarded (nil): the caller never processes it once
			// err != nil, and phase 3 must not run on an unclassified claim
			// state.
			return nil, liveCount, settledCount, fmt.Errorf(
				"outbox_id=%q job_kind=%q: %w", candidate.outboxID, candidate.jobKind, ErrUnavailable,
			)
		}
	}
	return approved, liveCount, settledCount, nil
}

func (repair *StrandRepair) rearm(
	ctx context.Context,
	query string,
	now time.Time,
	limit int,
	approved []strandCandidate,
) ([]strandCandidate, int, error) {
	ids := make([]string, 0, len(approved))
	jobIDs := make([]int64, 0, len(approved))
	for _, candidate := range approved {
		ids = append(ids, candidate.outboxID)
		jobIDs = append(jobIDs, candidate.riverJobID)
	}
	tx, err := repair.beginQueue(ctx)
	if err != nil || tx == nil {
		return nil, 0, classifyStrandError(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, query, now.UTC(), limit, ids, jobIDs)
	if err != nil || rows == nil {
		return nil, 0, classifyStrandError(err)
	}
	defer rows.Close()
	locked := make([]strandCandidate, 0, len(approved))
	for rows.Next() {
		var found strandCandidate
		if err := rows.Scan(&found.outboxID, &found.riverJobID, &found.jobKind,
			&found.dedupeKey, &found.disposition); err != nil ||
			!uuidPattern.MatchString(found.outboxID) || found.riverJobID <= 0 {
			return nil, 0, ErrUnavailable
		}
		// The locked re-read must still agree the delivery is terminal. A row
		// that turned live between the survey and the lock is dropped -- and
		// counted below rather than vanishing.
		if found.disposition == dispositionRearm {
			locked = append(locked, found)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, classifyStrandError(rows.Err())
	}
	// Anything approved that did not come back rearmable lost a race: another
	// replica took the row, or the delivery stopped being terminal.
	//
	// confirmation pass 3 finding (P3, codex, CHAOS-4438): `lost` is an
	// observation of OTHER, INDEPENDENT transactions' already-committed state
	// (another replica rearmed the row, or the row is currently held by a
	// concurrent transaction) -- it is established by the phase-3 lock query
	// above, before this transaction's own writes even begin, and is true
	// regardless of whether THIS transaction's writes below succeed or roll
	// back. `rearmed` is different: it counts writes made under `tx`, so a
	// later failure that rolls back `tx` correctly zeroes it -- nothing it
	// counted was ever persisted. Zeroing `lost` alongside `rearmed` on a
	// write-loop error was the bug: a real race loss, once observed here,
	// would never be re-observed on retry (the losing candidate is no longer
	// a candidate at all next time), so discarding it here means it is
	// permanently undercounted, not just delayed.
	lost := len(approved) - len(locked)
	rearmed := make([]strandCandidate, 0, len(locked))
	for _, found := range locked {
		deleted, err := repair.client.JobDeleteTx(ctx, tx, found.riverJobID)
		if err != nil || deleted == nil || deleted.ID != found.riverJobID {
			return nil, lost, classifyStrandError(err)
		}
		// The delete must have removed a terminal row. Re-checking the returned
		// state closes the window between the predicate and the delete: a job
		// that became runnable in between must not be removed.
		if !terminalRiverState(deleted.State) {
			return nil, lost, ErrUnavailable
		}
		command, err := tx.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET status = 'pending', next_attempt_at = $2,
				last_error_code = $3, last_error_detail = $4, last_error_at = $2,
				river_job_id = NULL, delivered_at = NULL,
				claim_token = NULL, claimed_at = NULL, claim_expires_at = NULL, updated_at = $2
			WHERE id = $1 AND status = 'delivered'`,
			found.outboxID, now.UTC(), strandRecoveryCode, strandRecoveryDetail)
		if err != nil || command.RowsAffected() != 1 {
			return nil, lost, classifyStrandError(err)
		}
		rearmed = append(rearmed, found)
	}
	if err := tx.Commit(ctx); err != nil {
		// Same reasoning: the commit failing rolls back every rearm this
		// transaction attempted (rearmed correctly returns nil), but has no
		// bearing on the OTHER transactions' already-committed changes that
		// `lost` observed.
		return nil, lost, classifyStrandError(err)
	}
	return rearmed, lost, nil
}

func terminalRiverState(state rivertype.JobState) bool {
	return state == rivertype.JobStateCompleted ||
		state == rivertype.JobStateDiscarded ||
		state == rivertype.JobStateCancelled
}

// classifyStrandError separates a denied statement from an unavailable
// database. Everything else stays ErrUnavailable, including a nil error on a
// path that should not have reached here.
//
// CHAOS-4429 (codex review finding, round 4): also called from
// repository.go. Before that fix, Repository's own methods returned bare
// ErrUnavailable for every pg failure with no SQLSTATE check at all, so a
// 42501 on the CORE outbox claim/dispatch path -- the actual mechanism this
// ticket is about -- was indistinguishable from a transient blip. Once
// ReconcilerLoop stopped treating every ErrUnavailable as fatal, that gap
// went from "loud crash-loop either way" to "silently retried forever
// behind one readyz gauge" for exactly the missing-grant class this
// function exists to keep legible. The name predates that reuse; it is not
// strand-specific behavior, only a strand-specific origin.
func classifyStrandError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == insufficientPrivilege {
		return ErrNotAuthorized
	}
	if err == nil {
		return ErrUnavailable
	}
	return unavailableWithCause{cause: err}
}

// unavailableWithCause is ErrUnavailable that keeps the database cause for the
// startup retry, which classifies it with a func its caller injects. Its text
// and its errors.Is chain are ErrUnavailable's alone: the cause can name the
// dial address and is never exposed to errors.Is or errors.As.
type unavailableWithCause struct{ cause error }

func (unavailableWithCause) Error() string { return ErrUnavailable.Error() }
func (unavailableWithCause) Unwrap() error { return ErrUnavailable }

const (
	claimLive        = "claim_live"
	claimSettled     = "claim_settled"
	claimReclaimable = "claim_reclaimable"
)

// claimStateSQL answers, for each candidate, whether a fresh delivery would
// actually reach its handler. It runs on the DOMAIN pool.
//
// worker_job_runs is unique on (job_kind, idempotency_key), and the outbox
// dedupe_key IS the envelope's idempotency key, so the pair identifies the
// logical job exactly. This is a direct read, not an inference.
//
// The three outcomes mirror PostgresIdempotency.Begin:
//
//   - claim_live: status 'running' with an unexpired lease. Begin returns
//     ClaimAlreadyComplete, so the rearmed job would be ACKed WITHOUT running
//     and the domain row would stay unfinished -- a strand manufactured by the
//     repair (CHAOS-3998). Refuse.
//   - claim_settled: status 'succeeded' or 'terminal'. Begin returns
//     ClaimAlreadyComplete or ClaimTerminal for these too, so a rearm is
//     equally futile. A lease-based proxy could never see this case at all,
//     because a settled row has no lease to reason about.
//   - claim_reclaimable: anything else -- 'retryable', or 'running' with an
//     expired lease. Begin takes the row over and the handler runs. Safe.
//
// A candidate with NO row is also safe: the first delivery creates it.
const claimStateSQL = `
	SELECT runs.job_kind, runs.idempotency_key,
		CASE
			WHEN runs.status = 'running'
				AND runs.lease_expires_at IS NOT NULL
				AND runs.lease_expires_at > $1
				THEN 'claim_live'
			WHEN runs.status IN ('succeeded', 'terminal') THEN 'claim_settled'
			ELSE 'claim_reclaimable'
		END AS disposition
	FROM public.worker_job_runs AS runs
	JOIN unnest($2::text[], $3::text[]) AS pair(job_kind, idempotency_key)
		ON pair.job_kind = runs.job_kind
		AND pair.idempotency_key = runs.idempotency_key
`

// Every query selects on DOMAIN state and reports a disposition rather than
// filtering, so a refusal is counted instead of vanishing.
//
// Safety in the three DAILY/WORK-GRAPH shapes below comes from the domain row,
// not from the job state. That is why they accept a `completed` delivery where
// both provider-unit repairs accept only `discarded`/`cancelled`: CHAOS-3991
// strands work by making a job report SUCCESS, so requiring a failed-looking
// job would miss every row those shapes exist for. The authoritative domain row
// is what proves the work never finished, and no rearm happens without it.
//
// repairStrandedProviderUnitSQL (further down) deliberately does NOT inherit
// that: a provider unit's domain row cannot distinguish "the handler ACKed
// without finishing" from "the handler never ran", so a completed delivery is
// left to the SyncRunUnit CAS. See that query's own comment.
//
// Only TERMINAL River deliveries are rearmed. A job River may still rescue is
// non-terminal by definition, so the stale-but-not-yet-rescuable window is
// excluded structurally rather than by recomputing River's rescue horizon --
// which would couple this SQL to RescueStuckJobsAfter and to each kind's
// timeout, and would silently re-break when either moved.
//
// # Why the idempotency claim is READ rather than inferred
//
// A live idempotency claim must never be rearmed past: that job would be ACKed
// as a duplicate success without reaching its handler, manufacturing a fresh
// strand instead of clearing one (CHAOS-3998).
//
// This was originally enforced WITHOUT reading worker_job_runs, by treating the
// domain lease as a proxy: same duration, same renewal divisor, same process,
// and the claim taken before the domain lease, so an expired domain lease was
// argued to imply an expired claim. Adversarial review broke that argument on
// the very path this repair exists for:
//
//   - the claim renewer runs on context.Background()
//     (internal/jobruntime/idempotency_postgres.go), so it keeps renewing for
//     as long as its row is 'running', while the DOMAIN renewer cancels the
//     work context and returns when a renewal fails
//     (internal/jobs/metrics/daily/daily.go). A domain lease can therefore
//     lapse while the claim is still being renewed.
//   - River's RESCUER stamps finalized_at on a job whose worker is still
//     alive. Any argument of the form "terminal for long enough implies the
//     claim is gone" assumed River finalizes only after the adapter returns,
//     which is exactly false on the rescuer path.
//
// The claim is now read directly on the domain pool (claimStateSQL above),
// which needs no new privilege and keeps execution state away from the
// queue-control role.
//
// # The residual window, and why it is strictly smaller
//
// The claim is read before the queue transaction opens, so a claim created
// between that read and the commit is not seen. That window is bounded three
// ways:
//
//  1. Only a running job can create a claim, and the only job that can exist
//     for this (kind, domain id) is the terminal delivery about to be deleted
//     -- there is nothing runnable in the window to create one.
//  2. Phase 3 re-reads the same predicate under FOR UPDATE ... SKIP LOCKED and
//     drops any row that stopped being terminal, so the mutation is a CAS on
//     the state the survey saw.
//  3. If a claim nevertheless became live, the rearmed job is ACKed as a
//     duplicate and the row simply remains stranded -- the same state as
//     before the pass, not a worse one.
//
// The proxy's hole, by contrast, was unbounded in time: any worker stalled with
// a live renewer qualified, for as long as it stalled.
//
// # Why the domain row is read but not locked
//
// The domain tables are joined without FOR UPDATE, and that cannot change:
// PostgreSQL requires UPDATE privilege to lock a row, and the queue-control
// role holds SELECT only.
//
// It is also unnecessary, though for a narrower reason than "the schema
// guarantees it". The database enforces uniqueness on dedupe_key alone, NOT on
// (kind, domain id). What makes the bound delivery the only job for that pair
// is how the keys are built, and that differs by domain:
//
//   - daily: the key is DERIVED from the domain id --
//     "metrics.daily_partition:"+partition.ID and
//     "metrics.daily_finalize:"+run.ID (internal/jobs/metrics/daily/publisher.go).
//   - work graph: the key is caller-supplied
//     (internal/jobs/workgraph/publisher.go passes request.IdempotencyKey
//     through), and holds only because
//     work_graph_execution_requests.idempotency_key is itself UNIQUE and one
//     per request row.
//
// So the property is real but rests on the publishers, not on a constraint,
// which is why the org and kind predicates below bind the row tightly rather
// than trusting the key alone. For the daily shapes the org lives ONLY on
// daily_metrics_runs -- daily_metrics_partitions carries no org_id column, a
// partition's org is reachable solely through its run_id foreign key -- so
// both shapes bind the envelope's organization_id against run.org_id, the
// partition shape via its run join and the finalize shape directly.
//
// # Why rearming is safe for every kind covered
//
// A rearmed row produces a job indistinguishable from a River retry of the same
// job: same kind, same args, same dedupe key, same domain row. Every kind here
// already runs with max_attempts > 1, so each handler is required to be
// re-enterable, and each domain layer fences re-entry with its own claim CAS.
//
// # How the survey reaches the outbox (CHAOS-8421)
//
// The outbox is bound to its domain row through `args #>> '{domain,id}'`, and
// worker_job_outbox has no index on that expression. With that binding alone
// the planner had one way in: a sequential scan of the whole outbox for EVERY
// candidate domain row. A development stack measured 34 running runs awaiting
// finalization, so the finalize survey read the 37k-row outbox 34 times per
// pass, once a second -- 38.7 sequential scans and 1.4 million rows every
// second, for a survey that returned nothing.
//
// The three daily/work-graph shapes therefore ALSO bind the River job to the
// domain row: `job.args @> {"domain": {"id": <domain id>}}`. River indexes
// river_job.args with GIN (river_job_args_index), and the outbox is unique on
// river_job_id, so the planner can now walk domain row -> River job -> outbox
// row through two indexes, and the cost of a pass no longer includes the size
// of the outbox at all.
//
// The added predicate is redundant by construction, which is what makes it
// safe: the relay builds a River job's args from the outbox row's own envelope
// and refuses the insert unless the two agree (inserter.go prepareRow and
// verifyInsertResult), so the job a row points at through river_job_id always
// carries that row's domain link. Every earlier predicate is kept, so the
// result can only be equal to the old one or smaller -- never wider.
//
// It is NOT done through dedupe_key, although the canonical key is derived
// from the domain id and that index exists too. The redrive publishers
// (PublishRedrivePartitionTx, PublishRedriveFinalizeTx) write keys of the form
// "<kind>:redrive:<domain id>:<nonce>", those rows strand exactly like the
// canonical ones, and an equality on the canonical key would drop them from
// the repair without a trace. The provider-unit shape is different and is left
// alone: it has always bound the exact key, and already reaches the outbox
// through uq_worker_job_outbox_dedupe_key.
//
// Two facts this rests on are pinned by tests rather than assumed: the GIN
// index is River's, not ours, so its presence after the pinned River
// migrations is asserted against a live database; and a River job whose args
// do not carry the domain link is refused, not rearmed.
const repairStrandedPartitionSQL = `
	SELECT outbox.id::text, job.id, outbox.job_kind, outbox.dedupe_key,
		CASE
			WHEN job.state::text NOT IN ('completed', 'discarded', 'cancelled') THEN 'skip_job_live'
			ELSE 'rearm'
		END AS disposition
	FROM public.worker_job_outbox AS outbox
	JOIN public.daily_metrics_partitions AS partition
		ON partition.id::text = outbox.args #>> '{domain,id}'
	JOIN public.daily_metrics_runs AS run
		ON run.id = partition.run_id
		AND run.org_id::text = outbox.args ->> 'organization_id'
	JOIN %s AS job
		ON job.id = outbox.river_job_id
		AND job.args @> jsonb_build_object('domain', jsonb_build_object('id', partition.id::text))
	WHERE outbox.job_kind = 'metrics.daily_partition'
		AND outbox.status = 'delivered'
		AND outbox.river_job_id IS NOT NULL
		AND outbox.args #>> '{domain,type}' = 'daily_metrics_partition'
		AND partition.status = 'running'
		AND partition.lease_expires_at IS NOT NULL
		AND partition.lease_expires_at <= $1
		AND run.status = 'running'
		%s
	ORDER BY outbox.delivered_at, outbox.id
	%s
	LIMIT $2::int
`

// The finalize shape additionally preserves ClaimFinalize's own eligibility
// rule, mirrored exactly rather than approximated. classifyLease reaches its
// reclaimable branch only when the finalize lease is non-NULL; with a NULL
// lease a 'running' finalization falls through to claimable, which excludes
// 'running', and settles -- so rearming that row would mint a finalizer
// ClaimFinalize then refuses. The pending/failed branch stays deliberately
// stricter than ClaimFinalize, which would claim those even under a live
// lease: being MORE permissive than the claimer is the dangerous direction,
// while being less permissive costs one pass of latency.
const repairStrandedFinalizeSQL = `
	SELECT outbox.id::text, job.id, outbox.job_kind, outbox.dedupe_key,
		CASE
			WHEN job.state::text NOT IN ('completed', 'discarded', 'cancelled') THEN 'skip_job_live'
			ELSE 'rearm'
		END AS disposition
	FROM public.worker_job_outbox AS outbox
	JOIN public.daily_metrics_runs AS run
		ON run.id::text = outbox.args #>> '{domain,id}'
		AND run.org_id::text = outbox.args ->> 'organization_id'
	JOIN %s AS job
		ON job.id = outbox.river_job_id
		AND job.args @> jsonb_build_object('domain', jsonb_build_object('id', run.id::text))
	WHERE outbox.job_kind = 'metrics.daily_finalize'
		AND outbox.status = 'delivered'
		AND outbox.river_job_id IS NOT NULL
		AND outbox.args #>> '{domain,type}' = 'daily_metrics_run'
		AND run.status = 'running'
		AND (
			(
				run.finalization_status = 'running'
				AND run.finalization_lease_expires_at IS NOT NULL
				AND run.finalization_lease_expires_at <= $1
			)
			OR (
				run.finalization_status IN ('pending', 'failed')
				AND (
					run.finalization_lease_expires_at IS NULL
					OR run.finalization_lease_expires_at <= $1
				)
			)
		)
		AND NOT EXISTS (
			SELECT 1 FROM public.daily_metrics_partitions AS sibling
			WHERE sibling.run_id = run.id
				AND sibling.status <> 'succeeded'
		)
		%s
	ORDER BY outbox.delivered_at, outbox.id
	%s
	LIMIT $2::int
`

// The work-graph shape carries one table for two kinds, so the request is
// bound by kind as well as by id -- the same pair PostgresStore.Claim keys on.
// The accepted states are exactly the two Claim will reclaim: 'pending', and
// 'running' with an expired lease. Every other state is excluded by
// CONSTRUCTION rather than by an exclusion list: listing only the reclaimable
// states means a state added to the table later is refused by default instead
// of silently inheriting eligibility. That also keeps 'ambiguous' -- which
// Claim refuses, and which CHAOS-3999's abandonment contract owns -- out of
// this sweep without naming it.
//
// investment.dispatch/chunk/finalize were deleted outright under CHAOS-4438
// (dead Go shells, zero producer ever) and dropped from this IN-list to
// match: registerKind's switch (internal/jobrescue/registry.go) has no case
// for them any more, so rearming a hypothetical row of one of these kinds
// would reset it to 'pending' with nothing left able to execute it -- the
// same requeue-into-a-void failure this query's own comment above is
// designed to prevent for every OTHER kind by refusing unknown states.
const repairStrandedWorkGraphSQL = `
	SELECT outbox.id::text, job.id, outbox.job_kind, outbox.dedupe_key,
		CASE
			WHEN job.state::text NOT IN ('completed', 'discarded', 'cancelled') THEN 'skip_job_live'
			ELSE 'rearm'
		END AS disposition
	FROM public.worker_job_outbox AS outbox
	JOIN public.work_graph_execution_requests AS request
		ON request.id::text = outbox.args #>> '{domain,id}'
		AND request.kind = outbox.job_kind
		AND request.org_id::text = outbox.args ->> 'organization_id'
	JOIN %s AS job
		ON job.id = outbox.river_job_id
		AND job.args @> jsonb_build_object('domain', jsonb_build_object('id', request.id::text))
	WHERE outbox.job_kind IN (
			'workgraph.build', 'investment.materialize'
		)
		AND outbox.status = 'delivered'
		AND outbox.river_job_id IS NOT NULL
		AND (
			(
				request.state = 'running'
				AND request.lease_expires_at IS NOT NULL
				AND request.lease_expires_at <= $1
			)
			OR (
				request.state = 'pending'
				AND request.claim_token IS NULL
				AND request.lease_expires_at IS NULL
			)
		)
		%s
	ORDER BY outbox.delivered_at, outbox.id
	%s
	LIMIT $2::int
`

// The provider-unit shape recovers the strand lane-sync-diag measured on
// sync run 115e6246: a delivered outbox row whose River delivery went
// TERMINAL while the unit sat 'dispatching' with no lease and no attempt, so
// nothing in the system could reach it again. The concrete instance was a
// Postgres restore -- five River attempts burned inside a 77-second window 16
// minutes after the restore, all five recorded as the fixed safeError string
// "dev-health job failed [retryable]" -- but the shape is general: any
// transport-side death that spends River's budget before the handler ever
// claims the unit lands here.
//
// # Why the dispatcher's own redispatch does not already fix this
//
// internal/syncdispatchruntime/claim_units.go re-claims the stale
// 'dispatching' unit every countdown and republishes it, and
// internal/joboutbox/producer.go's ON CONFLICT DO NOTHING then finds the
// existing row, agrees on kind/version/payload_hash, and returns nil --
// without looking at `status`. The row is 'delivered', which the relay's claim
// SQL (repository.go) will never pick up again, so each republish is a
// no-op reported as a success. Production reached 624 of them on one run.
// Rearming the row to 'pending' is the only thing that puts a fresh,
// executable delivery in front of the unit.
//
// # Disjointness, which is a correctness requirement here and not a nicety
//
// THREE paths can act on a provider-unit outbox row, and they must not
// overlap, because two of them RECOVER work and one DESTROYS it:
//
//  1. internal/joboutbox.TerminalDeliveryRepair -- River's unhandled-kind
//     rescue path. Requires state 'discarded' AND `attempt < max_attempts`
//     AND the last River error to be the literal rescue sentinel.
//  2. THIS shape -- the transport-death path. Requires 'cancelled', or
//     'discarded' with River's budget SPENT (`attempt >= max_attempts`),
//     which is the exact complement of (1)'s attempt predicate; 'cancelled'
//     is free because (1) matches 'discarded' only.
//  3. internal/syncreconciler.UnreclaimableSweep -- the destroy path, which
//     terminalizes the unit as failed. Its
//     selectTerminalDeliveryStatesSQL takes 'cancelled' at any attempt, or
//     'discarded' with the budget spent: the SAME River states this shape
//     takes.
//
// (2) and (3) are therefore NOT separated by River state, and cannot be: they
// are separated by `outbox.attempt_count < outbox.max_attempts` here and its
// complement in the sweep's own outbox read. attempt_count is the right clock
// because it is the only one that SURVIVES a rearm -- neither this repair's
// UPDATE nor TerminalDeliveryRepair's resets it, while `unit.attempts` stays 0
// for a unit no handler ever claimed (which is precisely the population both
// (2) and (3) select) and so separates nothing. Recovery gets the row while a
// delivery budget remains; once it is spent the sweep may destroy it, and the
// sweep is the last resort its own documentation already claims it is.
//
// Ordering the two loops is explicitly NOT relied on: they run in different
// reconcile passes, and unreclaimable_sweep.go's own doc comment refuses
// timing arguments for exactly this reason -- they stop being true during an
// incident, which is when both paths are live at once.
//
// # Bound
//
// `outbox.attempt_count < outbox.max_attempts` also bounds recovery itself. A
// unit whose replacement delivery dies the same way is rearmed again on the
// next pass, but only until the outbox row's own delivery budget (5, from the
// descriptor) is spent -- so a permanently broken transport costs at most a
// handful of retries, not an unbounded rearm loop that the sweep could never
// break into. This is the "requeue into a void" failure the work-graph shape's
// comment above guards against, in its bounded form.
//
// # Identity
//
// The unit is bound four ways -- the envelope's domain type, the domain id
// cast to uuid behind a format guard (never a text cast of unit.id, which is
// not sargable against the primary key: CHAOS-4092 turned exactly that into a
// 9.5h crash loop in a sibling repair), the org, and the derived dedupe key --
// mirroring repairProviderUnitTerminalDeliverySQL rather than inventing a
// second convention for the same table.
//
// A 'completed' delivery reports skip_job_live rather than being filtered out.
// For this shape that counter reads "the delivery is not in a rearmable
// terminal state", which is wider than its name suggests but keeps the
// refusal COUNTED instead of vanishing, per this file's standing rule. It is
// also the fail-closed direction: a completed delivery means the handler ACKed
// the job, and the SyncRunUnit CAS -- not this repair -- owns what happens
// next.
// # CHAOS-6890: the unit's own attempt count is not part of the proof
//
// This shape used to require `unit.attempts = 0` ("no handler ever claimed it").
// Prod run dbb92927 showed why that is not a proof of anything: unit 22488b42 had
// attempts 4, a worker heartbeat 33 hours old, no lease, and a `delivered` outbox
// row (attempt_count 1 of 5) whose River job was `discarded` 5/5 -- River's budget
// spent (provider budget-contention deferrals burn River attempts without bumping
// the unit's own counter), so the handler never reached its own exhaustion check. It
// sat `dispatching` for 33 hours: this repair refused it, the sweep refused it, the
// dispatcher reclaimed it every stale window into ErrDeliveryAlreadyTerminal, and the
// orphaned-unit repair counted it skipped_other_repair on every pass. What makes a
// delivery re-armable is that it is DEAD (cancelled, or discarded with River's budget
// spent), that the outbox delivery budget has not been spent, and that no lease
// exists; whether a handler ran once before does not change any of those. The lease
// predicate below is what protects a unit a live handler holds.
const repairStrandedProviderUnitSQL = `
	SELECT outbox.id::text, job.id, outbox.job_kind, outbox.dedupe_key,
		CASE
			WHEN job.state::text NOT IN ('discarded', 'cancelled') THEN 'skip_job_live'
			ELSE 'rearm'
		END AS disposition
	FROM public.worker_job_outbox AS outbox
	JOIN public.sync_run_units AS unit
		ON unit.id = CASE
			WHEN (outbox.args #>> '{domain,id}') ~
				'^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'
			THEN (outbox.args #>> '{domain,id}')::uuid
			ELSE NULL
		END
		AND unit.org_id = outbox.args ->> 'organization_id'
	JOIN public.sync_runs AS run
		ON run.id = unit.sync_run_id
		AND run.org_id = unit.org_id
	JOIN %s AS job
		ON job.id = outbox.river_job_id
	WHERE outbox.job_kind = 'sync.provider_unit'
		AND outbox.status = 'delivered'
		AND outbox.river_job_id IS NOT NULL
		AND outbox.args #>> '{domain,type}' = 'sync_run_unit'
		AND outbox.dedupe_key = 'sync.provider_unit:' || unit.id::text
		AND outbox.attempt_count < outbox.max_attempts
		AND job.finalized_at IS NOT NULL
		AND (
			job.state::text <> 'discarded'
			OR job.attempt >= job.max_attempts
		)
		AND unit.status = 'dispatching'
		AND unit.lease_owner IS NULL
		AND unit.lease_expires_at IS NULL
		AND (unit.available_at IS NULL OR unit.available_at <= $1)
		AND run.status IN ('planned', 'dispatching', 'running')
		%s
	ORDER BY outbox.delivered_at, outbox.id
	%s
	LIMIT $2::int
`

// retiredWorkgraphKinds are Go job kinds deleted outright under CHAOS-4438
// (registered handlers with zero producer anywhere -- same class as
// CHAOS-4243's earlier retirements). None of the strandShape queries above
// select them; retiredKindsSQL below is how this repair still notices one,
// rather than a row of this kind being invisible to every path here.
var retiredWorkgraphKinds = []string{
	"investment.dispatch",
	"investment.chunk",
	"investment.finalize",
}

// retiredKindsSQL surveys worker_job_outbox for any row naming a kind this
// worker fleet no longer has a handler for at all. Unlike the strandShape
// queries, this is not scoped to 'delivered' -- a retired-kind row is worth
// surfacing in ANY state, since nothing downstream can ever resolve it.
var retiredKindsSQL = `
	SELECT outbox.id::text, outbox.job_kind, coalesce(outbox.args ->> 'organization_id', '')
	FROM public.worker_job_outbox AS outbox
	WHERE outbox.job_kind IN (` + retiredKindsSQLList() + `)
	ORDER BY outbox.id
	LIMIT $1::int
`

// retiredKindsSQLList renders retiredWorkgraphKinds as SQL literals. They are literals, not a bound array, so the
// planner can prove the partial index of revision 0154 (WHERE job_kind IN the same list) in a generic plan too.
// The kinds are constants of this package, never input.
func retiredKindsSQLList() string {
	quoted := make([]string, len(retiredWorkgraphKinds))
	for index, kind := range retiredWorkgraphKinds {
		quoted[index] = "'" + strings.ReplaceAll(kind, "'", "''") + "'"
	}
	return strings.Join(quoted, ", ")
}
