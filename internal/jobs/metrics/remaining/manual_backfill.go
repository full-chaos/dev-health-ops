package remaining

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// maxDayScopedBackfillDays mirrors validateFamilyScope's own bound on
// dora/release_impact's BackfillDays (scopes.go: 1-90) -- the widest window
// a single succeeded partition could possibly cover, and therefore the
// furthest ahead of the requested day findNonZeroRowCoverage needs to look
// for an anchor that might contain it.
const maxDayScopedBackfillDays = 90

// ErrDayAlreadyCovered is returned by StartManualBackfillRun when a
// succeeded partition already provides UNAMBIGUOUS non-zero-row output for
// the requested day, or an AMBIGUOUS multi-day partition's window contains
// it (see findManualBackfillBlocker's doc comment for why an ambiguous
// aggregate is treated as covered rather than guessed at). Retrying would
// risk inserting a genuine duplicate row into an append-only table with no
// dedup on replay (CHAOS-4242's dora_metrics_daily finding) -- this is the
// one case the command refuses.
var ErrDayAlreadyCovered = errors.New("remaining metrics day is already covered by a succeeded partition")

// ErrDayInProgress is returned by StartManualBackfillRun when an automatic
// (post-sync or fixed-schedule) run for the requested day is still
// pending/running under a DIFFERENT generation. Its eventual completion is
// invisible to findManualBackfillBlocker's succeeded-only coverage check, so
// inserting a manual run alongside it risks both writing the same day
// (codex review, P1) -- this refuses rather than race it.
var ErrDayInProgress = errors.New("remaining metrics day already has an in-progress automatic run")

// ErrManualBackfillGenerationExhausted is returned by StartManualBackfillRun
// when every generation it tried (the base one plus
// maxManualBackfillGenerationBumps numbered retries) already exists in a
// terminal, not-usefully-covering state (failed/canceled, or succeeded with
// an unambiguous 0-row completion). Committing anyway and reporting
// "already_ran" would claim success while dispatching nothing (codex
// review, P2) -- a run stuck failing/canceling on every attempt is a real
// problem to surface, not paper over.
var ErrManualBackfillGenerationExhausted = errors.New(
	"remaining metrics manual backfill exhausted its retry-generation budget without dispatching new work",
)

// ErrUnsupportedManualBackfillFamily is returned for a family this command
// has no day-scoped default partition scope for.
// The message is dynamically constructed from ManualBackfillDayScopedFamilies
// to prevent drift (see TestManualBackfillErrorMessageExhaustsList).
func unsupportedManualBackfillFamilyError() error {
	return fmt.Errorf("remaining metrics family is not day-scoped for manual backfill (supported: %s)", strings.Join(ManualBackfillDayScopedFamilies, ", "))
}

// ManualBackfillDayScopedFamilies lists the families the `metrics remaining
// start` CLI verb accepts, in the stable order it prints them in help text.
// capacity, recommendations, and membership_backfill are valid
// remaining-metrics families (families.json) but their scopes are not
// day-keyed (capacity needs a GenerationSeed; recommendations/
// membership_backfill scope by window/repo set, not a calendar day), so a
// "--day" backfill has no well-defined meaning for them; all three are
// reachable through `metrics remaining trigger-backstop` instead.
//
// work_item_attribution (CHAOS-5016) is deliberately NOT listed here even
// though manualBackfillDayScope (below) supports it: `start`'s readback_hint
// assumes every family's writes table has a "day" column
// (manualBackfillReadbackTable, internal/workersctl/verbs_metrics_remaining.go) which is
// true for complexity/dora/release_impact but false for
// work_item_attribution's own tables (work_item_team_attributions and
// work_item_attribution_backstop_runs are keyed on computed_at/completed_at,
// no day column at all). It is reachable only through the purpose-built
// `metrics remaining trigger-backstop` verb instead (ManualBackstopTriggerFamilies
// below), which builds its own correct readback hint.
var ManualBackfillDayScopedFamilies = []string{"complexity", "dora", "release_impact"}

// ManualBackstopTriggerFamilies lists the families `metrics remaining
// trigger-backstop` (CHAOS-5016, generalized under CHAOS-5055) accepts --
// deliberately its OWN, narrower-by-design list, not an alias for
// ManualBackfillDayScopedFamilies above.
//
// trigger-backstop exists to let an operator target TODAY, which `metrics
// remaining start` refuses unconditionally for every family in
// ManualBackfillDayScopedFamilies (main.go's dispatchMetricsRemaining,
// "today itself is ALSO excluded"). Both verbs require --review-evidence;
// the difference is that `start` has no override for today at all, while
// this verb accepts one behind the explicit --today flag. Every family here
// shares ONE uniform flag policy regardless of its families.json `replay`
// mode
// (team-lead ruling, CHAOS-5055 -- superseding an earlier per-mode fork this
// comment used to describe): --day defaults to yesterday UTC, targeting
// today requires the explicit --today flag, and --review-evidence is always
// required. That uniform friction -- never a silently-inferred today, never
// a canned justification string -- is the safety mechanism for the
// append_latest_generation families (dora, release_impact, recommendations;
// TestManualBackstopTriggerFamiliesAllHaveAKnownReplayMode enumerates every
// family's mode so a reader sees why evidence matters, without forking
// dispatch behavior by mode); it does not by itself change dora's own
// advisory-lock serialization against the automatic path (still applied
// inside startManualTriggerRun via the family=="dora" branch below).
//
// capacity and recommendations reach this list through
// StartManualCapacityTriggerRun/StartManualRecommendationsTriggerRun (their
// own entry points below, NOT manualBackfillDayScope) because their Scope
// carries no day-window at all -- day is still the ScopeKey/dedup label for
// them (see startManualTriggerRun's own doc comment), never a compute
// window, exactly like work_item_attribution.
//
// membership_backfill reaches it through StartManualMembershipTriggerRun: its
// run is fenced behind a work-graph build the caller writes in the same
// transaction, as the nightly membership_backfill_daily_fanout binding does.
var ManualBackstopTriggerFamilies = []string{
	"work_item_attribution", "complexity", "dora", "release_impact",
	"capacity", "recommendations", "membership_backfill",
}

// manualBackfillDayScope builds a day-scoped family's default partition
// scope for a single day, byte-for-byte matching the field values
// internal/scheduler/fixed/producers.go's fixed-schedule fanout uses for the
// same family (backfill_days=1; dora's sink="auto"/interval="daily";
// release_impact's recomputation_window_days=7) -- so a manually started
// partition is indistinguishable, once dispatched, from one the fixed
// schedule would have created for that day.
//
// work_item_attribution (CHAOS-5016) is the one case here whose returned
// scope does NOT embed day at all: producers.go's
// work_item_attribution_daily_fanout binding always builds the same static
// {"version":1,"org_wide":true} placeholder, because
// WorkItemAttributionExecutor.ComputeOrg (work_item_attribution_native_clickhouse.go)
// takes only an org id and derives its own affected set from the
// work_item_attribution_backstop_runs watermark at call time -- the day
// argument here is used ONLY as this run's ScopeKey (run/partition identity
// and findManualBackfillBlocker's coverage key), never as a computation
// window. day is intentionally unused in this branch, not a bug.
func manualBackfillDayScope(family, day string) (json.RawMessage, error) {
	switch family {
	case "dora":
		return json.Marshal(map[string]any{
			"version": 1, "day": day, "backfill_days": 1,
			"sink": "auto", "interval": "daily",
		})
	case "complexity":
		return json.Marshal(map[string]any{
			"version": 1, "day": day, "backfill_days": 1,
		})
	case "release_impact":
		return json.Marshal(map[string]any{
			"version": 1, "day": day, "backfill_days": 1,
			"recomputation_window_days": 7,
		})
	case "work_item_attribution":
		return json.Marshal(map[string]any{"version": 1, "org_wide": true})
	default:
		return nil, unsupportedManualBackfillFamilyError()
	}
}

// manualCapacityTriggerScope builds capacity's Scope for a manual trigger,
// matching capacityScope's own validation (scopes.go): exactly one of
// all_teams=true (team_id/work_scope_id both absent) or all_teams=false with
// team_id set. history_days/simulations mirror
// RemainingMetricsFanoutProducer's own capacity_forecast_weekly_fanout
// binding (producers.go) so a manual trigger is indistinguishable, once
// dispatched, from one the fixed schedule would have created.
func manualCapacityTriggerScope(teamID *string, allTeams bool) (json.RawMessage, error) {
	if allTeams == (teamID != nil) {
		return nil, ErrInvalidState
	}
	payload := map[string]any{
		"version": 1, "all_teams": allTeams,
		"history_days": 90, "simulations": 10000,
	}
	if teamID != nil {
		payload["team_id"] = *teamID
	}
	return json.Marshal(payload)
}

// manualRecommendationsTriggerScope builds recommendations' Scope for a
// manual trigger. Unlike capacity, recommendationsScope (scopes.go) has no
// all_teams field: omitting team_id entirely IS the whole-organization case,
// matching RemainingMetricsFanoutProducer's own recommendations_daily_fanout
// binding ({"version":1,"window":14}, no team_id at all).
func manualRecommendationsTriggerScope(teamID *string, window int) (json.RawMessage, error) {
	payload := map[string]any{"version": 1, "window": window}
	if teamID != nil {
		payload["team_id"] = *teamID
	}
	return json.Marshal(payload)
}

// manualMembershipTriggerScope is the membership_backfill_daily_fanout
// binding's scope (producers.go): an empty repository list is the
// whole-organization projection.
func manualMembershipTriggerScope() (json.RawMessage, error) {
	return json.Marshal(map[string]any{"version": 1, "repo_ids": []string{}})
}

// ManualTriggerPrerequisite writes, in the trigger's own transaction, the
// work a manual run must wait for, and returns that work's completion key.
// generation is the generation the run is about to be inserted under.
type ManualTriggerPrerequisite func(ctx context.Context, tx pgx.Tx, generation string) (completionKey string, err error)

// manualTriggerGenerationSeedNamespace derives a manual capacity trigger's
// Monte Carlo seed. producers.go's own deterministicGenerationSeed hashes an
// Occurrence's Key, which does not exist for a manual call -- this hashes the
// request's own logical identity instead (family+org+day+generation), so a
// retried CLI invocation reusing the same generation reproduces the SAME
// seed. That determinism matters structurally, not just for tidiness:
// postgres.go's insertRun compares an ON-CONFLICT reload's stored Seed
// against the incoming request's GenerationSeed and treats a mismatch as
// state corruption, not idempotency -- a wall-clock or random seed here would
// make every retried manual capacity trigger fail that check.
func manualTriggerGenerationSeed(family, organizationID, day, generation string) int64 {
	digest := sha256.Sum256([]byte(family + "|" + organizationID + "|" + day + "|" + generation))
	return int64(binary.BigEndian.Uint64(digest[:8]) & 0x7fffffffffffffff)
}

// StartManualCapacityTriggerRun starts an operator-triggered capacity
// forecast (CHAOS-5055): capacity has no day-window (manualBackfillDayScope
// cannot express it) and requires a GenerationSeed StartManualBackfillRun
// never supplies, so it gets its own entry point rather than reusing that
// one. day is still the ScopeKey/dedup label (see startManualTriggerRun's
// doc comment) -- callers pass the same day/--today semantics as every other
// trigger-backstop family.
func (store *PostgresStore) StartManualCapacityTriggerRun(
	ctx context.Context,
	organizationID, day, generation string,
	teamID *string,
	allTeams bool,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	scope, err := manualCapacityTriggerScope(teamID, allTeams)
	if err != nil {
		return ManualBackfillOutcome{}, err
	}
	seed := manualTriggerGenerationSeed("capacity", organizationID, day, generation)
	return store.startManualTriggerRun(ctx, "capacity", organizationID, day, generation, scope, &seed, publisher)
}

// StartManualRecommendationsTriggerRun starts an operator-triggered
// recommendations compute (CHAOS-5055): recommendations scopes by
// team/window, not a calendar day, so it gets its own entry point rather
// than manualBackfillDayScope. day is still the ScopeKey/dedup label.
func (store *PostgresStore) StartManualRecommendationsTriggerRun(
	ctx context.Context,
	organizationID, day, generation string,
	teamID *string,
	window int,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	scope, err := manualRecommendationsTriggerScope(teamID, window)
	if err != nil {
		return ManualBackfillOutcome{}, err
	}
	return store.startManualTriggerRun(ctx, "recommendations", organizationID, day, generation, scope, nil, publisher)
}

// StartManualMembershipTriggerRun starts an operator-triggered membership
// projection. The membership executor has no readiness gate of its own
// (membership_native.go ComputePartition): it relies on the partition being
// fenced behind the organization's work-graph build. graphBuild writes that
// build and is required.
func (store *PostgresStore) StartManualMembershipTriggerRun(
	ctx context.Context,
	organizationID, day, generation string,
	graphBuild ManualTriggerPrerequisite,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	if graphBuild == nil {
		return ManualBackfillOutcome{}, ErrInvalidState
	}
	scope, err := manualMembershipTriggerScope()
	if err != nil {
		return ManualBackfillOutcome{}, err
	}
	return store.startManualTriggerRunAfter(ctx, "membership_backfill", organizationID, day, generation, scope, nil, graphBuild, publisher)
}

// ManualBackfillOutcome reports what StartManualBackfillRun did for one day.
type ManualBackfillOutcome struct {
	Day         string
	RunID       string
	PartitionID string
	// Generation is the ACTUAL generation the run was inserted (or found)
	// under -- the base generation the caller passed in, or one of its
	// numbered ":retry-N" bumps if the base was exhausted by a prior
	// terminal, not-usefully-covering run (codex review, P2). Callers
	// building a durable lookup query (e.g. `WHERE run.generation = ...`)
	// must use THIS value, not the generation they originally passed in --
	// they can differ.
	Generation string
	// AlreadyRan is true when this exact (org, family, generation, day)
	// request had already been started by a prior call (e.g. a retried CLI
	// invocation reusing the same generation) -- StartRunTx's own ON
	// CONFLICT DO NOTHING idempotency, surfaced here rather than treated as
	// an error.
	AlreadyRan bool
}

// StartManualBackfillRun starts an operator-triggered remaining-metrics run
// for one historical (organization, family, day) that no automatic trigger
// ever dispatched (CHAOS-4254 -- the prod recovery path for CHAOS-4384's
// frozen dora days). generation MUST be deterministic per LOGICAL request
// (the CLI derives "manual-backfill:<family>:<org>:<from>..<to>" from its
// own flags, not a wall-clock timestamp) so a retried CLI invocation reuses
// the SAME generation and lands on insertRun's ON CONFLICT DO NOTHING path
// instead of inserting a second run while the first is still
// pending/running (codex review, P1: coverage only recognizes SUCCEEDED
// partitions, so a timestamp-derived generation made a same-second retry
// indistinguishable from a genuinely new request). It must still differ
// from any post-sync/fixed-schedule generation, which the "manual-backfill:"
// prefix guarantees.
//
// Coverage rule -- deliberately NOT the same one StartRunTx's automatic
// family=="dora" block applies: that block treats ANY succeeded partition
// for a day that has already CLOSED as terminal coverage (CHAOS-4384),
// because for the automatic triggers a genuinely quiet closed day and a
// day nobody ever computed are indistinguishable, and reopening every
// closed 0-row day forever would burn a fresh run on every later trigger.
// This command refuses ONLY a NON-zero-row succeeded partition. A 0-row day
// -- open or closed -- is exactly the CHAOS-4384 failure shape this command
// exists to recover: the day was computed before its source data existed.
// Recomputing it is the entire point, so a closed 0-row day is backfillable
// here even though the automatic path would refuse to touch it again.
func (store *PostgresStore) StartManualBackfillRun(
	ctx context.Context,
	family, organizationID, day, generation string,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	if !store.valid() {
		return ManualBackfillOutcome{}, ErrUnavailable
	}
	if !validUUID(organizationID) {
		return ManualBackfillOutcome{}, ErrInvalidState
	}
	if !validDate(day) {
		return ManualBackfillOutcome{}, ErrInvalidState
	}
	scope, err := manualBackfillDayScope(family, day)
	if err != nil {
		return ManualBackfillOutcome{}, err
	}
	return store.startManualTriggerRun(ctx, family, organizationID, day, generation, scope, nil, publisher)
}

// startManualTriggerRun is the shared body every manual remaining-metrics
// trigger funnels through (CHAOS-5055 extraction): StartManualBackfillRun
// above builds its Scope via manualBackfillDayScope and passes
// generationSeed=nil; StartManualCapacityTriggerRun/
// StartManualRecommendationsTriggerRun below build their OWN Scope shape
// (team/window, no day-window at all) and, for capacity, a non-nil seed
// (postgres.go's StartRunTx requires exactly one XOR: GenerationSeed set iff
// family=="capacity").
//
// day is ALWAYS the ScopeKey/dedup label here regardless of family --
// RemainingMetricsFanoutProducer's own startOrganization (producers.go)
// sets ScopeKey to the occurrence's day unconditionally for every binding,
// including capacity/recommendations, so a manual trigger's dedup identity
// matches the scheduled run's for the same reason: day never means "the
// compute window" for those two, only "which run row this is."
func (store *PostgresStore) startManualTriggerRun(
	ctx context.Context,
	family, organizationID, day, generation string,
	scope json.RawMessage,
	generationSeed *int64,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	return store.startManualTriggerRunAfter(ctx, family, organizationID, day, generation, scope, generationSeed, nil, publisher)
}

// startManualTriggerRunAfter is startManualTriggerRun with an optional
// prerequisite. It runs once per attempted generation, before that attempt's
// insert, so a ":retry-N" run waits on its own prerequisite; for a request
// already in flight it rewrites the identical prerequisite, which its writer
// treats as idempotent.
func (store *PostgresStore) startManualTriggerRunAfter(
	ctx context.Context,
	family, organizationID, day, generation string,
	scope json.RawMessage,
	generationSeed *int64,
	prerequisite ManualTriggerPrerequisite,
	publisher PartitionPublisher,
) (ManualBackfillOutcome, error) {
	if !store.valid() {
		return ManualBackfillOutcome{}, ErrUnavailable
	}
	if !validUUID(organizationID) {
		return ManualBackfillOutcome{}, ErrInvalidState
	}
	if !validDate(day) {
		return ManualBackfillOutcome{}, ErrInvalidState
	}
	request, err := normalizeStartRunRequest(StartRunRequest{
		OrganizationID: organizationID,
		Family:         family,
		Generation:     generation,
		ScopeKey:       day,
		Scopes:         []json.RawMessage{scope},
		GenerationSeed: generationSeed,
	})
	if err != nil {
		store.observeScopeRefused(family, scopeRefusalReason(err))
		return ManualBackfillOutcome{}, err
	}

	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return ManualBackfillOutcome{}, ErrUnavailable
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	// An exact-scope family (capacity, recommendations) first takes the day-independent scope lock the
	// fixed schedule's FreshCoverage takes: the scheduled occurrence reads coverage and then inserts, and
	// a run labelled with another day must not slip in between (CHAOS-9587).
	if exact, _ := remainingCoverageScopeFilter(request.Family, request.Scopes[0]); exact {
		if err := lockFreshScope(ctx, tx, request.OrganizationID, request.Family, request.Scopes[0]); err != nil {
			return ManualBackfillOutcome{}, ErrUnavailable
		}
	}

	// Serialize against a concurrent dispatch for the SAME (org, family,
	// day). For "dora" this MUST be the exact same advisory-lock keyspace
	// StartRunTx's own family=="dora" block uses (postgres.go) --
	// ("remaining_metrics_dora_day", org+":"+day), no family segment --
	// otherwise the two never actually serialize against each other (codex
	// review, P1): a manual backfill and a concurrent post-sync/fixed-
	// schedule dispatch for the same org+day would each see no coverage and
	// insert their own append-only computation. complexity/release_impact
	// have no such automatic cross-generation collision, so they use a
	// manual-only key scoped by family, purely to self-serialize concurrent
	// manual invocations.
	lockNamespace, lockKey := "remaining_metrics_manual_backfill_day", request.OrganizationID+":"+request.Family+":"+day
	if request.Family == "dora" {
		lockNamespace, lockKey = "remaining_metrics_dora_day", request.OrganizationID+":"+day
	}
	if _, err := tx.Exec(ctx,
		"SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))", lockNamespace, lockKey,
	); err != nil {
		return ManualBackfillOutcome{}, ErrUnavailable
	}

	blockingRunID, reason, err := store.findManualBackfillBlocker(ctx, tx, request.OrganizationID, request.Family, day, generation, request.Scopes[0])
	if err != nil {
		return ManualBackfillOutcome{}, err
	}
	if reason == blockReasonInProgress {
		store.observeManualBackfill(family, "in_progress")
		return ManualBackfillOutcome{Day: day, RunID: blockingRunID}, ErrDayInProgress
	}
	if reason == blockReasonCovered {
		store.observeManualBackfill(family, "already_covered")
		return ManualBackfillOutcome{Day: day, RunID: blockingRunID}, ErrDayAlreadyCovered
	}

	// codex review, P1: generation is deterministic per LOGICAL request (see
	// the doc comment above), which is exactly what makes an in-flight retry
	// idempotent -- but it also means a PRIOR manual attempt that already
	// reached a terminal state under this same generation would otherwise be
	// stuck forever: insertRun's ON CONFLICT DO NOTHING always reloads that
	// same row, even after it legitimately needs recomputing (e.g. it
	// itself completed with 0 rows before source data existed, and the
	// operator is intentionally re-running the identical command once it
	// has). Bounded retry: each pass either inserts fresh (done) or finds an
	// existing row. A 'pending'/'running' reload is a genuine in-flight
	// retry -- stop and report it as "already_ran". Anything else
	// (failed/canceled, or succeeded) is safe to bump past: a succeeded
	// reload can only be an UNAMBIGUOUS 0-row completion here, because
	// findManualBackfillBlocker above already scanned every succeeded
	// partition for this org+family+window (across ALL generations, not
	// just this one) and would have refused this call outright had any real
	// or ambiguous coverage existed.
	attemptRequest := request
	var run Run
	var created, exhausted bool
	for attempt := 0; ; attempt++ {
		if prerequisite != nil {
			completionKey, err := prerequisite(ctx, tx, attemptRequest.Generation)
			if err != nil {
				return ManualBackfillOutcome{}, err
			}
			attemptRequest.PrerequisiteCompletionKey = completionKey
		}
		run, created, err = store.insertRun(ctx, tx, attemptRequest, publisher)
		if err != nil {
			return ManualBackfillOutcome{}, err
		}
		if created || run.Status == "pending" || run.Status == "running" {
			break
		}
		if attempt >= maxManualBackfillGenerationBumps {
			// codex review round 3, P2: every generation tried is terminal
			// and not usefully covering (findManualBackfillBlocker above
			// already ruled out real/ambiguous coverage, so this can only
			// be failed/canceled or an exhausted unambiguous 0-row chain).
			// Committing anyway and reporting "already_ran" would claim
			// success while dispatching nothing.
			exhausted = true
			break
		}
		attemptRequest.Generation = fmt.Sprintf("%s:retry-%d", generation, attempt+1)
	}

	if err := tx.Commit(ctx); err != nil {
		return ManualBackfillOutcome{}, ErrUnavailable
	}
	committed = true
	if exhausted {
		store.observeManualBackfill(family, "exhausted")
		return ManualBackfillOutcome{Day: day, RunID: run.ID, Generation: run.Generation}, ErrManualBackfillGenerationExhausted
	}
	// created is false when insertRun's own ON CONFLICT DO NOTHING branch
	// loaded an existing (still pending/running) run rather than inserting a
	// fresh one -- this exact (org, family, generation, day) request was
	// already started by a prior call and is genuinely in flight.
	outcome := "started"
	if !created {
		outcome = "already_ran"
	}
	store.observeManualBackfill(family, outcome)
	return ManualBackfillOutcome{
		Day:         day,
		RunID:       run.ID,
		PartitionID: deterministicPartitionID(run.ID, 1),
		Generation:  attemptRequest.Generation,
		AlreadyRan:  outcome == "already_ran",
	}, nil
}

// maxManualBackfillGenerationBumps bounds how many numbered-suffix
// generations StartManualBackfillRun will try before giving up: a run stuck
// failing/canceling on every attempt is a real problem worth surfacing as an
// error, not retrying indefinitely inside one call.
const maxManualBackfillGenerationBumps = 5

// isSameManualBackfillRequest reports whether runGeneration belongs to the
// SAME logical manual-backfill request as generation -- either the exact
// base generation, or one of its bounded ":retry-N" bumps StartManualBackfillRun
// mints when a prior attempt under this same request exhausted a terminal,
// not-usefully-covering generation (codex review round 3, P2). Without this,
// findManualBackfillBlocker would treat an operator's own still-pending
// retry-1 run as a FOREIGN in-progress collision on a subsequent identical
// invocation, refusing a request that should instead report "already_ran".
func isSameManualBackfillRequest(runGeneration, generation string) bool {
	return runGeneration == generation || strings.HasPrefix(runGeneration, generation+":retry-")
}

// remainingCoverageScopeFilter reports whether a coverage query must
// additionally require an EXACT partition.scope match (not merely a
// day/family/org match) for family, and the scope to match against
// (CHAOS-5055, codex adversarial review rounds 1 and 2). false for every
// family except capacity/recommendations -- day/family/org already
// identifies "this exact request" for them (their scope always embeds the
// true day, or falls back to run.scope_key, which is unconditionally the
// day) -- so their existing coverage semantics are byte-identical to
// before. For capacity/recommendations, requiring an exact match against
// the CALLER's own scope: their scope objects carry no day/backfill_days
// window semantics to disturb (manualCapacityTriggerScope/
// manualRecommendationsTriggerScope), so this is exact, not an
// approximation.
//
// EXACT equality, not jsonb CONTAINMENT (round 2 found containment unsafe,
// self-caught before shipping): capacity's scope always carries an explicit
// "all_teams" boolean, so containment (partition.scope @> requiredSubset)
// correctly rejects a per-team partition against an all-teams required
// subset (the values differ). recommendations has NO such explicit flag --
// omitting "team_id" entirely IS its all-teams case (recommendationsScope,
// scopes.go) -- so containment would let a PER-TEAM succeeded partition
// (scope = {"version":1,"window":14,"team_id":"X"}, a superset of keys)
// falsely satisfy an all-teams required subset ({"version":1,"window":14}),
// marking the fixed schedule's own all-teams occurrence as covered when
// only one team was ever actually computed -- every OTHER team in the org
// would then silently never get a scheduled recommendations run. Exact
// equality has no such asymmetry: a per-team scope is never equal to the
// all-teams scope regardless of which one is "required".
//
// Shared by TWO coverage checks (round 2, P1): findManualBackfillBlocker
// below (a manual trigger checking whether an EARLIER run -- manual or
// scheduled -- already covers it) and HasSucceededPartition (postgres.go;
// the fixed-schedule producer's own preflight, checking whether an EARLIER
// run -- manual or scheduled -- already covers ITS OWN about-to-fire
// occurrence). Round 1 fixed only the first call site, closing the
// manual-after-manual and manual-after-scheduled collision for distinct
// team/window scopes; round 2 found the REVERSE gap still open --
// capacity/recommendations/release_impact's fixed-schedule bindings had no
// SkipIfCovered coverage check at all (unlike dora's), so a manual trigger
// immediately followed by that day's scheduled run duplicated the compute
// and write. Both checks now use the identical exact-match rule so "does
// this exact scope already have a succeeded partition" means the same
// thing regardless of which trigger is asking.
func remainingCoverageScopeFilter(family string, scope json.RawMessage) (requireExactScope bool, filterScope json.RawMessage) {
	if family == "capacity" || family == "recommendations" {
		return true, scope
	}
	return false, json.RawMessage("{}")
}

// blockReason names why findManualBackfillBlocker refused a day.
type blockReason int

const (
	blockReasonNone blockReason = iota
	blockReasonInProgress
	blockReasonCovered
)

// findManualBackfillBlocker decides whether StartManualBackfillRun must
// refuse (organizationID, family, day), and why.
//
// blockReasonInProgress: a run under a DIFFERENT generation is still
// pending/running and its scope's [anchor-backfill_days+1, anchor] window
// contains day. Its eventual completion is invisible to the succeeded-only
// checks below, so inserting a manual run alongside it risks both writing
// the same day once each finishes (codex review, P1) -- even the advisory
// lock above does not help here, since it only serializes concurrent
// transactions, not a run that already committed and is still executing.
// A pending/running row under THIS SAME generation is excluded from this
// check -- that is simply this call's own prior insert not yet observed,
// which insertRun's ON CONFLICT DO NOTHING path already handles correctly
// (reported as "already_ran"); treating it as a foreign blocker would make
// a genuine idempotent retry refuse itself.
//
// blockReasonCovered: a succeeded partition's window contains day, and
// either:
//   - its own backfill_days == 1 -- an EXACT single-day partition, where
//     output_evidence's rows_written IS that day's own total,
//     unambiguously -- with non-zero evidence; or
//   - its backfill_days > 1 -- an aggregate spanning MULTIPLE days, which
//     CANNOT prove day itself got zero or non-zero rows (codex review, P1:
//     DORAExecutor.ComputePartition accumulates ONE total across the whole
//     window in dora_native.go, and complexity's compatibility-bridge
//     evidence carries no row count at all). An ambiguous multi-day
//     aggregate is treated as covered regardless of its zero/non-zero
//     value -- guessing "definitely 0 rows on this specific day" from a
//     multi-day total risks the opposite failure this command exists to
//     fix (silently skipping a day that already has real, duplicable
//     output). An operator who hits this should verify via the
//     readback_hint and, if genuinely uncovered, request a narrower
//     --day/--to range that does not land inside the ambiguous window.
//
// Bounded to anchors in [day, day+maxDayScopedBackfillDays-1] so this stays
// a targeted range read on the (org_id, family) index shape, not a full
// per-organization table scan.
//
// Keyed on COALESCE(partition.scope->>'day', run.scope_key), not
// partition.scope->>'day' alone: dora/complexity/release_impact's Scope
// always embeds the true day (manualBackfillDayScope, RemainingMetricsFanoutProducer's
// per-family Scope builders), so COALESCE resolves to that same value for
// them -- byte-identical to the prior behavior, including against
// manual_backfill_integration_test.go's seedSucceededDoraPartitionWithBackfillDays
// fixture, which (correctly, matching real callers) embeds the true day in
// Scope but -- unlike any real production caller -- passes an unrelated
// value as ScopeKey. work_item_attribution (CHAOS-5016) is the reason the
// fallback exists: its scope is the static {"version":1,"org_wide":true}
// placeholder with no "day" field at all, so partition.scope->>'day' alone
// reads NULL for it and would silently exclude every one of its rows from
// this query -- a coverage check that never finds anything covered defeats
// the whole point of asking. run.scope_key IS the day for every real
// work_item_attribution caller (RemainingMetricsFanoutProducer.Produce and
// StartManualBackfillRun both set ScopeKey: day unconditionally), so the
// fallback is exact for it, not a guess.
//
// scope is the FULL canonical Scope this request would insert (the same
// value startManualTriggerRun passes to normalizeStartRunRequest), required
// as an EXACT partition.scope match ONLY for families whose scope carries an
// identity axis beyond day -- currently capacity (team_id/all_teams) and
// recommendations (team_id, window); see remainingCoverageScopeFilter's doc
// comment for why exact match, not containment. Without it (codex
// adversarial review round 1, P1), this query's day-range filter alone made
// team A's succeeded capacity forecast read as "covering" team B's same-day
// request -- and team A's still-running forecast read as
// blockReasonInProgress for team B too -- because nothing here ever
// inspected partition.scope's team/window content. Day-scoped families skip
// the scope check entirely (see the call site), so their existing
// multi-day-window coverage behavior (backfill_days > 1, described above) is
// byte-identical to before this fix.
func (store *PostgresStore) findManualBackfillBlocker(
	ctx context.Context, tx pgx.Tx, organizationID, family, day, generation string, scope json.RawMessage,
) (runID string, reason blockReason, err error) {
	requested, parseErr := time.Parse("2006-01-02", day)
	if parseErr != nil {
		return "", blockReasonNone, ErrInvalidState
	}
	upperBound := requested.AddDate(0, 0, maxDayScopedBackfillDays-1).Format("2006-01-02")
	requireExactScope, scopeFilter := remainingCoverageScopeFilter(family, scope)
	rows, err := store.queryWindowRunRows(ctx, tx, organizationID, family, day, upperBound, requireExactScope, scopeFilter)
	if err != nil {
		return "", blockReasonNone, err
	}

	var coveredRunID string
	for _, row := range rows {
		anchor, parseErr := time.Parse("2006-01-02", row.anchorDay)
		if parseErr != nil {
			continue
		}
		if !windowContainsDay(anchor, row.backfillDays, requested) {
			continue // this partition's window does not contain the requested day
		}
		if (row.runStatus == "pending" || row.runStatus == "running") && !isSameManualBackfillRequest(row.generation, generation) {
			// The most actionable signal -- return immediately rather than
			// keep scanning for a "covered" reason that matters less.
			return row.runID, blockReasonInProgress, nil
		}
		if row.runStatus != "succeeded" || row.partitionStatus != "succeeded" {
			continue
		}
		if row.backfillDays > 1 || !isZeroRowEvidence(row.outputEvidence) {
			coveredRunID = row.runID
		}
	}
	if coveredRunID != "" {
		return coveredRunID, blockReasonCovered, nil
	}
	return "", blockReasonNone, nil
}

// windowRunRow is one partition of a pending, running or succeeded run whose
// anchor day lies in the range queryWindowRunRows was asked for.
type windowRunRow struct {
	runID           string
	generation      string
	runStatus       string
	partitionStatus string
	anchorDay       string
	backfillDays    int
	outputEvidence  *string
}

// windowContainsDay reports whether the window of backfillDays days ending on
// anchor holds day: the one containment rule every window check here shares.
func windowContainsDay(anchor time.Time, backfillDays int, day time.Time) bool {
	windowStart := anchor.AddDate(0, 0, -(backfillDays - 1))
	return !day.Before(windowStart) && !day.After(anchor)
}

// queryWindowRunRows reads the partitions of (org, family) runs that are
// pending, running or succeeded and whose anchor day (the partition's own day,
// else the run's scope key) lies in [fromDay, toDay]. The caller applies the
// window containment: an anchor late in the range can still hold an earlier
// day through its backfill_days. A pending run whose handoff is provably dead
// under deadHandoffReasonSQL (redrive.go -- the SAME predicate
// UnstartableRuns/terminalizeUnstartableRuns use, kept in one place on
// purpose) will never be claimed, so it can never become the genuine
// in-progress collision this query exists to catch, and is left out; 'running'
// and 'succeeded' rows are untouched by that exclusion.
func (store *PostgresStore) queryWindowRunRows(
	ctx context.Context, tx pgx.Tx, organizationID, family, fromDay, toDay string,
	requireExactScope bool, scopeFilter json.RawMessage,
) ([]windowRunRow, error) {
	rows, err := tx.Query(ctx, `
SELECT run.id::text, run.generation, run.status, partition.status,
       coalesce(partition.scope->>'day', run.scope_key),
       coalesce((partition.scope->>'backfill_days')::int, 1), partition.output_evidence
FROM public.remaining_metric_partitions AS partition
JOIN public.remaining_metric_runs AS run ON run.id = partition.run_id
WHERE run.org_id = $1::uuid AND run.family = $2
  AND run.status IN ('pending', 'running', 'succeeded')
  AND coalesce(partition.scope->>'day', run.scope_key) >= $3
  AND coalesce(partition.scope->>'day', run.scope_key) <= $4
  AND (NOT $5 OR partition.scope = $6::jsonb)
  AND NOT (run.status = 'pending' AND `+deadHandoffReasonSQL+` <> 'deliverable')`,
		organizationID, family, fromDay, toDay, requireExactScope, scopeFilter,
	)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer rows.Close()
	var out []windowRunRow
	for rows.Next() {
		var row windowRunRow
		if err := rows.Scan(&row.runID, &row.generation, &row.runStatus, &row.partitionStatus, &row.anchorDay, &row.backfillDays, &row.outputEvidence); err != nil {
			return nil, ErrUnavailable
		}
		out = append(out, row)
	}
	if rows.Err() != nil {
		return nil, ErrUnavailable
	}
	return out, nil
}
