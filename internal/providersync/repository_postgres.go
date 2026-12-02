package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/workersignals"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/syncrunrollup"
	"github.com/full-chaos/dev-health-ops/internal/workitemcontract"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresRepository's Metrics field is deliberately optional (nil-safe on
// every Record* call, see providerfoundation.Metrics) so every existing and
// test-only construction site keeps compiling unchanged.
type PostgresRepository struct {
	Pool    *pgxpool.Pool
	Metrics *providerfoundation.Metrics
	// renewPool carries lease renewals on a connection of its own (see
	// NewPostgresRepository); nil in a hand-built repository, which renews on Pool.
	renewPool *pgxpool.Pool
	// RepositoryIdentities, when set, is the auth outbox a `repos` effect commit
	// appends its repository identity events to (WORKER_REPO_IDENTITY_OUTBOX).
	RepositoryIdentities RepositoryIdentityAppender
	// storeRetrySleep and commitTx are test seams (store_transient.go); nil in
	// production.
	storeRetrySleep func(ctx context.Context, next int) error
	commitTx        func(ctx context.Context, tx pgx.Tx) error
}

// NewPostgresRepository constructs the production unit repository. metrics is
// variadic and optional (at most the first is used), matching the convention
// already used by NewNativeDispatchSyncRunService's observers parameter, so
// every existing one-argument call site keeps compiling. Record* calls no-op
// on a nil receiver, so omitting it is safe -- pass the process's shared
// providerfoundation.Metrics instance to make unit claim/fail counts
// observable on the same /metrics surface as fetch-level telemetry
// (CHAOS-4078: the pr-reviews/pr-comments/tests alias-fold datasets that
// CHAOS-4125 found stuck at 100% failure needed exactly this -- a
// per-dataset, per-reason failure counter, not just a durable DB row nobody
// is alerting on).
func NewPostgresRepository(pool *pgxpool.Pool, metrics ...*providerfoundation.Metrics) (*PostgresRepository, error) {
	if pool == nil {
		return nil, ErrInvalidConfiguration
	}
	var repositoryMetrics *providerfoundation.Metrics
	if len(metrics) > 0 {
		repositoryMetrics = metrics[0]
	}
	// CHAOS-6889: a lease heartbeat must not queue behind the work it keeps
	// alive. The work pool is small (4 by default) and a dispatch pass or a sync
	// unit can hold every connection for as long as it runs; a renewal that had to
	// wait for one ran into its deadline, was read as a lost lease, and cancelled
	// a healthy unit. Renewals go through a one-connection pool on the SAME login
	// (the readiness probe pool's pattern), so they are independent of the slots
	// the work uses. pgxpool dials lazily: nothing connects until the first renewal.
	config := pool.Config().Copy()
	config.MaxConns, config.MinConns = 1, 0
	renewPool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("provider sync lease renewal pool: %w", err)
	}
	return &PostgresRepository{Pool: pool, Metrics: repositoryMetrics, renewPool: renewPool}, nil
}

// Close releases the lease renewal pool. The work pool belongs to the caller.
func (repository *PostgresRepository) Close() {
	if repository != nil && repository.renewPool != nil {
		repository.renewPool.Close()
	}
}

func (repository *PostgresRepository) Claim(ctx context.Context, request ClaimRequest) (Claim, error) {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		request.validate() != nil || request.OrgID == "" {
		return Claim{}, ErrInvalidConfiguration
	}
	var claim Claim
	var processorFlags, datasetOptions, unitResult, sourceMetadata, integrationConfig []byte
	var backfillTiling bool
	var backfillNextBefore *time.Time
	err := repository.Pool.QueryRow(
		ctx,
		claimUnitSQL,
		request.UnitID,
		request.Owner,
		request.Now.UTC(),
		request.Now.UTC().Add(request.LeaseDuration),
		request.AllowExpiredRecovery,
		request.OrgID,
	).Scan(
		&claim.ID,
		&claim.SyncRunID,
		&claim.OrgID,
		&claim.IntegrationID,
		&claim.SourceID,
		&claim.Provider,
		&claim.Dataset,
		&claim.CostClass,
		&claim.Mode,
		&claim.SinceAt,
		&claim.BeforeAt,
		&processorFlags,
		&unitResult,
		&claim.Attempt,
		&claim.LeaseExpiresAt,
		&claim.Recovered,
		&claim.SourceExternalID,
		&claim.SourceName,
		&sourceMetadata,
		&datasetOptions,
		&integrationConfig,
		&claim.CredentialID,
		&claim.CredentialFingerprint,
		&claim.AuthSource,
		&backfillTiling,
		&backfillNextBefore,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, repository.classifyUnclaimable(ctx, request)
	}
	if err != nil {
		return Claim{}, ErrInvalidConfiguration
	}
	claim.Owner = request.Owner
	if backfillTiling {
		claim.BackfillNext = &BackfillNextWindow{BeforeAt: backfillNextBefore}
	}
	if decodeErr := decodeClaimJSON(processorFlags, &claim.ProcessorFlags); decodeErr != nil {
		return Claim{}, decodeErr
	}
	if decodeErr := decodeClaimDocuments(
		&claim, datasetOptions, unitResult, sourceMetadata, integrationConfig,
	); decodeErr != nil {
		return Claim{}, decodeErr
	}
	if err := claim.Validate(); err != nil {
		return Claim{}, err
	}
	// CHAOS-4078: attribute the claim to whichever alias dataset(s) it
	// actually represents, not just the persisted canonical identity -- see
	// metricDatasetKeys.
	for _, datasetKey := range metricDatasetKeys(claim.Dataset, claim.ProcessorFlags) {
		repository.Metrics.RecordUnitClaimed(claim.Provider, datasetKey)
	}
	return claim, nil
}

// classifyUnclaimable tells a unit that failed for good in a terminal run (an operator cancel, the
// feature gate) apart from one that is not claimable for now, after claimUnitSQL returned no row.
// Every other answer, a failed read included, stays ErrUnitNotClaimable (the caller retries).
func (repository *PostgresRepository) classifyUnclaimable(ctx context.Context, request ClaimRequest) error {
	closed := &UnitClosedError{}
	if err := repository.Pool.QueryRow(ctx, closedUnitSQL, request.UnitID, request.OrgID, closedUnitCategories).Scan(
		&closed.SyncRunID, &closed.Provider, &closed.Dataset, &closed.Mode, &closed.Category,
	); err != nil {
		return ErrUnitNotClaimable
	}
	return closed
}

// decodeClaimDocuments decodes the four JSON documents that ride along with a
// claimed unit into their claim fields. Every document must decode into its
// own target: the claim SQL coalesces each column to '{}', so distinct
// columns routinely carry byte-identical JSON, and pairing raw text with
// targets through a map literal would collapse those duplicates and leave all
// but one target untouched.
func decodeClaimDocuments(
	claim *Claim,
	datasetOptions, unitResult, sourceMetadata, integrationConfig []byte,
) error {
	for _, document := range []struct {
		raw    []byte
		target *map[string]any
	}{
		{datasetOptions, &claim.DatasetOptions},
		{unitResult, &claim.Result},
		{sourceMetadata, &claim.SourceMetadata},
		{integrationConfig, &claim.IntegrationConfig},
	} {
		if err := json.Unmarshal(document.raw, document.target); err != nil {
			return ErrInvalidConfiguration
		}
	}
	return nil
}

// Complete atomically terminalizes the authoritative unit, advances its
// monotonic watermark, and arms the existing finalize outbox. Queue state is
// never treated as the product-state completion record.
func (repository *PostgresRepository) Complete(
	ctx context.Context,
	claim Claim,
	result map[string]any,
	watermark *time.Time,
	startedAt time.Time,
	completedAt time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || result == nil || startedAt.IsZero() ||
		completedAt.Before(startedAt) {
		return ErrInvalidConfiguration
	}
	var err error
	result, watermark, err = applyGitHubWorkItemsIncompletePolicy(
		claim.Provider, claim.Dataset, result, watermark,
	)
	if err != nil {
		return err
	}
	datasetKeys, auditedResult, err := workItemAliasCompletionMetadata(
		claim.Provider, claim.Dataset, claim.ProcessorFlags, result,
	)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(auditedResult)
	if err != nil {
		return ErrInvalidConfiguration
	}
	return repository.retryUnitWrite(ctx, claim, "success", completedAt, func() (func(bool), error) {
		return repository.completeTx(ctx, claim, encoded, datasetKeys, watermark, startedAt, completedAt)
	})
}

// completeTx is one attempt of Complete's transaction. Every step before
// COMMIT is a statement of tx; the logs, metric and wake it returns run once
// per committed outcome.
func (repository *PostgresRepository) completeTx(
	ctx context.Context, claim Claim, encoded []byte, datasetKeys []string, watermark *time.Time,
	startedAt, completedAt time.Time,
) (func(bool), error) {
	const write = storeWriteComplete
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrInvalidConfiguration)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	command, err := tx.Exec(ctx, completeUnitSQL,
		claim.ID, claim.Owner, completedAt.UTC(),
		int(completedAt.Sub(startedAt).Seconds()), encoded,
	)
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	if command.RowsAffected() != 1 {
		return nil, ErrLeaseLost
	}
	rollupCompleted, rollupFailed, rollupTotal, err := bumpSyncRunRollup(ctx, tx, claim.SyncRunID)
	if err != nil {
		return nil, storeErr(write, storeStepBump, err, ErrInvalidConfiguration)
	}
	// CHAOS-4114: stamp the durable executed-proof ledger from the row this
	// transaction just terminalized, inside the same transaction. It reads
	// the persisted row -- not `encoded` -- with the identical predicate the
	// legacy whole-table evidence scan used, so the ledger and the query it
	// replaces cannot drift apart. A failure here rolls the completion back
	// rather than committing a unit whose proof was silently not recorded:
	// the gate's whole value is that its evidence matches reality.
	if err := RecordExecutedProofTerminal(ctx, tx, claim.ID, completedAt); err != nil {
		return nil, storeErr(write, storeStepProof, err, ErrInvalidConfiguration)
	}
	// The prepared effect payload is recovery state, not a product record.
	// Delete it in the same transaction that terminalizes the unit so any
	// later watermark/outbox failure rolls both operations back together.
	if _, err := tx.Exec(
		ctx, deletePreparedRouteSnapshotSQL,
		claim.OrgID, claim.ID, claim.GenerationKey(),
	); err != nil {
		return nil, storeErr(write, storeStepSnapshotDelete, err, ErrInvalidConfiguration)
	}
	// The chunk tables are additive during rolling migration. Older test and
	// deployment fixtures may terminalize a legacy unit before 0102 is
	// installed, so probe the catalog before issuing the cleanup statement.
	if err := deletePreparedChunkStateTx(ctx, tx, claim); err != nil {
		return nil, storeErr(write, storeStepChunkDelete, err, ErrInvalidConfiguration)
	}
	// A terminal success proves the provider capability is back, regardless of
	// whether this attempt happened to advance a watermark, so this runs
	// unconditionally rather than inside the watermark block below.
	if _, err := tx.Exec(ctx, clearDatasetUnavailableSQL,
		claim.OrgID, claim.IntegrationID, claim.Dataset,
	); err != nil {
		return nil, storeErr(write, storeStepDatasetClear, err, ErrInvalidConfiguration)
	}
	// The clamp WARN of each watermark is held until COMMIT: a refused attempt
	// wrote no watermark.
	var clampLogs []func()
	if watermark != nil {
		for _, datasetKey := range datasetKeys {
			// THE write boundary (CHAOS-3412 C10(c), CHAOS-3427). Every Go
			// watermark write routes through normalizeWatermarkWrite: routes
			// that prefer a provider-supplied watermark over claim.BeforeAt
			// bypass every planner-side clamp otherwise, and the INSERT half
			// of the upsert has no monotonic gate at all to fall back on.
			normalized, clampLog := normalizeWatermarkWrite(
				*watermark, claim.BeforeAt, completedAt,
				claim.OrgID, claim.SourceExternalID, datasetKey,
			)
			if _, err := tx.Exec(ctx, upsertWatermarkSQL,
				uuid.New(), claim.OrgID, claim.SourceExternalID, datasetKey,
				normalized, completedAt.UTC(),
			); err != nil {
				return nil, storeErr(write, storeStepWatermark, err, ErrInvalidConfiguration)
			}
			clampLogs = append(clampLogs, clampLog)
		}
	}
	// syncrunrollup.ArmFinalize, not a local statement: this is the seam the
	// recovery writers (UnreclaimableSweep, LeaseRepair) were missing, so the
	// SQL now lives beside Bump where every terminal-status writer reaches it.
	if err := syncrunrollup.ArmFinalize(ctx, tx, claim.SyncRunID, claim.OrgID, completedAt); err != nil {
		return nil, storeErr(write, storeStepFinalize, err, ErrInvalidConfiguration)
	}
	afterCommit := func(rollupKnown bool) {
		for _, clampLog := range clampLogs {
			clampLog()
		}
		repository.recordRollupBump(ctx, claim.SyncRunID, "success", rollupKnown, rollupCompleted, rollupFailed, rollupTotal)
		repository.wakeDispatch(ctx, claim, completedAt)
	}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrInvalidConfiguration)
	}
	return afterCommit, nil
}

// CompleteLinearWorkItemFamily is the typed completion boundary for the
// Linear five-alias family. It writes the canonical unit audit and all five
// alias watermarks in one PostgreSQL transaction; callers cannot accidentally
// complete one alias while leaving the others unadvanced. The generic
// Complete method remains for legacy providers and is intentionally not used
// by this proof path.
func (repository *PostgresRepository) CompleteLinearWorkItemFamily(
	ctx context.Context,
	claim Claim,
	result LinearWorkItemsCompletionResult,
	startedAt time.Time,
	completedAt time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || startedAt.IsZero() || completedAt.Before(startedAt) ||
		ValidateLinearWorkItemsCompletion(claim, result) != nil {
		return ErrInvalidConfiguration
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return ErrInvalidConfiguration
	}
	return repository.retryUnitWrite(ctx, claim, "success", completedAt, func() (func(bool), error) {
		return repository.completeLinearWorkItemFamilyTx(ctx, claim, encoded, result.Watermark, startedAt, completedAt)
	})
}

// completeLinearWorkItemFamilyTx is one attempt of CompleteLinearWorkItemFamily's
// transaction. Every step before COMMIT is a statement of tx; the metric, log
// and wake after COMMIT run once per committed outcome.
func (repository *PostgresRepository) completeLinearWorkItemFamilyTx(
	ctx context.Context, claim Claim, encoded []byte, watermark time.Time,
	startedAt, completedAt time.Time,
) (func(bool), error) {
	const write = storeWriteCompleteLinearFamily
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrInvalidConfiguration)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	command, err := tx.Exec(ctx, completeUnitSQL,
		claim.ID, claim.Owner, completedAt.UTC(),
		int(completedAt.Sub(startedAt).Seconds()), encoded,
	)
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	if command.RowsAffected() != 1 {
		return nil, ErrLeaseLost
	}
	rollupCompleted, rollupFailed, rollupTotal, err := bumpSyncRunRollup(ctx, tx, claim.SyncRunID)
	if err != nil {
		return nil, storeErr(write, storeStepBump, err, ErrInvalidConfiguration)
	}
	// CHAOS-4114: stamp the durable executed-proof ledger from the row this
	// transaction just terminalized, inside the same transaction. It reads
	// the persisted row -- not `encoded` -- with the identical predicate the
	// legacy whole-table evidence scan used, so the ledger and the query it
	// replaces cannot drift apart. A failure here rolls the completion back
	// rather than committing a unit whose proof was silently not recorded:
	// the gate's whole value is that its evidence matches reality.
	if err := RecordExecutedProofTerminal(ctx, tx, claim.ID, completedAt); err != nil {
		return nil, storeErr(write, storeStepProof, err, ErrInvalidConfiguration)
	}
	if _, err := tx.Exec(ctx, deletePreparedRouteSnapshotSQL,
		claim.OrgID, claim.ID, claim.GenerationKey(),
	); err != nil {
		return nil, storeErr(write, storeStepSnapshotDelete, err, ErrInvalidConfiguration)
	}
	// The clamp WARN of each watermark is held until COMMIT: a refused attempt
	// wrote no watermark.
	var clampLogs []func()
	for _, datasetKey := range workitemcontract.FamilyDatasets() {
		normalized, clampLog := normalizeWatermarkWrite(
			watermark, claim.BeforeAt, completedAt,
			claim.OrgID, claim.SourceExternalID, datasetKey,
		)
		if _, err := tx.Exec(ctx, upsertWatermarkSQL,
			uuid.New(), claim.OrgID, claim.SourceExternalID, datasetKey,
			normalized, completedAt.UTC(),
		); err != nil {
			return nil, storeErr(write, storeStepWatermark, err, ErrInvalidConfiguration)
		}
		clampLogs = append(clampLogs, clampLog)
		if _, err := tx.Exec(ctx, clearDatasetUnavailableSQL,
			claim.OrgID, claim.IntegrationID, datasetKey,
		); err != nil {
			return nil, storeErr(write, storeStepDatasetClear, err, ErrInvalidConfiguration)
		}
	}
	// syncrunrollup.ArmFinalize, not a local statement: this is the seam the
	// recovery writers (UnreclaimableSweep, LeaseRepair) were missing, so the
	// SQL now lives beside Bump where every terminal-status writer reaches it.
	if err := syncrunrollup.ArmFinalize(ctx, tx, claim.SyncRunID, claim.OrgID, completedAt); err != nil {
		return nil, storeErr(write, storeStepFinalize, err, ErrInvalidConfiguration)
	}
	afterCommit := func(rollupKnown bool) {
		for _, clampLog := range clampLogs {
			clampLog()
		}
		repository.recordRollupBump(ctx, claim.SyncRunID, "success", rollupKnown, rollupCompleted, rollupFailed, rollupTotal)
		repository.wakeDispatch(ctx, claim, completedAt)
	}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrInvalidConfiguration)
	}
	return afterCommit, nil
}

const deletePreparedRouteSnapshotSQL = `
DELETE FROM public.sync_run_unit_effect_snapshots
WHERE org_id = $1 AND sync_run_unit_id = $2 AND generation = $3`

// ReleaseForRetry returns a live claim to dispatching for the same River job's
// bounded retry. A process death cannot call this method; expired-lease
// recovery remains the fresh-process path in Claim.
func (repository *PostgresRepository) ReleaseForRetry(
	ctx context.Context,
	claim Claim,
	now time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || now.IsZero() {
		return ErrInvalidConfiguration
	}
	// The release runs in a transaction of its own so a connection lost at its
	// COMMIT is settled by the same read-back as the terminal writes: the
	// release stamps updated_at with now, a value only this call writes.
	return repository.retryUnitWrite(ctx, claim, "dispatching", now, func() (func(bool), error) {
		return repository.releaseForRetryTx(ctx, claim, now)
	})
}

// releaseForRetryTx is one attempt of ReleaseForRetry. Every database error
// that is not transient answers ErrLeaseLost, as the release always did.
func (repository *PostgresRepository) releaseForRetryTx(
	ctx context.Context, claim Claim, now time.Time,
) (func(bool), error) {
	const write = storeWriteRelease
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrLeaseLost)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	command, err := tx.Exec(ctx, releaseForRetrySQL, claim.ID, claim.Owner, now.UTC())
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	if command.RowsAffected() != 1 {
		return nil, ErrLeaseLost
	}
	afterCommit := func(bool) {}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrLeaseLost)
	}
	return afterCommit, nil
}

// DeferForBudgetContention records a healthy request-reservation collision.
// It is intentionally separate from the Python planner's intrinsic
// budget_deferred episode: a sibling holding a short-lived HTTP slot says
// nothing about whether this unit can fit the configured sync budget.
// RateLimitEpisode is the persisted rate-limit deferral bookkeeping for one
// unit. Python carries the equivalent state in task kwargs
// (rate_limit_deferrals / rate_limit_first_seen_at); Go keeps it on the row so
// a process restart resumes the same episode rather than starting a fresh
// 2-hour budget.
type RateLimitEpisode struct {
	Deferrals   int
	FirstSeenAt *time.Time
	// Checkpoint is the unit's live chunk checkpoint position; nil when the
	// unit has no checkpoint row of its own generation.
	Checkpoint *RateLimitProgressMark
	// Mark is the checkpoint position the last rate-limit deferral stored in
	// result.rate_limit_progress_mark; nil before the first one.
	Mark *RateLimitProgressMark
}

// RateLimitProgressMark is a chunked walk's durable position.
type RateLimitProgressMark struct {
	PreparedChunks int64 `json:"prepared_chunks"`
	NextOrdinal    int64 `json:"next_ordinal"`
}

// Advanced reports that mark is past previous: neither field lower, one
// higher. Within a generation every checkpoint writer only raises both
// (GREATEST in updateChunkPreparedSQL and advanceChunkCheckpointSQL), but a
// delete and a fresh insert start again at zero, so this compares the pair
// rather than a sum.
func (mark RateLimitProgressMark) Advanced(previous RateLimitProgressMark) bool {
	return mark.PreparedChunks >= previous.PreparedChunks && mark.NextOrdinal >= previous.NextOrdinal &&
		(mark.PreparedChunks > previous.PreparedChunks || mark.NextOrdinal > previous.NextOrdinal)
}

// Progressed reports that the walk prepared or committed a chunk since the
// last rate-limit deferral. A unit with no checkpoint, or a row deferred
// before the mark existed, never restarts its episode.
func (episode RateLimitEpisode) Progressed() bool {
	return episode.Checkpoint != nil && episode.Mark != nil && episode.Checkpoint.Advanced(*episode.Mark)
}

// RateLimitEpisodeStep is what one rate-limit deferral writes besides the
// fence: Restart starts a fresh episode at this deferral, and a non-nil Mark
// is stored as result.rate_limit_progress_mark.
type RateLimitEpisodeStep struct {
	Restart bool
	Mark    *RateLimitProgressMark
}

const rateLimitEpisodeSQL = `
SELECT COALESCE(unit.rate_limit_deferrals, 0), unit.rate_limit_first_seen_at,
       checkpoint.prepared_chunks, checkpoint.next_ordinal,
       unit.result::jsonb -> 'rate_limit_progress_mark'
FROM public.sync_run_units AS unit
LEFT JOIN public.sync_run_unit_chunk_checkpoints AS checkpoint
  ON checkpoint.org_id = unit.org_id
 AND checkpoint.sync_run_unit_id = unit.id
 AND checkpoint.generation = $3
WHERE unit.id = $1::uuid
  AND unit.org_id = $2`

// RateLimitEpisode reads the current deferral counters for a leased unit,
// with its live checkpoint position and the mark of its last deferral.
func (repository *PostgresRepository) RateLimitEpisode(
	ctx context.Context,
	claim Claim,
) (RateLimitEpisode, error) {
	if repository == nil || repository.Pool == nil || ctx == nil || claim.Validate() != nil {
		return RateLimitEpisode{}, ErrInvalidConfiguration
	}
	var episode RateLimitEpisode
	var preparedChunks, nextOrdinal *int64
	var mark []byte
	if err := repository.Pool.QueryRow(ctx, rateLimitEpisodeSQL, claim.ID, claim.OrgID, claim.GenerationKey()).Scan(
		&episode.Deferrals, &episode.FirstSeenAt, &preparedChunks, &nextOrdinal, &mark,
	); err != nil {
		return RateLimitEpisode{}, ErrInvalidConfiguration
	}
	if preparedChunks != nil && nextOrdinal != nil {
		episode.Checkpoint = &RateLimitProgressMark{PreparedChunks: *preparedChunks, NextOrdinal: *nextOrdinal}
	}
	episode.Mark = decodeRateLimitProgressMark(mark)
	return episode, nil
}

// decodeRateLimitProgressMark reads a stored mark. Anything but an object with
// both counts reads as no mark: no restart, and the next deferral rewrites it.
func decodeRateLimitProgressMark(raw []byte) *RateLimitProgressMark {
	var fields map[string]*int64
	if len(raw) == 0 || json.Unmarshal(raw, &fields) != nil {
		return nil
	}
	prepared, next := fields["prepared_chunks"], fields["next_ordinal"]
	if prepared == nil || next == nil {
		return nil
	}
	return &RateLimitProgressMark{PreparedChunks: *prepared, NextOrdinal: *next}
}

// RateLimitObservation is the normalized, durable record of the rate limit that
// deferred a unit (provider_rate_limit_observations): the budget dimension the
// limited request drew from and the provider's own delay. The unit's route
// family is not known at the moment of a 429 (dispatch does not keep its
// estimates), so the row carries the ambiguous-dimension attribution the
// dispatch cooldown gate reads: it gates on provider, integration and
// dimension and never on a guessed family. Nothing here is raw provider text.
type RateLimitObservation struct {
	Dimension  string
	RetryAfter time.Duration
}

// AmbiguousDimensionAttribution is the route_family_attribution value the
// dispatch cooldown gate (internal/syncdispatchruntime) reads as "gate on
// provider + integration + dimension, never on a guessed family".
const AmbiguousDimensionAttribution = "ambiguous_dimension"

// rateLimitObservationReason is the closed reason category stored with every
// observation this repository writes.
const rateLimitObservationReason = "provider_rate_limited"

// DeferForRateLimit keeps a rate-limited unit claimable without consuming its
// bounded failure budget, mirroring Python's treatment of a 429 as deferred
// work rather than a failure. The attempt decrement matches
// DeferForBudgetContention: River's snooze is already attempt-neutral, and the
// authoritative sync-unit attempt must stay neutral with it. The observation
// row is written in the same transaction as the RETRYING stamp, so the table
// never holds a row for a deferral that did not happen, nor misses one that did.
func (repository *PostgresRepository) DeferForRateLimit(
	ctx context.Context,
	claim Claim,
	availableAt time.Time,
	now time.Time,
	observation RateLimitObservation,
	step RateLimitEpisodeStep,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || now.IsZero() || !availableAt.After(now) ||
		availableAt.Sub(now) > rateLimitMaxTotalWait {
		return ErrInvalidConfiguration
	}
	var mark any
	if step.Mark != nil {
		encoded, err := json.Marshal(step.Mark)
		if err != nil {
			return ErrInvalidConfiguration
		}
		mark = string(encoded)
	}
	err := repository.retryUnitWrite(ctx, claim, "dispatching", now, func() (func(bool), error) {
		return repository.deferForRateLimitTx(ctx, claim, availableAt, now, observation, step.Restart, mark)
	})
	var transient *StoreTransientError
	if errors.As(err, &transient) && transient.Step != storeStepObservation {
		return ErrLeaseLost
	}
	return err
}

// storeWriteRateLimitDefer and storeWriteBudgetDefer label the two deferral writes
// in StoreTransientError.
const (
	storeWriteRateLimitDefer = "rate_limit_defer"
	storeWriteBudgetDefer    = "budget_defer"
	storeStepObservation     = "observation"
)

// deferForRateLimitTx is one attempt of DeferForRateLimit. The unit stamp and the
// observation row commit together, so a commit confirmed by the read-back of the
// stamp implies the row. Every database error that is not transient answers
// ErrLeaseLost, as the write always did, except the observation insert's own.
func (repository *PostgresRepository) deferForRateLimitTx(
	ctx context.Context, claim Claim, availableAt, now time.Time,
	observation RateLimitObservation, restart bool, mark any,
) (func(bool), error) {
	const write = storeWriteRateLimitDefer
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrLeaseLost)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	command, err := tx.Exec(
		ctx, deferForRateLimitSQL,
		claim.ID, claim.Owner, now.UTC(), availableAt.UTC(), restart, mark,
	)
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	if command.RowsAffected() != 1 {
		return nil, ErrLeaseLost
	}
	// A row with no dimension gates nothing (the cooldown reader skips an
	// ambiguous row without one), so a limit that carries none, such as a
	// gate denial before any request went out, writes no row.
	if observation.Dimension != "" {
		attribution := AmbiguousDimensionAttribution
		if _, err := tx.Exec(
			ctx, insertRateLimitObservationSQL,
			uuid.NewString(), claim.OrgID, claim.Provider, claim.IntegrationID, claim.SyncRunID, claim.ID,
			attribution, observation.Dimension, observation.retryAfterSeconds(), rateLimitObservationReason, now.UTC(),
		); err != nil {
			return nil, storeErr(write, storeStepObservation, err, err)
		}
	} else {
		slog.DebugContext(ctx, "sync_rate_limit_observation_skipped", "unit_id", claim.ID, "provider", claim.Provider, "reason", "no_dimension")
	}
	afterCommit := func(bool) {
		if observation.Dimension != "" {
			slog.InfoContext(ctx, "sync_rate_limit_observation_written",
				"unit_id", claim.ID, "provider", claim.Provider, "dimension", observation.Dimension)
		}
	}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrLeaseLost)
	}
	return afterCommit, nil
}

// retryAfterSeconds is the provider's delay, finite, never negative, capped at
// the longest deferral this repository schedules.
func (observation RateLimitObservation) retryAfterSeconds() *float64 {
	if observation.RetryAfter <= 0 {
		return nil
	}
	delay := observation.RetryAfter
	if delay > rateLimitMaxTotalWait {
		delay = rateLimitMaxTotalWait
	}
	seconds := delay.Seconds()
	return &seconds
}

// rateLimitMaxTotalWait bounds a single deferral's not-before fence. It equals
// the episode wall-clock budget in internal/jobs/providerunit, which is the
// longest a deferral could legitimately be scheduled for.
const rateLimitMaxTotalWait = 2 * time.Hour

func (repository *PostgresRepository) DeferForBudgetContention(
	ctx context.Context,
	claim Claim,
	availableAt time.Time,
	now time.Time,
) (int, error) {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || now.IsZero() || !availableAt.After(now) ||
		availableAt.Sub(now) > 5*time.Minute {
		return 0, ErrInvalidConfiguration
	}
	// The statement returns the unit's own contention-deferral count after this
	// deferral (CHAOS-7434), so the caller can log how many times this unit has
	// lost the request reservation without a second read. When the commit's reply
	// is lost and only the read-back confirms it, the count is the claim's own
	// plus one: the statement reads the same stored value, which only the lease
	// holder writes.
	var deferrals int
	err := repository.retryUnitWrite(ctx, claim, "dispatching", now, func() (func(bool), error) {
		return repository.deferForBudgetContentionTx(ctx, claim, availableAt, now, &deferrals)
	})
	if err != nil {
		return 0, ErrLeaseLost
	}
	return deferrals, nil
}

// deferForBudgetContentionTx is one attempt of DeferForBudgetContention.
func (repository *PostgresRepository) deferForBudgetContentionTx(
	ctx context.Context, claim Claim, availableAt, now time.Time, deferrals *int,
) (func(bool), error) {
	const write = storeWriteBudgetDefer
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrLeaseLost)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	var returned int
	if err := tx.QueryRow(
		ctx, deferForBudgetContentionSQL,
		claim.ID, claim.Owner, now.UTC(), availableAt.UTC(),
	).Scan(&returned); err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	*deferrals = returned
	afterCommit := func(rollupKnown bool) {
		if !rollupKnown {
			*deferrals = BudgetContentionDeferrals(claim) + 1
		}
	}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrLeaseLost)
	}
	return afterCommit, nil
}

// BudgetContentionDeferrals reads how many budget-contention deferrals the
// claimed unit already carries (result.provider_budget_contention_deferrals,
// written by DeferForBudgetContention). A missing or malformed value is 0.
func BudgetContentionDeferrals(claim Claim) int {
	switch value := claim.Result["provider_budget_contention_deferrals"].(type) {
	case float64:
		if value >= 0 && value < 1e9 {
			return int(value)
		}
	case int:
		if value >= 0 {
			return value
		}
	case int64:
		if value >= 0 && value < 1e9 {
			return int(value)
		}
	case json.Number:
		if parsed, err := value.Int64(); err == nil && parsed >= 0 && parsed < 1e9 {
			return int(parsed)
		}
	}
	return 0
}

// DeferChunkContinuation keeps a prepared chunk unit claimable for the same
// River job without consuming either River's attempt or the authoritative
// sync-unit attempt. The durable checkpoint remains fenced by the generation;
// the next claim resumes from its next ordinal.
func (repository *PostgresRepository) DeferChunkContinuation(
	ctx context.Context,
	claim Claim,
	availableAt time.Time,
	now time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || now.IsZero() || !availableAt.After(now) ||
		availableAt.Sub(now) > 15*time.Minute {
		return ErrInvalidConfiguration
	}
	if written, err := repository.deferChunkContinuation(ctx, claim, availableAt, now, nil, ""); err != nil || !written {
		return ErrLeaseLost
	}
	return nil
}

// RefundChunkProgress is DeferChunkContinuation for a failed attempt that
// moved the durable chunk checkpoint (CHAOS-14574): the same statement, so the
// same attempts -1 and not-before fence, written only when the checkpoint's
// next_ordinal is past startOrdinal (the value this attempt read when it
// started) and the run is younger than 24 h. Both are read in the statement
// itself. false with a nil error is "no refund": no progress, the cap, or a
// lost lease; the caller then fails the attempt as before.
func (repository *PostgresRepository) RefundChunkProgress(
	ctx context.Context,
	claim Claim,
	startOrdinal int,
	availableAt time.Time,
	now time.Time,
) (bool, error) {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || startOrdinal < 0 || now.IsZero() || !availableAt.After(now) ||
		availableAt.Sub(now) > 15*time.Minute {
		return false, ErrInvalidConfiguration
	}
	return repository.deferChunkContinuation(ctx, claim, availableAt, now, startOrdinal, claim.GenerationKey())
}

// storeWriteChunkDefer labels the continuation write in StoreTransientError.
const storeWriteChunkDefer = "chunk_defer"

// errChunkDeferNoRow is the statement's answer when no row matched: no lease,
// no progress, or the run age cap.
var errChunkDeferNoRow = errors.New("chunk continuation statement matched no row")

// errChunkDeferWrite is a database error of the write that is not transient.
var errChunkDeferWrite = errors.New("chunk continuation statement failed")

// deferChunkContinuation runs deferForChunkContinuationSQL in a transaction of
// its own under retryUnitWrite, so a reply lost at COMMIT is read back like the
// release's: the statement stamps status dispatching, a NULL lease and
// updated_at = last_heartbeat_at = now. It reports true when the write is
// committed, false with a nil error when no row matched.
func (repository *PostgresRepository) deferChunkContinuation(
	ctx context.Context, claim Claim, availableAt, now time.Time, startOrdinal any, generation string,
) (bool, error) {
	err := repository.retryUnitWrite(ctx, claim, "dispatching", now, func() (func(bool), error) {
		return repository.deferChunkContinuationTx(ctx, claim, availableAt, now, startOrdinal, generation)
	})
	if errors.Is(err, errChunkDeferNoRow) {
		return false, nil
	}
	return err == nil, err
}

// deferChunkContinuationTx is one attempt of deferChunkContinuation.
func (repository *PostgresRepository) deferChunkContinuationTx(
	ctx context.Context, claim Claim, availableAt, now time.Time, startOrdinal any, generation string,
) (func(bool), error) {
	const write = storeWriteChunkDefer
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, errChunkDeferWrite)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	command, err := tx.Exec(
		ctx, deferForChunkContinuationSQL, claim.ID, claim.Owner,
		now.UTC(), availableAt.UTC(), startOrdinal, generation,
	)
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, errChunkDeferWrite)
	}
	if command.RowsAffected() != 1 {
		return nil, errChunkDeferNoRow
	}
	afterCommit := func(bool) {}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, errChunkDeferWrite)
	}
	return afterCommit, nil
}

// Fail terminalizes an exhausted unit and arms run finalization.
func (repository *PostgresRepository) Fail(
	ctx context.Context,
	claim Claim,
	category string,
	startedAt time.Time,
	completedAt time.Time,
) error {
	return repository.failTx(ctx, claim, category, "", nil, nil, startedAt, completedAt)
}

// CauseClassUnclassified is the stored cause class of a failure no classifier
// recognised. It is explicit so a reader never meets an empty value.
const CauseClassUnclassified = "unclassified"

var causeClassPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// ValidCauseClass reports whether value is shaped like a member of the closed
// cause-class vocabulary: lowercase snake case, at most 64 bytes. It cannot
// hold a path, a name or free text from a provider.
func ValidCauseClass(value string) bool { return causeClassPattern.MatchString(value) }

// CauseDetail is the bounded numeric detail of a size refusal: which limit was
// hit, on which destination table, with which counts. Limit and Table are
// fixed labels from the code (lowercase snake case, checked on write); the
// rest are counts. It never carries provider text.
type CauseDetail struct {
	Limit string
	Table string
	Rows  int
	Bytes int
}

func (detail *CauseDetail) document() map[string]any {
	label := func(value string) string {
		if value == "" {
			return ""
		}
		if !ValidCauseClass(value) {
			return CauseClassUnclassified
		}
		return value
	}
	atLeastZero := func(value int) int {
		if value < 0 {
			return 0
		}
		return value
	}
	return map[string]any{
		"limit": label(detail.Limit), "table": label(detail.Table),
		"rows": atLeastZero(detail.Rows), "bytes": atLeastZero(detail.Bytes),
	}
}

// FailWithCauseClass is Fail plus the cause class of the attempt that ended
// the unit, stored as result.cause_class. The class comes from a fixed
// vocabulary (never error text); an invalid or empty class is stored as
// CauseClassUnclassified so the key is always readable. Readers that predate
// the key ignore it, and writers that predate it simply omit it.
func (repository *PostgresRepository) FailWithCauseClass(
	ctx context.Context,
	claim Claim,
	category string,
	causeClass string,
	detail *CauseDetail,
	startedAt time.Time,
	completedAt time.Time,
) error {
	return repository.failTx(ctx, claim, category, causeClass, detail, nil, startedAt, completedAt)
}

// FailWithDuplicateKeyDetail is Fail plus a bounded, structured record of the
// colliding natural key (CHAOS-4557): before this, a duplicate_natural_key
// termination persisted nothing but the bare category to sync_run_units, and
// the actual destination table + colliding field values lived only in the
// worker's stdout log via lifecycleErrorDetail -- gone the moment the
// container restarted. table and fields are expected to already be bounded
// (see providersync.DuplicateNaturalKeyDetailFrom); this method bounds the
// FIELD COUNT again defensively so a caller that skips that helper still
// cannot write an unbounded result document.
func (repository *PostgresRepository) FailWithDuplicateKeyDetail(
	ctx context.Context,
	claim Claim,
	category string,
	table string,
	fields []DuplicateNaturalKeyField,
	startedAt time.Time,
	completedAt time.Time,
) error {
	limit := len(fields)
	if limit > duplicateNaturalKeyDetailMaxFields {
		limit = duplicateNaturalKeyDetailMaxFields
	}
	keyFields := make(map[string]string, limit)
	for index := 0; index < limit; index++ {
		keyFields[fields[index].Name] = fields[index].Value
	}
	detail := map[string]any{"table": table, "fields": keyFields}
	return repository.failTx(ctx, claim, category, category, nil, detail, startedAt, completedAt)
}

// failTx is Fail's implementation, parameterized on an optional extra
// natural-key detail so both entrypoints share one durable-write path.
func (repository *PostgresRepository) failTx(
	ctx context.Context,
	claim Claim,
	category string,
	causeClass string,
	causeDetail *CauseDetail,
	naturalKeyDetail map[string]any,
	startedAt time.Time,
	completedAt time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || category == "" || len(category) > 64 ||
		startedAt.IsZero() || completedAt.Before(startedAt) {
		return ErrInvalidConfiguration
	}
	resultDoc := map[string]any{"error_category": category}
	if causeClass != "" {
		if !ValidCauseClass(causeClass) {
			causeClass = CauseClassUnclassified
		}
		resultDoc["cause_class"] = causeClass
	}
	if causeDetail != nil {
		resultDoc["cause_detail"] = causeDetail.document()
	}
	if naturalKeyDetail != nil {
		resultDoc["duplicate_key"] = naturalKeyDetail
	}
	result, marshalErr := json.Marshal(resultDoc)
	if marshalErr != nil {
		return ErrInvalidConfiguration
	}
	return repository.retryUnitWrite(ctx, claim, "failed", completedAt, func() (func(bool), error) {
		return repository.failTxOnce(ctx, claim, category, result, startedAt, completedAt)
	})
}

// failTxOnce is one attempt of failTx's transaction. Every step before COMMIT
// is a statement of tx (stampNeedsAttention's log lines are held until after
// COMMIT); the metrics, logs and wake after COMMIT run once per committed
// outcome.
func (repository *PostgresRepository) failTxOnce(
	ctx context.Context, claim Claim, category string, result []byte,
	startedAt, completedAt time.Time,
) (func(bool), error) {
	const write = storeWriteFail
	tx, err := repository.Pool.Begin(ctx)
	if err != nil {
		return nil, storeErr(write, storeStepBegin, err, ErrInvalidConfiguration)
	}
	// After a COMMIT attempt pgx has already closed the transaction.
	committing := false
	defer func() {
		if !committing {
			_ = tx.Rollback(ctx)
		}
	}()
	command, err := tx.Exec(ctx, failUnitSQL,
		claim.ID, claim.Owner, completedAt.UTC(),
		int(completedAt.Sub(startedAt).Seconds()), category, result,
	)
	if err != nil {
		return nil, storeErr(write, storeStepUnitUpdate, err, ErrLeaseLost)
	}
	if command.RowsAffected() != 1 {
		return nil, ErrLeaseLost
	}
	rollupCompleted, rollupFailed, rollupTotal, err := bumpSyncRunRollup(ctx, tx, claim.SyncRunID)
	if err != nil {
		return nil, storeErr(write, storeStepBump, err, ErrInvalidConfiguration)
	}
	if category == ProviderDatasetUnavailableCategory {
		if _, err := tx.Exec(ctx, markDatasetUnavailableSQL,
			claim.OrgID, claim.IntegrationID, claim.Dataset, category, completedAt.UTC(),
		); err != nil {
			return nil, storeErr(write, storeStepDatasetMark, err, ErrInvalidConfiguration)
		}
	}
	logNeedsAttention := func() {}
	if claim.Dataset == workItemsCanonicalDataset {
		var stampErr error
		logNeedsAttention, stampErr = stampNeedsAttention(ctx, tx, claim)
		if stampErr != nil {
			return nil, storeErr(write, storeStepNeedsAttention, stampErr, ErrInvalidConfiguration)
		}
	}
	// Unlike a prepared recovery snapshot, a chunk checkpoint is only ever
	// resumable by a RUNNING unit of the same generation. Terminalizing the
	// unit makes its sidecars unreachable, so keeping them would retain
	// provider payloads that nothing can read and nothing else reclaims.
	if err := deletePreparedChunkStateTx(ctx, tx, claim); err != nil {
		return nil, storeErr(write, storeStepChunkDelete, err, ErrInvalidConfiguration)
	}
	// syncrunrollup.ArmFinalize, not a local statement: this is the seam the
	// recovery writers (UnreclaimableSweep, LeaseRepair) were missing, so the
	// SQL now lives beside Bump where every terminal-status writer reaches it.
	if err := syncrunrollup.ArmFinalize(ctx, tx, claim.SyncRunID, claim.OrgID, completedAt); err != nil {
		return nil, storeErr(write, storeStepFinalize, err, ErrInvalidConfiguration)
	}
	afterCommit := func(rollupKnown bool) {
		logNeedsAttention()
		repository.recordRollupBump(ctx, claim.SyncRunID, "failed", rollupKnown, rollupCompleted, rollupFailed, rollupTotal)
		repository.wakeDispatch(ctx, claim, completedAt)
		repository.recordUnitFailed(claim, category)
	}
	committing = true
	if err := repository.commit(ctx, tx); err != nil {
		return afterCommit, storeErr(write, storeStepCommit, err, ErrInvalidConfiguration)
	}
	return afterCommit, nil
}

// recordRollupBump records a committed rollup bump. When the commit was only
// confirmed by a read-back, the bump's counts are not re-read: it is counted as
// ambiguous_commit with a WARN, not as a bump with counts.
func (repository *PostgresRepository) recordRollupBump(
	ctx context.Context, syncRunID, outcome string, known bool,
	completedUnits, failedUnits, totalUnits int,
) {
	if known {
		recordSyncRunRollupBump(ctx, repository.Metrics, syncRunID, outcome, completedUnits, failedUnits, totalUnits)
		return
	}
	repository.Metrics.RecordSyncRunRollupBumped(syncRunRollupBumpAmbiguousCommit, recordSyncRunRollupBumpPath)
	slog.WarnContext(ctx, "sync_run.rollup_bump_ambiguous",
		slog.String("sync_run_id", syncRunID),
		slog.String("outcome", outcome),
		slog.String("path", recordSyncRunRollupBumpPath),
		slog.String("reason", "the commit was confirmed by a read-back; the bump counts are unknown"),
	)
}

// syncRunRollupBumpAmbiguousCommit is the rollup bump outcome of a commit that
// only a read-back confirmed.
const syncRunRollupBumpAmbiguousCommit = "ambiguous_commit"

// recordUnitFailed counts one committed unit failure.
func (repository *PostgresRepository) recordUnitFailed(claim Claim, category string) {
	// CHAOS-4078: attribute the failure to whichever alias dataset(s) this
	// claim actually represents, not just the persisted canonical identity
	// -- see metricDatasetKeys.
	for _, datasetKey := range metricDatasetKeys(claim.Dataset, claim.ProcessorFlags) {
		repository.Metrics.RecordUnitFailed(claim.Provider, datasetKey, category)
	}
}

func decodeClaimJSON(raw []byte, target *map[string]bool) error {
	if err := json.Unmarshal(raw, target); err != nil {
		return ErrInvalidConfiguration
	}
	if *target == nil {
		*target = map[string]bool{}
	}
	return nil
}

func (repository *PostgresRepository) Assert(ctx context.Context, claim Claim, now time.Time) error {
	if repository == nil || repository.Pool == nil || ctx == nil || claim.Validate() != nil || now.IsZero() {
		return ErrLeaseLost
	}
	var live bool
	if err := repository.Pool.QueryRow(ctx, assertLeaseSQL, claim.ID, claim.Owner, now.UTC()).Scan(&live); err != nil || !live {
		return ErrLeaseLost
	}
	return nil
}

func (repository *PostgresRepository) Renew(
	ctx context.Context,
	claim Claim,
	now time.Time,
	expiresAt time.Time,
) error {
	if repository == nil || repository.Pool == nil || ctx == nil || claim.Validate() != nil ||
		now.IsZero() || !expiresAt.After(now) {
		return ErrLeaseLost
	}
	renewals := repository.Pool
	if repository.renewPool != nil {
		renewals = repository.renewPool
	}
	command, err := renewals.Exec(ctx, renewLeaseSQL, claim.ID, claim.Owner, now.UTC(), expiresAt.UTC())
	if err != nil {
		workersignals.RecordLeaseRenewalFailed(workersignals.LeaseReasonError)
		return ErrLeaseLost
	}
	if command.RowsAffected() != 1 {
		workersignals.RecordLeaseRenewalFailed(workersignals.LeaseReasonLeaseLost)
		return ErrLeaseLost
	}
	return nil
}

const claimUnitSQL = `
WITH candidate AS (
    SELECT unit.id, unit.status = 'running' AS recovered
    FROM public.sync_run_units AS unit
    JOIN public.sync_runs AS run
      ON run.id = unit.sync_run_id AND run.org_id = unit.org_id
    WHERE unit.id = $1::uuid
      AND run.status NOT IN ('success', 'partial_failed', 'failed')
      AND (
        (
          unit.status = 'dispatching'
          AND (unit.available_at IS NULL OR unit.available_at <= $3)
        )
        OR (
          $5::boolean
          AND unit.status = 'running'
          AND unit.lease_expires_at IS NOT NULL
          AND unit.lease_expires_at <= $3
        )
      )
      AND unit.org_id = $6
    FOR UPDATE OF unit
),
claimed AS (
    UPDATE public.sync_run_units AS unit
    SET status = 'running',
        attempts = unit.attempts + 1,
        available_at = NULL,
        error = NULL,
        lease_owner = $2,
        lease_expires_at = $4,
        last_heartbeat_at = $3,
        expired_lease_retry_count = unit.expired_lease_retry_count
          + CASE WHEN candidate.recovered THEN 1 ELSE 0 END,
        last_retry_reason = CASE WHEN candidate.recovered THEN 'expired_lease' ELSE unit.last_retry_reason END,
        updated_at = $3
    FROM candidate
    WHERE unit.id = candidate.id
    RETURNING unit.*, candidate.recovered
)
SELECT
    claimed.id::text,
    claimed.sync_run_id::text,
    claimed.org_id,
    claimed.integration_id::text,
    claimed.source_id::text,
    claimed.provider,
    claimed.dataset_key,
    claimed.cost_class,
    claimed.mode,
    claimed.since_at,
    claimed.before_at,
    COALESCE(claimed.processor_flags::text, '{}'),
    COALESCE(claimed.result::text, '{}'),
    claimed.attempts,
    claimed.lease_expires_at,
    claimed.recovered,
    source.external_id,
    source.full_name,
    COALESCE(source.metadata::text, '{}'),
    COALESCE(dataset.options::text, '{}'),
    COALESCE(integration.config::text, '{}'),
    COALESCE(run.credential_id, integration.credential_id)::text,
    COALESCE(run.credential_fingerprint, ''),
    COALESCE(run.auth_source, 'integration_credential'),
    claimed.mode = 'backfill' AND claimed.before_at IS NOT NULL,
    next_chunk.before_at
FROM claimed
JOIN public.sync_runs AS run
  ON run.id = claimed.sync_run_id AND run.org_id = claimed.org_id
JOIN public.integrations AS integration
  ON integration.id = claimed.integration_id AND integration.org_id = claimed.org_id
JOIN public.integration_sources AS source
  ON source.id = claimed.source_id
 AND source.integration_id = claimed.integration_id
 AND source.org_id = claimed.org_id
LEFT JOIN public.integration_datasets AS dataset
  ON dataset.integration_id = claimed.integration_id
 AND dataset.org_id = claimed.org_id
 AND dataset.dataset_key = claimed.dataset_key
-- CHAOS-14222: the backfill chunk that starts at this unit's before_at (the
-- planner writes a run's units in one transaction). NULL = none: the last
-- chunk. Two such rows: the earliest before_at, so the read rule takes the
-- later listing floor and reads a run rather than drop it.
LEFT JOIN LATERAL (
    SELECT min(sibling.before_at) AS before_at
    FROM public.sync_run_units AS sibling
    WHERE claimed.mode = 'backfill'
      AND sibling.sync_run_id = claimed.sync_run_id
      AND sibling.org_id = claimed.org_id
      AND sibling.source_id = claimed.source_id
      AND sibling.dataset_key = claimed.dataset_key
      AND sibling.mode = 'backfill'
      AND sibling.since_at = claimed.before_at
) AS next_chunk ON true`

// closedUnitSQL finds a unit that failed for good: failed with one of the closed categories (an
// operator cancel, the feature gate), in a terminal run, both of the job's organization. failed is
// final (every write that re-arms a unit needs status running, planned or retrying), so a row here
// stays true. The category returned is the one the writer stamped.
const closedUnitSQL = `
SELECT unit.sync_run_id::text, unit.provider, unit.dataset_key, unit.mode, unit.result->>'error_category'
FROM public.sync_run_units AS unit
JOIN public.sync_runs AS run
  ON run.id = unit.sync_run_id AND run.org_id = unit.org_id
WHERE unit.id = $1::uuid
  AND unit.org_id = $2
  AND unit.status = 'failed'
  AND unit.result->>'error_category' = ANY($3::text[])
  AND run.status IN ('success', 'partial_failed', 'failed')`

const assertLeaseSQL = `
SELECT EXISTS (
    SELECT 1
    FROM public.sync_run_units AS unit
    JOIN public.sync_runs AS run
      ON run.id = unit.sync_run_id AND run.org_id = unit.org_id
    WHERE unit.id = $1::uuid
      AND unit.status = 'running'
      AND unit.lease_owner = $2
      AND unit.lease_expires_at IS NOT NULL
      AND unit.lease_expires_at > $3
      AND run.status NOT IN ('success', 'partial_failed', 'failed')
)`

const renewLeaseSQL = `
UPDATE public.sync_run_units AS unit
SET lease_expires_at = $4,
    last_heartbeat_at = $3,
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3
  AND EXISTS (
    SELECT 1
    FROM public.sync_runs AS run
    WHERE run.id = unit.sync_run_id
      AND run.org_id = unit.org_id
      AND run.status NOT IN ('success', 'partial_failed', 'failed')
  )`

// completeUnitSQL mirrors the Python SUCCESS stamp
// (src/dev_health_ops/workers/sync_units.py, the `status=SUCCESS` UPDATE) in
// its episode bookkeeping, not only in its status transition. Python clears
// THREE things there and every one of them is load-bearing:
//
//   - the rate-limit episode pair (CHAOS-2760),
//   - the budget episode pair (CHAOS-3412) -- SUCCESS proves the unit is not
//     permanently oversized, so its next budget deferral must start a fresh
//     count and a fresh wall clock instead of inheriting a resolved episode's,
//   - the AGGREGATE blocked clock `first_blocked_at` -- the unit got through,
//     so it is not "going nowhere" any more.
//
// Leaving any of them set here hands `sync/budget_guard.py`'s exhaustion
// predicates a resolved episode's counters on the unit's NEXT deferral, and
// terminalizes a healthy unit early. Python cannot see this SQL, so its own
// derivation guard (test_deferral_lifecycle_columns_are_classified_and_stamped_correctly)
// cannot catch a half-wired Go stamp -- repository_postgres_sql_test.go asserts
// it on this side.
//
// releaseForRetrySQL below deliberately does NOT clear any of them; see its
// own comment.
const completeUnitSQL = `
UPDATE public.sync_run_units AS unit
SET status = 'success',
    duration_seconds = $4,
    result = $5::jsonb,
    error = NULL,
    rate_limit_deferrals = 0,
    rate_limit_first_seen_at = NULL,
    budget_deferrals = 0,
    budget_first_deferred_at = NULL,
    first_blocked_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3
  AND EXISTS (
    SELECT 1 FROM public.sync_runs AS run
    WHERE run.id = unit.sync_run_id
      AND run.org_id = unit.org_id
      AND run.status NOT IN ('success', 'partial_failed', 'failed')
  )`

// releaseForRetrySQL merges 'error_category' into the existing result
// document rather than replacing it wholesale (codex H1, second half,
// CHAOS-3122). The prior blind `result = jsonb_build_object(...)` overwrite
// deleted the go_effect_ledger_v1 key whenever a unit failed after an
// earlier attempt had loaded (or begun writing) an effect: the next attempt
// then found no ledger, forgot the frozen normalizedAt/digest a
// EffectReadbackRequired effect depends on, and could no longer classify a
// possibly-landed-but-uncommitted ClickHouse row as exact, absent, or
// conflict. A capped-pagination failure (see github_prs_route.go) made this
// newly, deterministically reachable, but the gap itself predates that fix
// and applies to any Collect failure after a ledger was loaded, on any
// EffectReadbackRequired pair. A single UPDATE's SET expression reads the
// current row atomically -- no separate lock is needed the way
// mutateGenerationJournal's two-round-trip read-modify-write requires.
//
// CHAOS-3427: this stamp deliberately clears NEITHER episode pair nor the
// aggregate blocked clock. That asymmetry with completeUnitSQL is the same one
// Python has, and it is load-bearing: `_RATE_LIMIT_EPISODE_ERROR_CATEGORIES`
// (budget_guard.py) does not contain 'provider_unit_retryable', so a release
// for retry is not a rate-limit or budget episode boundary and must not reset
// an episode that is still genuinely in progress. Do not "fix" it into
// symmetry with the SUCCESS stamp.
//
// The jsonb merge here keeps OTHER result keys (go_effect_ledger_v1) but the
// concatenation puts jsonb_build_object on the RIGHT, so 'error_category' is
// OVERWRITTEN, never preserved. That direction is a hard rule, not an
// accident -- see repository_postgres_sql_test.go's
// TestNoUnitStampPreservesAPriorErrorCategory.
const releaseForRetrySQL = `
UPDATE public.sync_run_units AS unit
SET status = 'dispatching',
    available_at = NULL,
    error = 'provider_unit_retryable',
    result = (
      CASE WHEN jsonb_typeof(unit.result::jsonb) = 'object' THEN unit.result::jsonb ELSE jsonb_build_object() END ||
      jsonb_build_object('error_category', 'provider_unit_retryable')
    ),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3`

// deferForBudgetContentionSQL keeps the unit claimable by the SAME snoozed
// River job after $4, while stale-dispatch repair remains a much later safety
// net. The distinct result counter survives process restarts and does not
// increment or clear either existing Python deferral episode. The claim's
// domain attempt is restored under the same lease CAS because healthy sibling
// contention is neutral in both River and sync_run_units. The aggregate
// first_blocked_at clock remains set until SUCCESS.
const deferForBudgetContentionSQL = `
WITH contention AS (
    SELECT unit.id,
           COALESCE(
             CASE
               WHEN jsonb_typeof(unit.result::jsonb) = 'object'
               THEN (unit.result::jsonb -> 'provider_budget_contention_deferrals')::integer
               ELSE 0
             END,
             0
           ) + 1 AS next_deferrals
    FROM public.sync_run_units AS unit
    WHERE unit.id = $1::uuid
)
UPDATE public.sync_run_units AS unit
SET status = 'dispatching',
    attempts = GREATEST(unit.attempts - 1, 0),
    available_at = $4,
    error = 'provider_budget_contention',
    result = (
      CASE WHEN jsonb_typeof(unit.result::jsonb) = 'object' THEN unit.result::jsonb ELSE jsonb_build_object() END ||
      jsonb_build_object(
        'error_category', 'provider_budget_contention',
        'not_before', to_jsonb($4::timestamptz),
        'provider_budget_contention_deferrals', contention.next_deferrals
      )
    ),
    first_blocked_at = COALESCE(unit.first_blocked_at, $3),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    last_retry_reason = 'provider_budget_contention',
    updated_at = $3
FROM contention
WHERE unit.id = contention.id
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3
RETURNING contention.next_deferrals`

const deferForRateLimitSQL = `
UPDATE public.sync_run_units AS unit
SET status = 'dispatching',
    attempts = GREATEST(unit.attempts - 1, 0),
    available_at = $4,
    error = 'provider_rate_limited',
    rate_limit_deferrals = CASE WHEN $5::boolean THEN 1 ELSE COALESCE(unit.rate_limit_deferrals, 0) + 1 END,
    rate_limit_first_seen_at = CASE WHEN $5::boolean THEN $3 ELSE COALESCE(unit.rate_limit_first_seen_at, $3) END,
    result = (
      CASE WHEN jsonb_typeof(unit.result::jsonb) = 'object' THEN unit.result::jsonb ELSE jsonb_build_object() END ||
      jsonb_build_object(
        'error_category', 'provider_rate_limited',
        'not_before', to_jsonb($4::timestamptz),
        'rate_limit_deferrals', CASE WHEN $5::boolean THEN 1 ELSE COALESCE(unit.rate_limit_deferrals, 0) + 1 END
      ) ||
      CASE WHEN $6::jsonb IS NULL THEN jsonb_build_object()
           ELSE jsonb_build_object('rate_limit_progress_mark', $6::jsonb) END
    ),
    first_blocked_at = COALESCE(unit.first_blocked_at, $3),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    last_retry_reason = 'provider_rate_limited',
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3`

const insertRateLimitObservationSQL = `
INSERT INTO public.provider_rate_limit_observations (
  id, org_id, provider, integration_id, sync_run_id, sync_run_unit_id,
  route_family_attribution, dimension, retry_after_seconds, reason, observed_at
) VALUES ($1::uuid, $2, $3, $4::uuid, $5::uuid, $6::uuid, $7, $8, $9, $10, $11)`

const deferForChunkContinuationSQL = `
UPDATE public.sync_run_units AS unit
SET status = 'dispatching',
    attempts = GREATEST(unit.attempts - 1, 0),
    available_at = $4,
    error = 'provider_unit_chunk_continuation',
    result = (
      CASE WHEN jsonb_typeof(unit.result::jsonb) = 'object' THEN unit.result::jsonb ELSE jsonb_build_object() END ||
      jsonb_build_object(
        'error_category', 'provider_unit_chunk_continuation',
        'not_before', to_jsonb($4::timestamptz)
      )
    ),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    last_retry_reason = 'provider_unit_chunk_continuation',
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3
  AND (
    $5::integer IS NULL
    OR (
      EXISTS (
        SELECT 1 FROM public.sync_runs AS run
        WHERE run.id = unit.sync_run_id AND run.org_id = unit.org_id
          AND run.created_at > $3::timestamptz - interval '24 hours'
      )
      AND EXISTS (
        SELECT 1 FROM public.sync_run_unit_chunk_checkpoints AS checkpoint
        WHERE checkpoint.org_id = unit.org_id AND checkpoint.sync_run_unit_id = unit.id
          AND checkpoint.generation = $6::text AND checkpoint.next_ordinal > $5::integer
      )
    )
  )`

// failUnitSQL carries forward EXACTLY ONE key and drops the rest.
//
// A wholesale replace lost go_effect_ledger_v1, and with it the prepared
// snapshot reference. Contract point 5 retains the snapshot on failure, and
// the reference is what makes the retained row VALIDATABLE -- the row is still
// findable by sync_run_unit_id, but without the digest, size and schema
// recorded in the ledger nothing can tell a good payload from a corrupt one.
//
// A blanket `unit.result || $6` overcorrected. The result document also
// accumulates CLAIMABLE-STATE keys -- next_retry_at, retry_exhausted,
// retry_reason, and the rate-limit and budget deferral keys -- written by
// markExpiredLeaseRetryingSQL, the soft-timeout retry path, rate-limit
// deferral and the budget guard. Nothing clears them on claim, so preserving
// everything freezes a live "will retry at T" claim onto a unit that is
// terminally failed. The admin integrations API projects these keys with no
// status gate and treats them as authoritative, and every other terminal stamp
// in the repo deliberately nulls next_retry_at (lease_repair.go,
// sync_units.py) -- this was the only one that would not have.
//
// The CASE is not decoration: unit.result is sa.JSON, so it can hold a JSON
// literal `null`, and `'null'::jsonb || '{...}'::jsonb` does NOT raise -- it
// ARRAY-concatenates to `[null, {...}]`. The failure document then has no
// readable error_category at all, because `->>` on an array returns NULL. A
// raise would have been the kinder outcome; this loses the reason a unit
// failed, silently. Verified on PostgreSQL 18.4 rather than assumed.
//
// `?` returns false for every non-object, so it is the whole guard: a null,
// array or scalar predecessor takes the ELSE branch, and the THEN branch only
// ever concatenates two objects.
const failUnitSQL = `
UPDATE public.sync_run_units AS unit
SET status = 'failed',
    duration_seconds = $4,
    error = $5,
    result = CASE
      WHEN unit.result::jsonb ? 'go_effect_ledger_v1'
      THEN jsonb_build_object(
             'go_effect_ledger_v1', unit.result::jsonb -> 'go_effect_ledger_v1'
           ) || $6::jsonb
      ELSE $6::jsonb
    END,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_heartbeat_at = $3,
    updated_at = $3
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3`

// bumpSyncRunRollup keeps sync_runs.completed_units/failed_units live
// (CHAOS-4559). Before this, those columns were written only by
// finalize_sync_run's own aggregate recompute and by the early-termination
// paths (dispatch_denial.go, feature_disabled_termination.go) -- never by the
// normal per-unit success/failure commit here, so a run mid-dispatch read
// 0/0 no matter how many of its units had already finished. Multiple readers
// (the admin sync-run API, the web SyncJobHistory/SyncProgressBar views)
// consume that column directly with no live-unit fallback, so the fix
// belongs at the source of truth rather than in each reader.
//
// This is now a thin wrapper over the shared internal/syncrunrollup.Bump
// (CHAOS-4586, chris: "Not again" -- generalized after the SAME staleness
// gap was found in five syncdispatchruntime paths and a sixth in
// syncreconciler's unreclaimable sweep): every package that terminalizes a
// sync_run_units row calls that ONE function, never a local copy of its
// SQL. See its doc comment for the lock-first ordering that makes
// concurrent calls from any of these packages safe to interleave.
func bumpSyncRunRollup(
	ctx context.Context, tx pgx.Tx, syncRunID string,
) (completedUnits, failedUnits, totalUnits int, err error) {
	return syncrunrollup.Bump(ctx, tx, syncRunID)
}

// wakeDispatch arms the run's next dispatch pass now that this unit has left
// its concurrency slot (CHAOS-10013). It runs after the unit's commit, as its
// own statement, and never fails the completion: see syncrunrollup.WakeDispatch.
func (repository *PostgresRepository) wakeDispatch(ctx context.Context, claim Claim, completedAt time.Time) {
	syncrunrollup.WakeDispatch(ctx, repository.Pool, claim.SyncRunID, completedAt, syncrunrollup.DispatchWakePathProviderUnit)
}

// recordSyncRunRollupBumpPath is the path label for every call in this
// file (CHAOS-4586): providersync has exactly one rollup-bump mechanism,
// the normal per-unit success/failure commit CHAOS-4559 added.
const recordSyncRunRollupBumpPath = "provider_unit"

// recordSyncRunRollupBump logs and counts a completed bumpSyncRunRollup
// call. Call this ONLY after the surrounding transaction has committed
// (CHAOS-4559 codex round 1, P2) -- matching the existing RecordUnitFailed/
// RecordUnitClaimed convention in this file, both also recorded post-commit.
func recordSyncRunRollupBump(
	ctx context.Context, metrics *providerfoundation.Metrics, syncRunID, outcome string,
	completedUnits, failedUnits, totalUnits int,
) {
	metrics.RecordSyncRunRollupBumped(outcome, recordSyncRunRollupBumpPath)
	slog.DebugContext(ctx, "sync_run.rollup_bumped",
		slog.String("sync_run_id", syncRunID),
		slog.String("outcome", outcome),
		slog.String("path", recordSyncRunRollupBumpPath),
		slog.Int("completed_units", completedUnits),
		slog.Int("failed_units", failedUnits),
		slog.Int("total_units", totalUnits),
	)
}

// markDatasetUnavailableSQL surfaces a repeated provider_dataset_unavailable
// terminalization onto the IntegrationDataset row the owner-facing API
// already reads (GET /integrations/{id}/datasets), instead of leaving an
// account-level capability loss visible only as a stream of individually
// failed sync units nobody watches (CHAOS-4048). unavailable_since tracks the
// earliest outage instant and unavailable_last_seen_at the latest, via
// LEAST/GREATEST rather than a plain COALESCE/assign: multiple units for the
// same dataset can fail concurrently and commit out of wall-clock order, and
// a plain assign would let a late-committing older failure regress
// last_seen_at, or let COALESCE pin unavailable_since to whichever
// transaction happened to land first rather than the truly earliest attempt.
// Postgres LEAST/GREATEST ignore NULL arguments, so no COALESCE is needed for
// the first-ever failure on a dataset.
const markDatasetUnavailableSQL = `
UPDATE public.integration_datasets
SET unavailable_reason = $4,
    unavailable_since = LEAST(unavailable_since, $5::timestamptz),
    unavailable_last_seen_at = GREATEST(unavailable_last_seen_at, $5::timestamptz)
WHERE org_id = $1 AND integration_id = $2::uuid AND dataset_key = $3`

// clearDatasetUnavailableSQL self-heals the marker: a terminal success on the
// same (org, integration, dataset) proves the provider capability came back,
// so the next successful unit -- not an operator -- clears it. Never a
// permanent disable.
const clearDatasetUnavailableSQL = `
UPDATE public.integration_datasets
SET unavailable_reason = NULL,
    unavailable_since = NULL,
    unavailable_last_seen_at = NULL
WHERE org_id = $1 AND integration_id = $2::uuid AND dataset_key = $3`

// upsertWatermarkSQL is monotonic (CHAOS-2578) with ONE narrow exception
// (CHAOS-3412 clause C10(b), mirrored from Python's `_monotonic_update`):
// when the STORED value is in the future and the incoming one is not, the
// incoming value wins.
//
// The exception is gated on provably-invalid state only. A watermark marks
// data ALREADY synced, so it can never legitimately sit ahead of now; such a
// value can only come from a skewed provider record or from pre-fix planner
// code that persisted a future window end. Because the write is otherwise
// monotonic, nothing could ever lower it again: the planner's window would
// start in the future, plan no unit, and the run would finalize FAILED
// forever with nothing left to repair it. C10(a) (the planner-side recovery
// clamp) and this clause only work together -- without this, the healing
// re-stamp is silently discarded by GREATEST and every tick re-syncs a
// recovery window forever.
//
// Widening this to "any lower value wins" would be a defect, not a
// simplification: it destroys the CHAOS-2578 guarantee that a late or
// out-of-order result cannot roll a LEGITIMATE watermark backwards. Python
// pinned that by mutation; repository_postgres_sql_test.go pins it here.
//
// $6 is the write instant, used as `now` for the future test in-database so
// the decision stays atomic against concurrent writers.
const upsertWatermarkSQL = `
INSERT INTO public.sync_watermarks (
    id, org_id, repo_id, source_id, target, dataset_key,
    last_synced_at, updated_at
) VALUES ($1, $2, $3, $3, $4, $4, $5, $6)
ON CONFLICT (org_id, source_id, dataset_key) DO UPDATE
SET last_synced_at = CASE
        WHEN public.sync_watermarks.last_synced_at > $6::timestamptz
         AND EXCLUDED.last_synced_at <= $6::timestamptz
        THEN EXCLUDED.last_synced_at
        ELSE GREATEST(
            public.sync_watermarks.last_synced_at,
            EXCLUDED.last_synced_at
        )
    END,
    updated_at = EXCLUDED.updated_at`

var _ LeaseRepository = (*PostgresRepository)(nil)

const workItemsCanonicalDataset = "work-items"

// stampNeedsAttention marks the work-items dataset of the claim's integration
// once the source has failed FailureStreakThreshold times in a row with one
// cause class (CHAOS-8802). The next terminal success clears the marker
// (clearDatasetUnavailableSQL). It runs in a savepoint and a non-transient
// error never fails the terminalization: a lost stamp only delays the
// owner-facing hint. A transient error (IsTransientStoreError) is returned, so
// the caller retries the whole transaction. It returns its log line instead of
// writing it: the caller writes it after COMMIT, so a retried or rolled-back
// terminalization logs nothing for this attempt.
func stampNeedsAttention(ctx context.Context, tx pgx.Tx, claim Claim) (func(), error) {
	noLog := func() {}
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		if IsTransientStoreError(err) {
			return noLog, err
		}
		return func() {
			slog.Default().Warn("providersync.needs_attention_streak_unavailable",
				slog.String("org_id", claim.OrgID), slog.String("source_id", claim.SourceID),
				slog.String("failure", "savepoint_begin_failed"))
		}, nil
	}
	// rollback ends the savepoint after a failed or empty step; a transient
	// error in the rollback itself is returned like any other.
	rollback := func(stepErr error) error {
		if IsTransientStoreError(stepErr) {
			return stepErr
		}
		if rollbackErr := savepoint.Rollback(ctx); rollbackErr != nil && IsTransientStoreError(rollbackErr) {
			return rollbackErr
		}
		return nil
	}
	streak, err := boundedSourceFailureStreak(ctx, savepoint, claim)
	if err != nil || streak.Count < FailureStreakThreshold {
		if transientErr := rollback(err); transientErr != nil {
			return noLog, transientErr
		}
		if err != nil {
			return func() {
				slog.Default().Warn("providersync.needs_attention_streak_unavailable",
					slog.String("org_id", claim.OrgID), slog.String("source_id", claim.SourceID),
					slog.String("failure", "streak_query_failed"))
			}, nil
		}
		return noLog, nil
	}
	// Only the canonical row: the generic Complete clears exactly claim.Dataset,
	// so a stamp on an alias row would never clear after a success.
	tag, err := savepoint.Exec(ctx, markDatasetUnavailableSQL,
		claim.OrgID, claim.IntegrationID, claim.Dataset, streak.NeedsAttentionReason(), streak.LastAt.UTC(),
	)
	if err != nil {
		if transientErr := rollback(err); transientErr != nil {
			return noLog, transientErr
		}
		return func() {
			slog.Default().Warn("providersync.needs_attention_stamp_failed",
				slog.String("org_id", claim.OrgID), slog.String("source_id", claim.SourceID),
				slog.String("failure", "stamp_failed"))
		}, nil
	}
	if tag.RowsAffected() == 0 {
		if transientErr := rollback(nil); transientErr != nil {
			return noLog, transientErr
		}
		return func() {
			slog.Default().Warn("providersync.needs_attention_stamp_no_dataset_row",
				slog.String("org_id", claim.OrgID),
				slog.String("integration_id", claim.IntegrationID),
				slog.String("source_id", claim.SourceID),
				slog.String("dataset", claim.Dataset),
				slog.Int("failures_in_a_row", streak.Count))
		}, nil
	}
	if err := savepoint.Commit(ctx); err != nil {
		if IsTransientStoreError(err) {
			return noLog, err
		}
		return func() {
			slog.Default().Warn("providersync.needs_attention_stamp_failed",
				slog.String("org_id", claim.OrgID), slog.String("source_id", claim.SourceID),
				slog.String("failure", "commit_failed"))
		}, nil
	}
	return func() {
		slog.Default().Info("providersync.needs_attention_stamped",
			slog.String("org_id", claim.OrgID),
			slog.String("integration_id", claim.IntegrationID),
			slog.String("source_id", claim.SourceID),
			slog.String("provider", claim.Provider),
			slog.String("cause_class", streak.Class),
			slog.Int("failures_in_a_row", streak.Count),
			slog.Duration("retry_interval", FailureStreakRetryInterval))
	}, nil
}

// failureStreakReadTimeout bounds the worker's failure-streak read on the
// server (CHAOS-11432), like the scheduler's read (CHAOS-11427). A read that
// is cut off is not fatal: stampNeedsAttention logs it and writes no stamp.
const failureStreakReadTimeout = 500 * time.Millisecond

// boundedSourceFailureStreak runs sourceFailureStreak with a LOCAL
// statement_timeout and puts the previous value back before it returns, so the
// rest of the unit-fail transaction keeps the pool's own timeout. The caller
// rolls the savepoint back on error, which also ends the LOCAL setting.
func boundedSourceFailureStreak(ctx context.Context, tx pgx.Tx, claim Claim) (FailureStreak, error) {
	var previous string
	if err := tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&previous); err != nil {
		return FailureStreak{}, err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)",
		strconv.FormatInt(failureStreakReadTimeout.Milliseconds(), 10)); err != nil {
		return FailureStreak{}, err
	}
	streak, err := sourceFailureStreak(ctx, tx, claim)
	if err != nil {
		return FailureStreak{}, err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)", previous); err != nil {
		return FailureStreak{}, err
	}
	return streak, nil
}

// sourceFailureStreak reads the streak of one source from its newest terminal
// work-items units, the unit being terminalized included.
func sourceFailureStreak(ctx context.Context, tx pgx.Tx, claim Claim) (FailureStreak, error) {
	rows, err := tx.Query(ctx, RecentTerminalUnitsSQL,
		claim.OrgID, claim.IntegrationID, workItemsCanonicalDataset, RecentTerminalUnitsLimit)
	if err != nil {
		return FailureStreak{}, err
	}
	defer rows.Close()
	var outcomes []UnitOutcome
	for rows.Next() {
		var sourceID string
		var outcome UnitOutcome
		if err := rows.Scan(&sourceID, &outcome.Failed, &outcome.CauseClass, &outcome.At); err != nil {
			return FailureStreak{}, err
		}
		if sourceID == claim.SourceID {
			outcomes = append(outcomes, outcome)
		}
	}
	return FailureStreakOf(outcomes), rows.Err()
}
