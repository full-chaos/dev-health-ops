package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// executeChunkedStreaming is the page-at-a-time path. The handler owns
// provider pagination; this executor owns durable preparation, effect-ledger
// readback, and the lease fence. At most one provider page and one prepared
// sidecar are live in this function at a time.
func (executor CompleteRouteExecutor) executeChunkedStreaming(
	ctx context.Context,
	session *LeaseSession,
	descriptor CompleteRouteDescriptor,
	handler ChunkedCompleteRouteHandler,
) (CompleteRouteExecutionResult, error) {
	store, ok := executor.Committer.Ledger.(ChunkedEffectStore)
	if !ok || store == nil || (executor.Committer.Sink == nil && executor.EffectsFactory == nil) || handler == nil {
		return CompleteRouteExecutionResult{}, ErrInvalidConfiguration
	}
	policy := descriptor.ChunkPolicy
	if policy == (ChunkPolicy{}) {
		policy = DefaultChunkPolicy()
	}
	if policy.Validate() != nil {
		return CompleteRouteExecutionResult{}, ErrInvalidConfiguration
	}
	observer, _ := handler.(ChunkCommitObserver)
	rule, _ := handler.(ChunkFinalWatermarkRule)
	var result CompleteRouteExecutionResult
	err := session.Run(ctx, executor.HeartbeatInterval, func(
		workContext context.Context,
		guard providerfoundation.LeaseGuard,
	) error {
		now := executor.now()
		attemptElapsed := executor.attemptTimer()
		checkpoint, checkpointErr := store.LoadChunkCheckpoint(workContext, session.Claim, now)
		if checkpointErr != nil && !errors.Is(checkpointErr, ErrChunkCheckpointNotFound) {
			return checkpointErr
		}
		if errors.Is(checkpointErr, ErrChunkCheckpointNotFound) {
			checkpoint = ChunkCheckpoint{}
		}
		result.CommittedRows = checkpoint.CommittedRows
		result.AttemptStartOrdinal, result.AttemptStartRead = checkpoint.NextOrdinal, true
		nextOrdinal := checkpoint.PreparedChunks

		// Recovery always drains already-prepared sidecars first. A restart
		// never recollects a page whose normalized payload is durable.
		committedThisAttempt := 0
		for ordinal := checkpoint.NextOrdinal; ordinal < checkpoint.PreparedChunks; ordinal++ {
			chunk, loadErr := store.LoadPreparedChunk(workContext, session.Claim, ordinal, executor.now())
			if loadErr != nil {
				return loadErr
			}
			commitResult, commitErr := commitPreparedChunk(
				workContext, session.Claim, chunk, executor.Committer.Sink,
				executor.Committer.Readback, executor.Committer.Now, store,
			)
			result.Effects.Written += commitResult.Written
			result.Effects.Skipped += commitResult.Skipped
			result.Effects.MarkedCommitted += commitResult.MarkedCommitted
			result.Effects.ResetForReplay += commitResult.ResetForReplay
			result.Effects.IdempotentReplay += commitResult.IdempotentReplay
			if commitErr != nil {
				logChunkGroupFlush(session.Claim, flushReasonDrain, chunkRunRows(chunk), commitErr)
				return commitErr
			}
			if _, err := executor.markChunkCommitted(workContext, session.Claim, store, observer, ordinal, chunk); err != nil {
				logChunkGroupFlush(session.Claim, flushReasonDrain, chunkRunRows(chunk), err)
				return err
			}
			logChunkGroupFlush(session.Claim, flushReasonDrain, chunkRunRows(chunk), nil)
			committedThisAttempt++
			if (committedThisAttempt >= policy.MaxChunksPerAttempt || attemptElapsed() >= policy.MaxWallTime) && ordinal+1 < checkpoint.PreparedChunks {
				return newChunkContinuation(policy, executor.now().Add(time.Second), committedThisAttempt, attemptElapsed())
			}
		}
		checkpoint, checkpointErr = store.LoadChunkCheckpoint(workContext, session.Claim, executor.now())
		if checkpointErr != nil && !errors.Is(checkpointErr, ErrChunkCheckpointNotFound) {
			return checkpointErr
		}
		if errors.Is(checkpointErr, ErrChunkCheckpointNotFound) {
			checkpoint = ChunkCheckpoint{}
		}
		result.CommittedRows = checkpoint.CommittedRows
		if checkpoint.InventoryComplete {
			if checkpoint.TotalChunks < 1 || checkpoint.NextOrdinal != checkpoint.TotalChunks || checkpoint.PreparedChunks != checkpoint.TotalChunks {
				return ErrChunkCheckpointConflict
			}
			return loadChunkedFinalResult(workContext, session.Claim, store, rule, checkpoint.TotalChunks, &result, executor.now())
		}
		// A committed final sidecar means the inventory scan already finished
		// on an earlier attempt and only MarkInventoryComplete is outstanding.
		// Finalize from durable state instead of calling the provider: the
		// route's terminal cursor would otherwise re-enter pagination and
		// refetch the whole final phase (CHAOS-3820).
		if checkpoint.PreparedChunks > 0 && checkpoint.NextOrdinal == checkpoint.PreparedChunks {
			final, finalErr := store.LoadPreparedChunk(
				workContext, session.Claim, checkpoint.PreparedChunks-1, executor.now())
			if finalErr != nil && !errors.Is(finalErr, ErrPreparedChunkNotFound) {
				return finalErr
			}
			if finalErr == nil && final.InventoryComplete {
				if err := store.MarkInventoryComplete(workContext, session.Claim, executor.now()); err != nil {
					return err
				}
				checkpoint, checkpointErr = store.LoadChunkCheckpoint(workContext, session.Claim, executor.now())
				if checkpointErr != nil || !checkpoint.InventoryComplete || checkpoint.TotalChunks < 1 {
					if checkpointErr != nil {
						return checkpointErr
					}
					return ErrChunkCheckpointConflict
				}
				return loadChunkedFinalResult(
					workContext, session.Claim, store, rule, checkpoint.TotalChunks, &result, executor.now())
			}
		}

		// An attempt that drained prepared chunks up to a bound hands over BEFORE it asks the provider for anything: the drain
		// loop above does not hand over at its last prepared chunk (nothing was left to drain), and without this check the
		// attempt would fetch, prepare and commit one more sub-chunk past the bound (CHAOS-8328). The attempt must have committed
		// at least one chunk, so a bound that is already reached at the start of an attempt still lets every attempt progress.
		if committedThisAttempt > 0 && (committedThisAttempt >= policy.MaxChunksPerAttempt || attemptElapsed() >= policy.MaxWallTime) {
			return newChunkContinuation(policy, executor.now().Add(time.Second), committedThisAttempt, attemptElapsed())
		}

		credential, resolveErr := executor.Credentials.Resolve(
			workContext, guard, session.Claim.TenantScope(),
		)
		if resolveErr != nil {
			return resolveErr
		}
		if executor.EffectsFactory != nil {
			executor.Committer.Sink, executor.Committer.Readback, resolveErr = executor.EffectsFactory(credential)
			if resolveErr != nil || executor.Committer.Sink == nil {
				if resolveErr == nil {
					resolveErr = ErrInvalidConfiguration
				}
				return resolveErr
			}
		}
		client, clientErr := (Executor{Doer: executor.Doer, Retry: executor.Retry}).newClient(credential, guard)
		if clientErr != nil {
			return clientErr
		}
		client.Budget = executor.Budget
		client.BudgetKey = providerfoundation.BudgetKey{
			Provider: session.Claim.Provider, OrgID: session.Claim.OrgID,
			Host: client.BaseURL.Hostname(), CostClass: string(session.Claim.CostClass),
			Limit: executor.BudgetLimits[session.Claim.CostClass], TTL: executor.BudgetTTL,
		}
		client.Gate = executor.Gate(session.Claim, client)
		if client.Gate == nil {
			return ErrInvalidConfiguration
		}
		client.Metrics = executor.Metrics

		finalSeen := false
		var finalComparison ShadowComparison
		var callbackErr error
		// confirmedThisAttempt counts the chunks this attempt confirmed committed, a lost acknowledgement the read back
		// settled included; the commit span reports it. committedThisAttempt keeps deciding the attempt bounds.
		confirmedThisAttempt := 0
		// finalizeEmission validates a final emission and strips the unit metadata off a non-final one.
		finalizeEmission := func(emission ChunkRouteEmission) (CompleteRouteBatch, error) {
			batch := emission.Batch
			if emission.Final {
				batch.Result, batch.Watermark, callbackErr = applyGitHubWorkItemsIncompletePolicy(
					session.Claim.Provider, session.Claim.Dataset, batch.Result, batch.Watermark,
				)
				if callbackErr != nil {
					return CompleteRouteBatch{}, callbackErr
				}
				finalComparison, callbackErr = executor.Comparator.CompareCompleteRoute(workContext, session.Claim, batch)
				if callbackErr != nil {
					return CompleteRouteBatch{}, callbackErr
				}
				if !finalComparison.Match {
					return CompleteRouteBatch{}, ErrShadowMismatch
				}
				finalSeen = true
			} else {
				// Non-final pages cannot publish unit metadata. Keep the
				// evidence in the final emission only.
				batch.Result, batch.Watermark = nil, nil
				batch.Evidence = FetchEvidence{}
				batch.WorklogObservations = nil
			}
			return batch, nil
		}
		// prepareGroup makes a whole emission durable as one group BEFORE any of it reaches the sink.
		prepareGroup := func(emission ChunkRouteEmission, batch CompleteRouteBatch) ([]PreparedProviderChunk, error) {
			// ONE instant stamps the chunks' ledger: the split measures with it and the store writes with it. The lease fence
			// reads a fresh clock after the split.
			stampAt := executor.now()
			chunks, splitErr := splitStampedEmission(batch, chunkStamps{
				Claim: session.Claim, CursorBefore: emission.CursorBefore, CursorAfter: emission.CursorAfter,
				Final: emission.Final, Result: batch.Result, Watermark: batch.Watermark, Evidence: batch.Evidence,
				Comparison: finalComparison, WorklogObservations: batch.WorklogObservations,
				OrdinalBase: nextOrdinal, StampAt: stampAt,
			}, policy)
			if splitErr != nil {
				return nil, splitErr
			}
			if len(chunks) == 0 {
				return nil, ErrChunkPolicyExceeded
			}
			// The whole emission is made durable BEFORE any of it reaches
			// the sink. Preparing and committing one sub-chunk at a time
			// left a window where committed rows existed for an emission
			// the cursor had not advanced past, so recovery refetched the
			// item and wrote those rows again (CHAOS-3821). The chunks reach
			// the store exactly as the split measured them.
			preparedGroup, prepareErr := store.PrepareChunkGroup(
				workContext, session.Claim, chunks, stampAt, executor.now())
			if prepareErr != nil {
				return nil, prepareErr
			}
			nextOrdinal += len(preparedGroup)
			return preparedGroup, nil
		}
		// prepareEmission is finalizeEmission, then prepareGroup inside its chunk_prepare span: the final validation is
		// not prepare time.
		prepareEmission := func(emission ChunkRouteEmission) ([]PreparedProviderChunk, error) {
			batch, err := finalizeEmission(emission)
			if err != nil {
				return nil, err
			}
			span := startChunkPrepareSpan(workContext)
			preparedGroup, err := prepareGroup(emission, batch)
			endChunkPrepareSpan(workContext, span, preparedGroup, err)
			return preparedGroup, err
		}
		commitPrepared := func(emission ChunkRouteEmission, preparedGroup []PreparedProviderChunk) error {
			for position, prepared := range preparedGroup {
				commitResult, commitErr := commitPreparedChunk(
					workContext, session.Claim, prepared, executor.Committer.Sink,
					executor.Committer.Readback, executor.Committer.Now, store,
				)
				result.Effects.Written += commitResult.Written
				result.Effects.Skipped += commitResult.Skipped
				result.Effects.MarkedCommitted += commitResult.MarkedCommitted
				result.Effects.ResetForReplay += commitResult.ResetForReplay
				result.Effects.IdempotentReplay += commitResult.IdempotentReplay
				if commitErr != nil {
					return commitErr
				}
				confirmed, err := executor.markChunkCommitted(workContext, session.Claim, store, observer, prepared.Ordinal, prepared)
				if confirmed {
					confirmedThisAttempt++
				}
				if err != nil {
					return err
				}
				committedThisAttempt++
				// The bounds are checked after EVERY sub-chunk, also inside this emission (CHAOS-8328): one emission can hold
				// hundreds of sub-chunks. The rest of the group is already durable (prepared as one group above), so the
				// continuation costs nothing: the next attempt drains the prepared chunks before it asks the provider for anything.
				// After the LAST sub-chunk of the FINAL emission there is nothing left to hand over.
				more := position+1 < len(preparedGroup) || !emission.Final
				if more && (committedThisAttempt >= policy.MaxChunksPerAttempt || attemptElapsed() >= policy.MaxWallTime) {
					return newChunkContinuation(policy, executor.now().Add(time.Second), committedThisAttempt, attemptElapsed())
				}
			}
			return nil
		}
		// commitGroup is commitPrepared inside its chunk_commit span; the span counts the chunks this call confirmed (a
		// prefix of the group: the chunks commit in order and the first error ends the call).
		// The span and the Info line also name why the group was committed (flushReason*) and how many runs it holds
		// (the ci_pipeline_runs rows of the whole prepared group, whatever this call confirmed).
		commitGroup := func(emission ChunkRouteEmission, preparedGroup []PreparedProviderChunk, reason string) error {
			span := startChunkCommitSpan(workContext)
			before := confirmedThisAttempt
			err := commitPrepared(emission, preparedGroup)
			runs := groupRunRows(preparedGroup)
			endChunkCommitSpan(workContext, span, preparedGroup[:confirmedThisAttempt-before], reason, runs, err)
			logChunkGroupFlush(session.Claim, reason, runs, err)
			return err
		}
		prepareAndCommit := func(emission ChunkRouteEmission) error {
			preparedGroup, err := prepareEmission(emission)
			if err != nil {
				return err
			}
			return commitGroup(emission, preparedGroup, flushReasonDirect)
		}
		// pending is a coalesced group of contiguous coalescable emissions that is
		// not durable yet. It is committed (flushed) before any emission that
		// cannot join it, at the wall bound, and before the final emission. A
		// pending group that never flushes leaves the durable cursor at its first
		// CursorBefore, so a restart re-reads it: nothing is skipped or written twice.
		var pending *ChunkRouteEmission
		heldEmissions := 0
		// flush commits the held group, for reason; prepared says the group became durable at its ordinals (its prepare
		// succeeded), whatever the commit then did.
		flush := func(reason string) (prepared bool, err error) {
			if pending == nil {
				return false, nil
			}
			group := *pending
			pending, heldEmissions = nil, 0
			preparedGroup, err := prepareEmission(group)
			if err != nil {
				return false, err
			}
			return true, commitGroup(group, preparedGroup, reason)
		}
		// stageAfterFlush keeps the emission whose arrival ended a durable held group: when that flush stops the attempt
		// (continuation) or fails after its prepare, the emission is prepared as its own group, not dropped, and the next
		// attempt drains it. A held group whose prepare failed is not durable: nothing is staged after it.
		stageAfterFlush := func(emission ChunkRouteEmission, flushErr error) error {
			if _, stageErr := prepareEmission(emission); stageErr != nil {
				if errors.As(flushErr, new(ChunkContinuationError)) {
					return stageErr
				}
				return errors.Join(flushErr, stageErr)
			}
			return flushErr
		}
		hold := func(group ChunkRouteEmission) error {
			pending = &group
			heldEmissions++
			if attemptElapsed() >= policy.MaxWallTime {
				_, err := flush(flushReasonWallBound)
				return err
			}
			return nil
		}
		streamErr := handler.CollectChunks(
			workContext, session.Claim, credential, client, checkpointTime(checkpoint, now), checkpoint.NextCursor,
			func(emission ChunkRouteEmission) error {
				if err := validateChunkEmissionKind(emission); err != nil {
					return err
				}
				if emission.Barrier {
					_, err := flush(flushReasonBarrier)
					return err
				}
				if err := emission.Batch.validate(descriptor); err != nil {
					return err
				}
				if pending != nil {
					if merged, ok := coalesceChunkEmissions(session.Claim, policy, *pending, emission, nextOrdinal, executor.now()); ok {
						return hold(merged)
					}
					if prepared, err := flush(flushReasonNonJoinable); err != nil {
						if !prepared {
							return err
						}
						return stageAfterFlush(emission, err)
					}
				}
				if emission.Coalescable && !emission.Final && coalescedEmissionFits(session.Claim, policy, emission, nextOrdinal, executor.now()) {
					return hold(emission)
				}
				return prepareAndCommit(emission)
			},
		)
		if streamErr == nil && pending != nil {
			streamErr = ErrChunkCheckpointConflict
		}
		if streamErr != nil && pending != nil {
			// A source error ended the walk with a held group of runs that were read whole: commit it under the live
			// lease, as a group per run would already have been. A lost lease writes nothing; those runs are read again.
			if leaseErr := guard.Assert(workContext); leaseErr != nil || errors.Is(streamErr, providerfoundation.ErrLeaseLost) || errors.Is(streamErr, ErrLeaseLost) {
				slog.Warn("held coalesced runs not written: the lease is lost; the next attempt reads them again",
					"provider", session.Claim.Provider, "dataset", session.Claim.Dataset, "unit", session.Claim.ID,
					"held_emissions", heldEmissions)
				pending, heldEmissions = nil, 0
			} else if _, flushErr := flush(flushReasonSourceError); flushErr != nil && !errors.As(flushErr, new(ChunkContinuationError)) {
				// A continuation here means the group committed and reached a bound: the source error stays the result.
				streamErr = errors.Join(streamErr, flushErr)
			}
		}
		if streamErr != nil {
			return streamErr
		}
		if !finalSeen {
			return ErrChunkCheckpointConflict
		}
		if err := store.MarkInventoryComplete(workContext, session.Claim, executor.now()); err != nil {
			return err
		}
		checkpoint, checkpointErr = store.LoadChunkCheckpoint(workContext, session.Claim, executor.now())
		if checkpointErr != nil || !checkpoint.InventoryComplete || checkpoint.TotalChunks < 1 {
			if checkpointErr != nil {
				return checkpointErr
			}
			return ErrChunkCheckpointConflict
		}
		result.Comparison = finalComparison
		return loadChunkedFinalResult(workContext, session.Claim, store, rule, checkpoint.TotalChunks, &result, executor.now())
	})
	return result, err
}

// chunkRunRows is the runs of a chunk: its ci_pipeline_runs rows, one per run of the runs phase. It is the one meaning of
// runs_in_group on every path, so the runs of all committed lines add up to the rows the sink received (an emission with no
// run row, such as a report page or an open-phase skip, holds 0 runs; a chunk of another route has none).
func chunkRunRows(chunk PreparedProviderChunk) int {
	runs := 0
	for _, effect := range chunk.Effects {
		if effect.Destination == "ci_pipeline_runs" {
			runs += len(effect.Rows)
		}
	}
	return runs
}

func groupRunRows(group []PreparedProviderChunk) int {
	runs := 0
	for _, chunk := range group {
		runs += chunkRunRows(chunk)
	}
	return runs
}

// logChunkGroupFlush writes the one Info line of a commitGroup call (counts and tokens only, the correlation keys of the
// lease-lost warning of the held group): why the group was committed, how many runs it holds, and whether it committed.
// A group that reached an attempt bound is committed.
func logChunkGroupFlush(claim Claim, reason string, runs int, err error) {
	outcome := "committed"
	if err != nil && !errors.Is(err, ErrChunkContinuation) {
		outcome = "failed"
	}
	slog.Info("sync_provider_chunk_group_flush",
		"provider", claim.Provider, "dataset", claim.Dataset, "unit", claim.ID,
		"flush_reason", reason, "runs_in_group", runs, "outcome", outcome)
}

// markChunkCommitted marks one prepared chunk committed and tells the route's
// ChunkCommitObserver (nil: none) of a commit it confirmed. A failed mark may
// still be durable (a lost acknowledgement), and no later recovery drains a
// chunk the checkpoint already moved past, so the checkpoint read back decides;
// a read back that fails too leaves the commit unknown. confirmed says the commit is known durable (the mark returned
// nil, or the read back moved past the chunk); err is the mark's error either way.
func (executor CompleteRouteExecutor) markChunkCommitted(
	ctx context.Context, claim Claim, store ChunkedEffectStore, observer ChunkCommitObserver,
	ordinal int, chunk PreparedProviderChunk,
) (confirmed bool, err error) {
	err = store.MarkChunkCommitted(ctx, claim, ordinal, chunk.ManifestDigest, executor.now())
	if observer == nil {
		return err == nil, err
	}
	if err != nil {
		checkpoint, loadErr := store.LoadChunkCheckpoint(ctx, claim, executor.now())
		if loadErr != nil {
			observer.ObserveUnconfirmedChunk(claim, chunk)
			return false, err
		}
		if checkpoint.NextOrdinal <= ordinal {
			return false, err
		}
	}
	observer.ObserveCommittedChunk(claim, chunk, executor.Metrics)
	return true, err
}

func checkpointTime(checkpoint ChunkCheckpoint, fallback time.Time) time.Time {
	if !checkpoint.NormalizedAt.IsZero() {
		return checkpoint.NormalizedAt
	}
	return fallback
}

// loadChunkedFinalResult publishes completion state from durable chunks. The
// comparison's record counts come from the checkpoint's cumulative committed
// row count, NOT from the final chunk: that chunk carries only metadata and no
// rows, so comparing against it reported zero records for a sync of any size
// and could not detect an omitted or duplicated chunk (CHAOS-3823). Every
// publish, fresh or recovered, passes the watermark through the route's rule
// (publishedFinalWatermark; nil rule: the stored watermark).
func loadChunkedFinalResult(
	ctx context.Context,
	claim Claim,
	store ChunkedEffectStore,
	rule ChunkFinalWatermarkRule,
	total int,
	result *CompleteRouteExecutionResult,
	now time.Time,
) error {
	if total < 1 || result == nil {
		return ErrChunkCheckpointConflict
	}
	checkpoint, checkpointErr := store.LoadChunkCheckpoint(ctx, claim, now)
	if checkpointErr != nil {
		return checkpointErr
	}
	final, err := store.LoadPreparedChunk(ctx, claim, total-1, now)
	if err != nil || final.Ordinal != total-1 || final.TotalChunks != total || !final.InventoryComplete {
		if err != nil {
			return err
		}
		return ErrChunkCheckpointConflict
	}
	result.Fetch, result.Result = final.Evidence, final.Result
	result.Watermark = publishedFinalWatermark(claim, rule, final)
	result.Comparison = final.Comparison
	result.Comparison.NativeRecords = int(checkpoint.CommittedRows)
	result.Comparison.PythonRecords = int(checkpoint.CommittedRows)
	result.CommittedRows = checkpoint.CommittedRows
	result.WorklogObservations = final.WorklogObservations
	return nil
}

// coalesceChunkEmissions merges next into the pending coalesced group when both
// are coalescable and non-final, next starts at the cursor the group ends at,
// every shared destination has one recovery policy, and the merged rows still
// fit ONE sub-chunk of the policy. The merged emission keeps the group's
// CursorBefore and takes next's CursorAfter.
func coalesceChunkEmissions(
	claim Claim, policy ChunkPolicy, pending, next ChunkRouteEmission, ordinalBase int, now time.Time,
) (ChunkRouteEmission, bool) {
	if !pending.Coalescable || !next.Coalescable || pending.Final || next.Final ||
		next.CursorBefore == "" || next.CursorBefore != pending.CursorAfter {
		return ChunkRouteEmission{}, false
	}
	rows := map[string][]json.RawMessage{}
	recovery := map[string]EffectRecoveryPolicy{}
	order := make([]string, 0, len(pending.Batch.Effects)+len(next.Batch.Effects))
	for _, effect := range append(append([]EffectBatch(nil), pending.Batch.Effects...), next.Batch.Effects...) {
		if len(effect.MembershipRejections) > 0 {
			return ChunkRouteEmission{}, false
		}
		known, seen := recovery[effect.Destination]
		if !seen {
			recovery[effect.Destination] = effect.Recovery
			order = append(order, effect.Destination)
		} else if known != effect.Recovery {
			return ChunkRouteEmission{}, false
		}
		rows[effect.Destination] = append(rows[effect.Destination], effect.Rows...)
	}
	effects := make([]EffectBatch, 0, len(order))
	for _, destination := range order {
		effect, err := BuildEffectBatch(destination, recovery[destination], rows[destination])
		if err != nil {
			return ChunkRouteEmission{}, false
		}
		effects = append(effects, effect)
	}
	merged := ChunkRouteEmission{
		Batch: CompleteRouteBatch{Effects: effects}, CursorBefore: pending.CursorBefore,
		CursorAfter: next.CursorAfter, Coalescable: true,
	}
	if !coalescedEmissionFits(claim, policy, merged, ordinalBase, now) {
		return ChunkRouteEmission{}, false
	}
	return merged, true
}

// coalescedEmissionFits reports whether a non-final emission is ONE sub-chunk
// of the policy that the chunk store accepts: the stamped split (the store's
// own refusal) runs on it at the next ordinal, so no estimate decides. The
// group is prepared later at its own instant; if that changes the verdict the
// prepare's split halves the group into more chunks (nothing is refused).
func coalescedEmissionFits(claim Claim, policy ChunkPolicy, emission ChunkRouteEmission, ordinalBase int, now time.Time) bool {
	if len(emission.Batch.Effects) == 0 {
		return false
	}
	chunks, err := splitStampedEmission(CompleteRouteBatch{Effects: emission.Batch.Effects}, chunkStamps{
		Claim: claim, CursorBefore: emission.CursorBefore, CursorAfter: emission.CursorAfter,
		OrdinalBase: ordinalBase, StampAt: now,
	}, policy)
	return err == nil && len(chunks) == 1
}

// validateChunkEmissionKind refuses an emission kind the executor does not know: a barrier carries nothing else, and
// a coalescable emission is never final.
func validateChunkEmissionKind(emission ChunkRouteEmission) error {
	if emission.Barrier && (emission.Final || emission.Coalescable || emission.CursorBefore != "" ||
		emission.CursorAfter != "" || !reflect.DeepEqual(emission.Batch, CompleteRouteBatch{})) {
		return fmt.Errorf("%w: a chunk barrier emission carries a batch, a cursor or another kind", ErrInvalidConfiguration)
	}
	if emission.Coalescable && emission.Final {
		return fmt.Errorf("%w: a final chunk emission is marked coalescable", ErrInvalidConfiguration)
	}
	return nil
}
