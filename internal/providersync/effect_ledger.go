package providersync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/jackc/pgx/v5"
)

const (
	effectLedgerResultKey     = "go_effect_ledger_v1"
	maxEffectDestinations     = 32
	maxEffectRows             = 200_000
	maxEffectPayloadBytes     = 128 << 20
	maxEffectLedgerStateBytes = 32 << 10
)

// EffectBoundExceededError is the typed refusal of a result above the bounded
// write contract (see providerfoundation.EffectBoundError).
type EffectBoundExceededError = providerfoundation.EffectBoundError

type EffectRecoveryPolicy string
type EffectInspection string

const (
	EffectReplaySafe       EffectRecoveryPolicy = "replay_safe"
	EffectReadbackRequired EffectRecoveryPolicy = "readback_required"
	EffectRecoveryBlocked  EffectRecoveryPolicy = "blocked"

	EffectExact    EffectInspection = "exact"
	EffectAbsent   EffectInspection = "absent"
	EffectConflict EffectInspection = "conflict"
)

type EffectBatch struct {
	Destination   string
	ContentDigest string
	Recovery      EffectRecoveryPolicy
	Rows          []json.RawMessage
	PayloadBytes  int
	// MembershipRejections (CHAOS-4320 round 6, chris via team-lead,
	// 2026-09-10) is a SEPARATE durable payload from Rows, used ONLY by the
	// work_item_team_attributions destination to carry repo-ownership-gate
	// rejection events. It is NOT part of ContentDigest/PayloadBytes/
	// BuildEffectBatch's validation -- every other destination, and every
	// other caller of BuildEffectBatch, simply never populates it and is
	// completely unaffected. Deliberately separate from Rows rather than a
	// same-shaped marker row within it (round 4/5's approach, removed):
	// InspectGitHubWorkItemEffect only ever reads Rows, so it needs no
	// knowledge of rejections at all, and cannot silently fall out of sync
	// with what the writer excludes the way it did when a marker row's
	// exclusion logic lived only in WriteGitHubWorkItemEffect.
	MembershipRejections []json.RawMessage
}

// reportMemberPathSuffix opens the last field of a suite row (testSuiteResultRow.ReportMemberPath, CHAOS-14084). The digest leaves it
// out, so a chunk a build without the field prepared and a build with it prepares again share one digest across a workers roll.
const reportMemberPathSuffix = `,"report_member_path":"`

func withoutReportMemberPath(row json.RawMessage) json.RawMessage {
	at := bytes.LastIndex(row, []byte(reportMemberPathSuffix))
	if at < 0 || !bytes.HasSuffix(row, []byte(`"}`)) {
		return row
	}
	return append(append(json.RawMessage(nil), row[:at]...), '}')
}

// digestOmittedActorType names the actor type field of a destination's rows (CHAOS-7987). The digest leaves it out, so a
// chunk a build without the field prepared and a build with it prepares again share one digest across a workers roll. The
// value is from a closed set (validActorType), so it holds no quote or escape.
var digestOmittedActorType = map[string]string{
	"git_pull_request_reviews": "reviewer_type",
	"git_pull_requests":        "author_type",
}

// withoutActorType removes one `"<key>":"<value>"` member from a compact row object, wherever it stands (a projected row
// has sorted keys). A quote inside another string value is escaped, so the member text cannot occur inside one.
func withoutActorType(row json.RawMessage, key string) json.RawMessage {
	member := []byte(`"` + key + `":"`)
	for from := 0; ; {
		at := bytes.Index(row[from:], member)
		if at < 0 {
			return row
		}
		at += from
		if at == 0 || (row[at-1] != ',' && row[at-1] != '{') {
			from = at + 1
			continue
		}
		end := bytes.IndexByte(row[at+len(member):], '"')
		if end < 0 {
			return row
		}
		stop := at + len(member) + end + 1
		start := at
		switch {
		case row[at-1] == ',':
			start = at - 1
		case stop < len(row) && row[stop] == ',':
			stop++
		}
		return append(append(json.RawMessage(nil), row[:start]...), row[stop:]...)
	}
}

func BuildEffectBatch(
	destination string,
	recovery EffectRecoveryPolicy,
	rows []json.RawMessage,
) (EffectBatch, error) {
	destination = strings.TrimSpace(destination)
	if len(rows) > maxEffectRows {
		return EffectBatch{}, &EffectBoundExceededError{Limit: "rows", Table: destination, Rows: len(rows)}
	}
	if destination == "" || !validEffectRecovery(recovery) {
		return EffectBatch{}, ErrEffectRecoveryUnsafe
	}
	canonical := make([]json.RawMessage, 0, len(rows))
	total := 0
	for _, row := range rows {
		var compact bytes.Buffer
		if len(row) == 0 || json.Compact(&compact, row) != nil {
			return EffectBatch{}, ErrEffectRecoveryUnsafe
		}
		var object map[string]json.RawMessage
		if json.Unmarshal(compact.Bytes(), &object) != nil || object == nil {
			return EffectBatch{}, ErrEffectRecoveryUnsafe
		}
		encoded := append(json.RawMessage(nil), compact.Bytes()...)
		if total > maxEffectPayloadBytes-len(encoded) {
			return EffectBatch{}, &EffectBoundExceededError{
				Limit: "payload_bytes", Table: destination, Rows: len(rows), Bytes: total + len(encoded),
			}
		}
		total += len(encoded)
		canonical = append(canonical, encoded)
	}
	sort.Slice(canonical, func(left, right int) bool {
		return bytes.Compare(canonical[left], canonical[right]) < 0
	})
	digested := canonical
	if key, ok := digestOmittedActorType[destination]; ok {
		digested = make([]json.RawMessage, len(canonical))
		for index, row := range canonical {
			digested[index] = withoutActorType(row, key)
		}
		sort.Slice(digested, func(left, right int) bool {
			return bytes.Compare(digested[left], digested[right]) < 0
		})
	}
	if destination == "test_suite_results" {
		digested = make([]json.RawMessage, len(canonical))
		for index, row := range canonical {
			digested[index] = withoutReportMemberPath(row)
		}
		sort.Slice(digested, func(left, right int) bool {
			return bytes.Compare(digested[left], digested[right]) < 0
		})
	}
	hash := sha256.New()
	hash.Write([]byte(destination))
	hash.Write([]byte{0})
	for _, row := range digested {
		hash.Write(row)
		hash.Write([]byte{'\n'})
	}
	return EffectBatch{
		Destination: destination, ContentDigest: hex.EncodeToString(hash.Sum(nil)),
		Recovery: recovery, Rows: canonical, PayloadBytes: total,
	}, nil
}

type EffectLedgerEntry struct {
	Index         int                   `json:"index"`
	Destination   string                `json:"destination"`
	ContentDigest string                `json:"content_digest"`
	RowCount      int                   `json:"row_count"`
	Recovery      EffectRecoveryPolicy  `json:"recovery"`
	Status        GenerationBlockStatus `json:"status"`
	StartedAt     *time.Time            `json:"started_at,omitempty"`
	CommittedAt   *time.Time            `json:"committed_at,omitempty"`
}

type EffectLedgerState struct {
	SchemaVersion    string                          `json:"schema_version"`
	Generation       string                          `json:"generation"`
	Provider         string                          `json:"provider"`
	Dataset          string                          `json:"dataset"`
	Effects          []EffectLedgerEntry             `json:"effects"`
	PreparedSnapshot *PreparedRouteSnapshotReference `json:"prepared_snapshot,omitempty"`
	CreatedAt        time.Time                       `json:"created_at"`
	UpdatedAt        time.Time                       `json:"updated_at"`
}

func NewEffectLedgerState(
	claim Claim,
	batches []EffectBatch,
	now time.Time,
) (EffectLedgerState, error) {
	if claim.Validate() != nil || len(batches) < 1 ||
		len(batches) > maxEffectDestinations || now.IsZero() {
		return EffectLedgerState{}, ErrEffectRecoveryUnsafe
	}
	batches = append([]EffectBatch(nil), batches...)
	sortEffectBatches(batches)
	state := EffectLedgerState{
		SchemaVersion: "v1", Generation: claim.GenerationKey(),
		Provider: claim.Provider, Dataset: claim.Dataset,
		CreatedAt: now.UTC(), UpdatedAt: now.UTC(),
		Effects: make([]EffectLedgerEntry, 0, len(batches)),
	}
	for index, batch := range batches {
		if index > 0 && batches[index-1].Destination == batch.Destination {
			return EffectLedgerState{}, ErrEffectRecoveryUnsafe
		}
		state.Effects = append(state.Effects, EffectLedgerEntry{
			Index: index, Destination: batch.Destination,
			ContentDigest: batch.ContentDigest, RowCount: len(batch.Rows),
			Recovery: batch.Recovery, Status: GenerationBlockPending,
		})
	}
	if encodeEffectLedgerState(state) == nil {
		return EffectLedgerState{}, ErrEffectRecoveryUnsafe
	}
	return state, nil
}

func (state EffectLedgerState) validate() error {
	if (state.SchemaVersion != "v1" && state.SchemaVersion != "v2") || state.Generation == "" ||
		strings.TrimSpace(state.Provider) == "" || strings.TrimSpace(state.Dataset) == "" ||
		len(state.Effects) < 1 || len(state.Effects) > maxEffectDestinations ||
		state.CreatedAt.IsZero() || state.UpdatedAt.IsZero() {
		return ErrEffectLedgerConflict
	}
	if state.SchemaVersion == "v1" && state.PreparedSnapshot != nil {
		return ErrEffectLedgerConflict
	}
	if state.SchemaVersion == "v2" &&
		(state.PreparedSnapshot == nil || state.PreparedSnapshot.validate() != nil) {
		return ErrEffectLedgerConflict
	}
	seen := map[string]bool{}
	for index, effect := range state.Effects {
		if effect.Index != index || strings.TrimSpace(effect.Destination) == "" ||
			seen[effect.Destination] || !validDigest(effect.ContentDigest) ||
			effect.RowCount < 0 || effect.RowCount > maxEffectRows ||
			!validEffectRecovery(effect.Recovery) {
			return ErrEffectLedgerConflict
		}
		seen[effect.Destination] = true
		switch effect.Status {
		case GenerationBlockPending:
			if effect.StartedAt != nil || effect.CommittedAt != nil {
				return ErrEffectLedgerConflict
			}
		case GenerationBlockWriting:
			if effect.StartedAt == nil || effect.CommittedAt != nil {
				return ErrEffectLedgerConflict
			}
		case GenerationBlockCommitted:
			if effect.StartedAt == nil || effect.CommittedAt == nil {
				return ErrEffectLedgerConflict
			}
		default:
			return ErrEffectLedgerConflict
		}
	}
	return nil
}

func validEffectRecovery(policy EffectRecoveryPolicy) bool {
	switch policy {
	case EffectReplaySafe, EffectReadbackRequired, EffectRecoveryBlocked:
		return true
	default:
		return false
	}
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func encodeEffectLedgerState(state EffectLedgerState) []byte {
	if state.validate() != nil {
		return nil
	}
	encoded, err := json.Marshal(state)
	if err != nil || len(encoded) > maxEffectLedgerStateBytes {
		return nil
	}
	return encoded
}

func decodeEffectLedgerState(raw []byte) (EffectLedgerState, error) {
	if len(raw) == 0 || len(raw) > maxEffectLedgerStateBytes {
		return EffectLedgerState{}, ErrEffectRecoveryUnsafe
	}
	var state EffectLedgerState
	if json.Unmarshal(raw, &state) != nil || state.validate() != nil {
		return EffectLedgerState{}, ErrEffectLedgerConflict
	}
	return state, nil
}

func sameEffectManifest(left, right EffectLedgerState) bool {
	if left.SchemaVersion != right.SchemaVersion ||
		left.Generation != right.Generation || left.Provider != right.Provider ||
		left.Dataset != right.Dataset || len(left.Effects) != len(right.Effects) ||
		!samePreparedRouteSnapshotReference(left.PreparedSnapshot, right.PreparedSnapshot) {
		return false
	}
	return sameEffectEntries(left, right)
}

func sameEffectEntries(left, right EffectLedgerState) bool {
	if left.Generation != right.Generation || left.Provider != right.Provider ||
		left.Dataset != right.Dataset || len(left.Effects) != len(right.Effects) {
		return false
	}
	for index := range left.Effects {
		a, b := left.Effects[index], right.Effects[index]
		if a.Index != b.Index || a.Destination != b.Destination ||
			a.ContentDigest != b.ContentDigest || a.RowCount != b.RowCount ||
			a.Recovery != b.Recovery {
			return false
		}
	}
	return true
}

type EffectLedger interface {
	LoadEffects(context.Context, Claim, time.Time) (EffectLedgerState, error)
	PrepareEffects(context.Context, Claim, EffectLedgerState, time.Time) (EffectLedgerState, error)
	BeginEffect(context.Context, Claim, int, string, time.Time) error
	CommitEffect(context.Context, Claim, int, string, time.Time) error
	ResolveEffect(
		context.Context,
		Claim,
		int,
		string,
		GenerationBlockResolution,
		time.Time,
	) error
}

// PreparedEffectLedger is the opt-in durable payload sidecar for complete
// routes whose manifest cannot be deterministically rebuilt from mutable
// provider state. The same object owns both contracts so a binary cannot wire
// the effect ledger and its exact recovery payload to different stores.
type PreparedEffectLedger interface {
	EffectLedger
	PrepareRouteSnapshot(
		context.Context,
		Claim,
		CompleteRouteBatch,
		ShadowComparison,
		time.Time,
	) (EffectLedgerState, error)
	LoadRouteSnapshot(
		context.Context,
		Claim,
		EffectLedgerState,
		time.Time,
	) (PreparedRouteManifest, error)
}

// EffectLedgerReplanner is intentionally separate from EffectLedger. Only a
// route that can prove its first ordered durable effect is absent may discard
// a prepared manifest whose provider-dependent rows can no longer be
// reproduced. The repository rechecks the exact loaded state under the same
// row lock used by all other ledger transitions.
type EffectLedgerReplanner interface {
	ResetPreparedEffectsForReplan(
		context.Context,
		Claim,
		EffectLedgerState,
		time.Time,
	) error
}

func (repository *PostgresRepository) LoadEffects(
	ctx context.Context,
	claim Claim,
	now time.Time,
) (EffectLedgerState, error) {
	if repository == nil || repository.Pool == nil || ctx == nil ||
		claim.Validate() != nil || now.IsZero() {
		return EffectLedgerState{}, ErrInvalidConfiguration
	}
	var raw []byte
	if err := repository.Pool.QueryRow(
		ctx, loadEffectLedgerSQL, claim.ID, claim.Owner, now.UTC(),
	).Scan(&raw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return EffectLedgerState{}, ErrLeaseLost
		}
		return EffectLedgerState{}, ErrEffectLedgerConflict
	}
	if len(raw) == 0 {
		return EffectLedgerState{}, ErrEffectLedgerNotFound
	}
	return decodeEffectLedgerState(raw)
}

func (repository *PostgresRepository) PrepareEffects(
	ctx context.Context,
	claim Claim,
	desired EffectLedgerState,
	now time.Time,
) (EffectLedgerState, error) {
	if desired.validate() != nil || now.IsZero() {
		return EffectLedgerState{}, ErrInvalidConfiguration
	}
	var prepared EffectLedgerState
	err := repository.mutateGenerationJournal(ctx, claim, now, func(document map[string]json.RawMessage) error {
		raw := document[effectLedgerResultKey]
		if len(raw) != 0 {
			var err error
			prepared, err = decodeEffectLedgerState(raw)
			if err != nil || !sameEffectManifest(prepared, desired) {
				return ErrEffectLedgerConflict
			}
			return nil
		}
		prepared = desired
		prepared.CreatedAt = now.UTC()
		prepared.UpdatedAt = now.UTC()
		encoded := encodeEffectLedgerState(prepared)
		if len(encoded) == 0 {
			return ErrEffectRecoveryUnsafe
		}
		document[effectLedgerResultKey] = encoded
		return nil
	})
	return prepared, err
}

func (repository *PostgresRepository) BeginEffect(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	now time.Time,
) error {
	return repository.transitionEffect(
		ctx, claim, index, digest, now,
		GenerationBlockPending, GenerationBlockWriting, nil,
	)
}

func (repository *PostgresRepository) CommitEffect(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	now time.Time,
) error {
	return repository.transitionEffect(
		ctx, claim, index, digest, now,
		GenerationBlockWriting, GenerationBlockCommitted, nil,
	)
}

// CommitEffectRows is CommitEffect given the batch the effect wrote. When the
// effect really flips to Committed, the batch's repository identity events are
// appended in the same transaction (see appendRepositoryIdentities).
func (repository *PostgresRepository) CommitEffectRows(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	batch EffectBatch,
	now time.Time,
) error {
	return repository.transitionEffect(
		ctx, claim, index, digest, now,
		GenerationBlockWriting, GenerationBlockCommitted,
		func(tx pgx.Tx, entry EffectLedgerEntry) error {
			return repository.appendRepositoryIdentities(ctx, tx, claim, entry, batch)
		},
	)
}

func (repository *PostgresRepository) ResolveEffect(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	resolution GenerationBlockResolution,
	now time.Time,
) error {
	return repository.resolveEffect(ctx, claim, index, digest, resolution, now, nil)
}

// MarkEffectCommittedRows is ResolveEffect(GenerationBlockMarkCommitted) given
// the batch the readback found exact: the recovery flip appends the batch's
// repository identity events in its transaction, as CommitEffectRows does.
func (repository *PostgresRepository) MarkEffectCommittedRows(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	batch EffectBatch,
	now time.Time,
) error {
	return repository.resolveEffect(
		ctx, claim, index, digest, GenerationBlockMarkCommitted, now,
		func(tx pgx.Tx, entry EffectLedgerEntry) error {
			return repository.appendRepositoryIdentities(ctx, tx, claim, entry, batch)
		},
	)
}

// effectFlipHook runs in the ledger transaction after an effect is checked to
// flip to Committed and before the ledger is written.
type effectFlipHook func(pgx.Tx, EffectLedgerEntry) error

func (repository *PostgresRepository) resolveEffect(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	resolution GenerationBlockResolution,
	now time.Time,
	onCommit effectFlipHook,
) error {
	if index < 0 || digest == "" || now.IsZero() {
		return ErrInvalidConfiguration
	}
	return repository.mutateGenerationJournalTx(ctx, claim, now, func(tx pgx.Tx, document map[string]json.RawMessage) error {
		state, err := decodeEffectLedgerState(document[effectLedgerResultKey])
		if err != nil || index >= len(state.Effects) ||
			state.Effects[index].ContentDigest != digest {
			return ErrEffectLedgerConflict
		}
		effect := &state.Effects[index]
		now = now.UTC()
		switch resolution {
		case GenerationBlockMarkCommitted:
			if effect.Status == GenerationBlockCommitted {
				return nil
			}
			if effect.Status != GenerationBlockWriting {
				return ErrEffectLedgerConflict
			}
			if onCommit != nil {
				if err := onCommit(tx, *effect); err != nil {
					return err
				}
			}
			effect.Status = GenerationBlockCommitted
			effect.CommittedAt = &now
		case GenerationBlockRetryPending:
			if effect.Status == GenerationBlockPending {
				return nil
			}
			if effect.Status != GenerationBlockWriting {
				return ErrEffectLedgerConflict
			}
			effect.Status = GenerationBlockPending
			effect.StartedAt = nil
			effect.CommittedAt = nil
		default:
			return ErrInvalidConfiguration
		}
		state.UpdatedAt = now
		encoded := encodeEffectLedgerState(state)
		if len(encoded) == 0 {
			return ErrEffectRecoveryUnsafe
		}
		document[effectLedgerResultKey] = encoded
		return nil
	})
}

func (repository *PostgresRepository) ResetPreparedEffectsForReplan(
	ctx context.Context,
	claim Claim,
	expected EffectLedgerState,
	now time.Time,
) error {
	if !isSafeReplanState(claim, expected) || now.IsZero() {
		return ErrInvalidConfiguration
	}
	expectedEncoded := encodeEffectLedgerState(expected)
	if len(expectedEncoded) == 0 {
		return ErrEffectLedgerConflict
	}
	return repository.mutateGenerationJournalTx(ctx, claim, now, func(tx pgx.Tx, document map[string]json.RawMessage) error {
		current, err := decodeEffectLedgerState(document[effectLedgerResultKey])
		if err != nil || !bytes.Equal(encodeEffectLedgerState(current), expectedEncoded) ||
			!isSafeReplanState(claim, current) {
			return ErrEffectLedgerConflict
		}
		// A snapshot ledger's sidecar row goes with it: the route's replacement
		// prepare inserts a new row for the same generation.
		if current.PreparedSnapshot != nil {
			deleted, err := tx.Exec(
				ctx, deletePreparedRouteSnapshotSQL, claim.OrgID, claim.ID, claim.GenerationKey(),
			)
			if err != nil {
				return err
			}
			if deleted.RowsAffected() != 1 {
				return ErrEffectLedgerConflict
			}
		}
		delete(document, effectLedgerResultKey)
		return nil
	})
}

// isSafeReplanState is the union of the two shapes a prepared manifest may be
// discarded from. Both must prove the same thing -- that discarding cannot lose
// or duplicate a durable write -- but they prove it differently, so they are
// separate predicates rather than one relaxed to cover both.
func isSafeReplanState(claim Claim, state EffectLedgerState) bool {
	return isSafeGitHubBlameReplanState(claim, state) ||
		isSafePreparedManifestReplanState(claim, state)
}

// isSafeWorkItemsManifestReplanState admits a github work-items document whose
// destination manifest is superseded, and ONLY while nothing in it has
// committed (CHAOS-4194).
//
// The committed-effect rule is the whole safety argument, and it is the same
// one the blame predicate makes in its own vocabulary: that one names two
// specific destinations and requires the second still pending, which is a
// hand-checked way of saying "no durable write has happened yet". Stated
// generally here because this document's length is exactly what is in question
// -- a predicate that counted effects could not judge a document whose count is
// the anomaly.
//
// Why committed effects are refused rather than tolerated. Every github
// destination is readback-fenced, so a replayed write would inspect before
// writing and a re-run would converge on the ReplacingMergeTree key. It would
// very probably be safe. But "probably safe" is not the standard this ledger
// holds elsewhere: the generation journal is deleted by the replan, so a
// committed effect's record is destroyed along with it, and the evidence that
// it ever landed is gone. Refusing keeps the discard to the case where there is
// nothing to lose -- and a partially committed generation is exactly when a
// human should look.
func isSafeWorkItemsManifestReplanState(claim Claim, state EffectLedgerState) bool {
	if claim.Validate() != nil || state.validate() != nil ||
		claim.Provider != "github" || !isWorkItemFamilyDataset(claim.Dataset) ||
		state.Generation != claim.GenerationKey() || state.Provider != claim.Provider ||
		state.Dataset != claim.Dataset {
		return false
	}
	for _, effect := range state.Effects {
		if effect.Status == GenerationBlockCommitted ||
			effect.Recovery == EffectRecoveryBlocked {
			return false
		}
	}
	return true
}

// isSafePreparedManifestReplanState is the discard check for any route in
// preparedManifestRouteDestinations: a superseded snapshot may be thrown away
// and the route re-run only while nothing in its ledger has committed and
// nothing is recovery-blocked.
func isSafePreparedManifestReplanState(claim Claim, state EffectLedgerState) bool {
	if claim.Provider == "github" && isWorkItemFamilyDataset(claim.Dataset) {
		return isSafeWorkItemsManifestReplanState(claim, state)
	}
	if _, ok := preparedManifestRouteDestinations(claim.Provider, claim.Dataset); !ok ||
		claim.Validate() != nil || state.validate() != nil ||
		state.Generation != claim.GenerationKey() || state.Provider != claim.Provider ||
		state.Dataset != claim.Dataset {
		return false
	}
	for _, effect := range state.Effects {
		if effect.Status == GenerationBlockCommitted || effect.Recovery == EffectRecoveryBlocked {
			return false
		}
	}
	return true
}

func isSafeGitHubBlameReplanState(claim Claim, state EffectLedgerState) bool {
	if claim.Validate() != nil || state.validate() != nil ||
		claim.Provider != "github" || claim.Dataset != "blame" ||
		state.Generation != claim.GenerationKey() || state.Provider != claim.Provider ||
		state.Dataset != claim.Dataset || len(state.Effects) != 2 {
		return false
	}
	progress, blame := state.Effects[0], state.Effects[1]
	if progress.Destination != "github_blame_path_progress" ||
		progress.Recovery != EffectReadbackRequired ||
		(progress.Status != GenerationBlockPending && progress.Status != GenerationBlockWriting) {
		return false
	}
	return blame.Destination == "git_blame" &&
		blame.Recovery == EffectReadbackRequired &&
		blame.Status == GenerationBlockPending
}

func (repository *PostgresRepository) transitionEffect(
	ctx context.Context,
	claim Claim,
	index int,
	digest string,
	now time.Time,
	from GenerationBlockStatus,
	to GenerationBlockStatus,
	onCommit effectFlipHook,
) error {
	if index < 0 || digest == "" || now.IsZero() {
		return ErrInvalidConfiguration
	}
	return repository.mutateGenerationJournalTx(ctx, claim, now, func(tx pgx.Tx, document map[string]json.RawMessage) error {
		state, err := decodeEffectLedgerState(document[effectLedgerResultKey])
		if err != nil || index >= len(state.Effects) ||
			state.Effects[index].ContentDigest != digest {
			return ErrEffectLedgerConflict
		}
		effect := &state.Effects[index]
		if effect.Status == GenerationBlockWriting && from == GenerationBlockPending {
			return ErrEffectRecoveryAmbiguous
		}
		if effect.Status == GenerationBlockCommitted {
			if to == GenerationBlockCommitted {
				return nil
			}
			return ErrEffectLedgerConflict
		}
		if effect.Status != from {
			return ErrEffectLedgerConflict
		}
		now = now.UTC()
		switch to {
		case GenerationBlockWriting:
			effect.StartedAt = &now
		case GenerationBlockCommitted:
			if onCommit != nil {
				if err := onCommit(tx, *effect); err != nil {
					return err
				}
			}
			effect.CommittedAt = &now
		default:
			return ErrInvalidConfiguration
		}
		effect.Status = to
		state.UpdatedAt = now
		encoded := encodeEffectLedgerState(state)
		if len(encoded) == 0 {
			return ErrEffectRecoveryUnsafe
		}
		document[effectLedgerResultKey] = encoded
		return nil
	})
}

const loadEffectLedgerSQL = `
SELECT COALESCE(
  (COALESCE(unit.result::jsonb, '{}'::jsonb) -> 'go_effect_ledger_v1')::text,
  ''
)
FROM public.sync_run_units AS unit
JOIN public.sync_runs AS run
  ON run.id = unit.sync_run_id AND run.org_id = unit.org_id
WHERE unit.id = $1::uuid
  AND unit.status = 'running'
  AND unit.lease_owner = $2
  AND unit.lease_expires_at IS NOT NULL
  AND unit.lease_expires_at > $3
  AND run.status NOT IN ('success', 'partial_failed', 'failed')`

var _ EffectLedger = (*PostgresRepository)(nil)
var _ EffectLedgerReplanner = (*PostgresRepository)(nil)
