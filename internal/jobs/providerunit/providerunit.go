// Package providerunit adapts the authoritative SyncRunUnit lease to the
// generic River runtime. River arguments carry only the unit identifier.
package providerunit

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/providerfamilycontract"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	"github.com/google/uuid"
)

var ErrUnavailable = errors.New("provider unit runtime is unavailable")

// ErrRouteReconciliationRequired reports a unit that reached River for a scope
// the Go capability system does not route. That is a producer-gate fault, not
// a property of the unit, so it must never terminalize the unit.
var ErrRouteReconciliationRequired = errors.New(
	"provider unit route is unavailable for this scope; producer gate and Go descriptor disagree",
)

// RouteReconciliationCategory is the durable, distinguishable failure category
// recorded when a route fault survives every River attempt. It is deliberately
// not "route_disabled": that category meant "this scope is unsupported, drop
// it", while this one means "a producer routed a scope Go does not serve and a
// human must reconcile the gate".
const RouteReconciliationCategory = "route_reconciliation_required"

// RepositoryIdentityCategory records a unit whose repository identity cannot be
// proven identical to the Python derivation. Like RouteReconciliationCategory
// it is durable, distinguishable, and alertable — but it is reached on the
// first attempt because retrying a deterministic fault cannot change it.
const RepositoryIdentityCategory = "repository_identity_ambiguous"

// GitHubFilesInventoryFailureCategory marks an exhausted file-inventory sync;
// unlike a successful empty repository, it says inventory completeness was
// never established.
const GitHubFilesInventoryFailureCategory = "github_files_inventory_failed"

// EffectRecoveryAmbiguousCategory records a unit whose effect recovery cannot
// be reconciled: a readback found a stored row that disagrees with the effect
// being replayed, the effect was marked recovery-blocked, or the committer had
// no readback to consult (effect_committer.go:128,158,163).
//
// Every one of those is decided by state already durably persisted, so a later
// attempt re-reads the same rows and reaches the same verdict. Retrying burns
// the remaining attempts and then buries the real cause under the generic
// provider_unit_exhausted category, which is exactly the outcome that makes a
// wedged effect hard to find.
const EffectRecoveryAmbiguousCategory = "effect_recovery_ambiguous"

// ProviderDatasetUnavailableCategory records an account-level provider
// capability limitation. It is distinct from authentication and exhaustion:
// retrying the same valid credential cannot make the dataset available.
// Aliased from providersync, which also stamps this category onto
// IntegrationDataset (CHAOS-4048) and cannot import this package back
// (providerunit already imports providersync) -- one literal, not two.
const ProviderDatasetUnavailableCategory = providersync.ProviderDatasetUnavailableCategory

// deterministicTerminalCategory maps executor failures that no retry can clear
// onto their own durable category. Anything not listed keeps the ordinary
// bounded-retry path.
//
// This is ADAPTER-INDEPENDENT: it reclassifies ErrEffectRecoveryAmbiguous for
// every route that reaches the shared committer, not only the three derived
// destinations this lane adds. That is intended -- the error means the same
// thing wherever it comes from -- but it does change the recorded category and
// the retry count for existing adapters that previously exhausted instead.
// Categories matching Python's vocabulary in
// src/dev_health_ops/workers/sync_units.py (_PROVIDER_ERROR_PATTERNS and
// _classify_error), so a unit that fails for the same reason in either runtime
// reports the same category.
const (
	// AuthCategory covers 401 and non-rate-limit 403.
	AuthCategory = "auth"
	// NotFoundCategory covers 404.
	NotFoundCategory = "not_found"
	// PaginationIncompleteCategory covers a fail-closed pagination or row-cap
	// refusal -- Python's PaginationException category.
	PaginationIncompleteCategory = "pagination_incomplete"
	// GitHubTestsArtifactOversizedCategory covers a github tests/cicd
	// artifact whose download exceeded the size bound -- deterministic given
	// the artifact's size, so retrying re-downloads and re-rejects the same
	// bytes on every attempt before collapsing into the generic exhausted
	// category (CHAOS-4191, same repeated-refusal waste CHAOS-3871 fixed for
	// pagination). No Python equivalent exists yet; this is a Go-only
	// addition, matching the precedent set by GitHubFilesInventoryFailureCategory
	// and EffectRecoveryAmbiguousCategory above.
	GitHubTestsArtifactOversizedCategory = "github_tests_artifact_oversized"
	// AllArtifactsUnreadableCategory covers a github tests/cicd unit whose
	// every observed artifact failed to read -- a proxy or auth edge
	// answering every artifact request with a 2xx error document. Given the
	// source's current state, every retry re-observes the identical total
	// failure, so it terminalizes on the first attempt instead of burying
	// the specific cause under provider_unit_exhausted (CHAOS-4185). No
	// Python equivalent exists: like GitHubTestsArtifactOversizedCategory,
	// this route is Go-only.
	AllArtifactsUnreadableCategory = "all_artifacts_unreadable"
	// FeatureDisabledCategory covers a unit refused by the execution-time
	// canonical-incident entitlement re-check (Jira incidents and every
	// PagerDuty dataset). Python's FEATURE_DISABLED_ERROR_CATEGORY
	// (sync/canonical_incident_gate.py:24), stamped by _classify_error
	// (workers/sync_units.py:266). Deterministic given the organization's
	// current feature state: the same disabled feature refuses identically on
	// every attempt, so retrying only re-reads the same rows five times before
	// burying the real cause under provider_unit_exhausted (CHAOS-4219).
	FeatureDisabledCategory = "feature_disabled"
	// DuplicateNaturalKeyCategory covers a testops effect batch refused by
	// recordGitHubTestsKey (providersync.ErrDuplicateNaturalKey) for a
	// natural-key collision. Deterministic: a colliding batch is built from
	// the same source bytes on every retry, so it collides identically five
	// times before collapsing into provider_unit_exhausted (CHAOS-4392,
	// prod run 33149651369 for full-chaos/dev-health-ops -- two identically
	// named test cases inside one suite). This is defense-in-depth, not the
	// primary fix: the known within-suite duplicate-test-case-name cause is
	// disambiguated before it ever reaches WriteEffect (github_tests_reports.go,
	// gitlab_tests_route.go), so this category exists to fail fast, once
	// instead of five times, on a collision class nobody has diagnosed yet.
	DuplicateNaturalKeyCategory = "duplicate_natural_key"
	// PreviousReleaseSnapshotCategory covers a prepared snapshot stored by the
	// previous release whose work_item_interactions rows have no
	// interaction_id (CHAOS-8790): an old pod prepared it, died, and a new pod
	// replays it. Deterministic -- the same snapshot is replayed on every
	// attempt -- so the unit fails on the first one under a name that says why.
	// The scope's next run is a new unit with a new snapshot and heals it.
	PreviousReleaseSnapshotCategory = "previous_release_snapshot"
	// ResponseTooLargeCategory covers a provider response above the shared
	// per-object byte cap (providerfoundation.ObjectTooLargeError). The same
	// request returns the same oversized body on every attempt and on every
	// scheduled run, so it terminalizes on the first attempt (CHAOS-8797).
	ResponseTooLargeCategory = "response_too_large"
	// ResultTooLargeCategory covers a unit result above the bounded write
	// contract (providersync.EffectBoundExceededError): the next attempt
	// rebuilds the same oversized batch from the same provider data.
	ResultTooLargeCategory = "result_too_large"
	// EgressRefusedCategory covers a unit whose provider call the dial-time egress guard refused: the stored provider
	// URL resolves to an address that is not public and not in PROVIDER_EGRESS_ALLOW_CIDRS. The same URL is refused on
	// every attempt, so the unit ends on the first one under a name that says why. Go-only: Python never guarded sync time.
	EgressRefusedCategory = "egress_refused"
	// TimeLimitCategory covers an attempt that reached the job time limit. It
	// is terminal for this run: the next scheduled run is the retry, and
	// repeating a full-length attempt five times inside one run only holds a
	// worker slot (CHAOS-8797).
	TimeLimitCategory = "time_limit"
	// TreeWalkLimitCategory covers a GitHub tree walk a ceiling stopped (cycle,
	// depth, directory or entry count) or a directory the provider reports
	// truncated. The tree it would walk again is the same, so the unit ends on
	// the first attempt instead of repeating the walk five times (CHAOS-8829).
	TreeWalkLimitCategory = "tree_walk_limit"
	// CheckpointConflictCategory covers a chunk checkpoint that disagrees with
	// the persisted chunks (route version, chunk count, ordinal, digest, cursor,
	// payload size). The same persisted state gives the same conflict on every
	// attempt, and the scope's next run is a new unit with a new checkpoint.
	CheckpointConflictCategory = "checkpoint_conflict"
	// CheckpointDataErrorCategory covers a chunk payload Postgres refuses
	// (SQLSTATE 22P05, a NUL in a jsonb string). The payload is the same on
	// every attempt, so the unit ends on the first one.
	CheckpointDataErrorCategory = "checkpoint_data_error"
	// UnitWindowInvalidCategory covers a work-items unit whose window is
	// malformed (since after before, a zero time, or over the day bound). The
	// window is part of the unit, so every attempt refuses it the same way.
	UnitWindowInvalidCategory = "unit_window_invalid"
)

// timeLimitReserve is how long before the job deadline the unit's
// own work context ends. The lease expires at the job deadline, and the
// failure write requires an unexpired lease, so a unit that ran to the
// deadline could not record its own failure and ended as "worker lost".
var timeLimitReserve = 30 * time.Second

// failureWriteTimeout bounds the terminal failure write, which runs on a
// context detached from the (possibly expired) work context.
const failureWriteTimeout = 5 * time.Second

// Cause classes that are not terminal categories. The stored cause class is a
// closed vocabulary: a terminal category, one of these, or
// providersync.CauseClassUnclassified. Never error text.
const (
	causeClassBudgetContended = "budget_contended"
	// A database error the chunk store flattened into the checkpoint conflict
	// (providersync.ChunkStoreError): transient, so the retry policy stays.
	causeClassCheckpointStoreError = "checkpoint_store_error"
	// A unit write the database refused for a transient reason (deadlock,
	// serialization failure, lost connection; providersync.ErrStoreTransient)
	// after its bounded in-place retry. Not capped: the registry ceiling holds.
	causeClassStoreTransient = "store_transient"
	// A chunk effect write whose ClickHouse connection dropped on an INSERT
	// call while the work context was live (providersync.SinkConnectionDroppedError;
	// a dropped read inside the write stays unclassified): the effect
	// recovery makes the retry safe. Not capped: the registry ceiling holds.
	causeClassSinkConnectionDropped = "sink_connection_dropped"
	// "provider_" + providerfoundation.ErrorClass for the rest.
	causeClassProviderPrefix = "provider_"
	// The one class a progress refund applies to (CHAOS-14574).
	causeClassProviderTransient = causeClassProviderPrefix + string(providerfoundation.ErrorTransient)
)

var providerErrorClasses = map[providerfoundation.ErrorClass]struct{}{
	providerfoundation.ErrorAuthentication: {}, providerfoundation.ErrorNotFound: {},
	providerfoundation.ErrorConflict: {}, providerfoundation.ErrorRateLimited: {},
	providerfoundation.ErrorTransient: {}, providerfoundation.ErrorCancelled: {},
	providerfoundation.ErrorPermanent: {},
}

// causeClass names the class of the attempt's error from a fixed vocabulary.
// timedOut is true when the job time limit ended the attempt.
func causeClass(err error, timedOut bool) string {
	if timedOut {
		// Work stores the deterministic category when err has one; the class
		// must name the same cause.
		if category, deterministic := deterministicTerminalCategory(err); deterministic {
			return category
		}
		return TimeLimitCategory
	}
	if err == nil {
		return providersync.CauseClassUnclassified
	}
	if category, deterministic := deterministicTerminalCategory(err); deterministic {
		return category
	}
	if errors.Is(err, providerfoundation.ErrBudgetContended) {
		return causeClassBudgetContended
	}
	var storeErr *providersync.ChunkStoreError
	if errors.As(err, &storeErr) {
		return causeClassCheckpointStoreError
	}
	if errors.Is(err, providersync.ErrStoreTransient) {
		return causeClassStoreTransient
	}
	var sinkDropErr *providersync.SinkConnectionDroppedError
	if errors.As(err, &sinkDropErr) {
		return causeClassSinkConnectionDropped
	}
	var bodyRead chunkBodyReadError
	if errors.As(err, &bodyRead) {
		return causeClassProviderTransient
	}
	var providerErr *providerfoundation.ProviderError
	if errors.As(err, &providerErr) && !providerErr.AfterResponse() {
		if _, known := providerErrorClasses[providerErr.Class]; known {
			return causeClassProviderPrefix + string(providerErr.Class)
		}
	}
	return providersync.CauseClassUnclassified
}

// Per-class try caps for the ordinary retry arm. The registry max_attempts (5)
// stays the ceiling; a capped class ends earlier under its stored cause class.
// Python used one try for every class (the next scheduled run was the retry).
const (
	// permanentMaxAttempts: the provider refused the same request for good.
	permanentMaxAttempts = 1
	// conflictMaxAttempts: a 409 is usually a race with another writer; one retry covers it.
	conflictMaxAttempts = 2
	// unclassifiedMaxAttempts: an unknown error may be a short blip; one retry covers it, five hold the org's capacity.
	unclassifiedMaxAttempts = 2
)

// retryMaxAttempts is the try cap for the class of err, or 0 for no cap
// (transient, cancelled and the rest keep the registry ceiling).
func retryMaxAttempts(err error) int {
	switch causeClass(err, false) {
	case causeClassProviderPrefix + string(providerfoundation.ErrorPermanent):
		return permanentMaxAttempts
	case causeClassProviderPrefix + string(providerfoundation.ErrorConflict):
		return conflictMaxAttempts
	case providersync.CauseClassUnclassified:
		return unclassifiedMaxAttempts
	}
	return 0
}

func deterministicTerminalCategory(err error) (string, bool) {
	if providerfoundation.IsEgressRefused(err) {
		return EgressRefusedCategory, true
	}
	if errors.Is(err, providersync.ErrProviderDatasetUnavailable) {
		return ProviderDatasetUnavailableCategory, true
	}
	var tooLarge *providerfoundation.ObjectTooLargeError
	if errors.As(err, &tooLarge) {
		return ResponseTooLargeCategory, true
	}
	var boundExceeded *providersync.EffectBoundExceededError
	if errors.As(err, &boundExceeded) {
		return ResultTooLargeCategory, true
	}
	var walkLimit *providersync.GitHubTreeWalkLimitError
	if errors.As(err, &walkLimit) {
		if walkLimit.Limit == providersync.GitHubTreeWalkLimitTime {
			return TimeLimitCategory, true
		}
		return TreeWalkLimitCategory, true
	}
	if providersync.IsChunkStoreDataError(err) {
		return CheckpointDataErrorCategory, true
	}
	var storeErr *providersync.ChunkStoreError
	if errors.Is(err, providersync.ErrChunkCheckpointConflict) && !errors.As(err, &storeErr) {
		return CheckpointConflictCategory, true
	}
	if errors.Is(err, providersync.ErrGitHubFilesSubtreeTruncated) ||
		errors.Is(err, providersync.ErrGitHubBlameFileListTooLarge) {
		return TreeWalkLimitCategory, true
	}
	// A fail-closed pagination or row-cap refusal is deterministic given the
	// provider's current state: a repo with more in-window rows than the cap
	// returns the same refusal on every attempt. Retrying it re-fetched up to
	// 100 list pages and 10k detail GETs on each of 5 attempts, then again on
	// every scheduled tick, and finally reported the generic exhaustion
	// category. The refusal itself is correct; the repetition is not
	// (CHAOS-3871).
	if errors.Is(err, providersync.ErrPaginationCapExceeded) {
		return PaginationIncompleteCategory, true
	}
	if errors.Is(err, providersync.ErrGitHubTestsArtifactOversized) {
		return GitHubTestsArtifactOversizedCategory, true
	}
	if errors.Is(err, providersync.ErrDuplicateNaturalKey) {
		return DuplicateNaturalKeyCategory, true
	}
	if errors.Is(err, providersync.ErrGitHubTestsAllArtifactsUnreadable) {
		return AllArtifactsUnreadableCategory, true
	}
	if errors.Is(err, providersync.ErrIncidentEntitlementDisabled) {
		return FeatureDisabledCategory, true
	}
	// Authentication and not-found are already non-retryable at the HTTP layer
	// (providerfoundation.ProviderError.Retryable), so the unit handler was
	// spending four more full executions against a dead credential or a
	// deleted repository before collapsing the precise cause into
	// provider_unit_exhausted. Python fails these once, with the category.
	var providerErr *providerfoundation.ProviderError
	if errors.As(err, &providerErr) {
		switch providerErr.Class {
		case providerfoundation.ErrorAuthentication:
			return AuthCategory, true
		case providerfoundation.ErrorNotFound:
			return NotFoundCategory, true
		}
	}
	if errors.Is(err, providersync.ErrRepositoryIdentityAmbiguous) {
		return RepositoryIdentityCategory, true
	}
	if errors.Is(err, providersync.ErrEffectRecoveryAmbiguous) {
		return EffectRecoveryAmbiguousCategory, true
	}
	if errors.Is(err, providersync.ErrPreviousReleaseSnapshot) {
		return PreviousReleaseSnapshotCategory, true
	}
	if errors.Is(err, providersync.ErrInvalidUnitWindow) {
		return UnitWindowInvalidCategory, true
	}
	return "", false
}

// safeCause builds the STATIC, non-secret cause text attached to every failure
// return in Work and reconcileRouteFault.
//
// Why this exists at all: before it, `rg WithSafeCause internal/jobs/providerunit
// internal/providersync` found nothing. Every durable trace of a provider-unit
// failure was River's synthesized "dev-health job failed [retryable]"
// (internal/jobruntime/errors.go safeError) with an empty trace. Sync run
// 115e6246 burned all five attempts for 17 units inside a 77-second window and
// left five identical copies of that string on each; the cause of the largest
// sync incident of the day is now permanently unrecoverable, and five minutes
// of logging would have made it self-explanatory.
//
// Why jobruntime.WithSafeCause could not simply be used: it promotes the
// error's OWN message, and providerfoundation.ProviderError.Error() embeds the
// request path (providerfoundation/types.go). That is exactly the kind of
// request-derived content the runtime has no way to vet, which WithSafeCause's own doc
// forbids. So the cause is CONSTRUCTED here from fields that are provably
// static or numeric, and jobruntime.WithSafeCauseText carries it instead.
//
// EVERY field below is either a compile-time literal or a bounded identifier:
//
//   - category: one of the const literals at the top of this file, or
//     "provider_unit_exhausted"/"route_reconciliation_required".
//   - provider / dataset: registry keys from providersync.Descriptor, not user
//     input.
//   - class / status: providerfoundation.ErrorClass (a fixed enum) and an HTTP
//     status integer. Deliberately NOT Route or Body.
//   - attempt / max_attempts: integers from the River job row.
//
// The unit id is deliberately absent: it is already on every lifecycle log line
// this handler emits (logLifecycle), and the adapter's own WARN carries job_id
// and attempt, so repeating it here would add an organization-linkable
// identifier to a string for no diagnostic gain.
func safeCause(
	category string,
	claim providersync.Claim,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	err error,
) string {
	cause := fmt.Sprintf("category=%s provider=%s dataset=%s",
		category, claim.Provider, claim.Dataset)
	if execution != nil {
		cause += fmt.Sprintf(" attempt=%d/%d", execution.Attempt, execution.Definition.MaxAttempts)
	}
	// The provider's own classification, when there is one. This is the half
	// that makes a 4xx tell apart from a 5xx tell apart from a connection
	// refused, which on the 115e6246 shape is the entire question.
	var providerErr *providerfoundation.ProviderError
	if errors.As(err, &providerErr) && providerErr.AfterResponse() {
		cause += fmt.Sprintf(" response_failure=%s", providerErr.Reason)
	} else if providerErr != nil {
		cause += fmt.Sprintf(" provider_error_class=%s", providerErr.Class)
		if providerErr.StatusCode != 0 {
			cause += fmt.Sprintf(" provider_status=%d", providerErr.StatusCode)
		}
	}
	var storeTransient *providersync.StoreTransientError
	if errors.As(err, &storeTransient) {
		cause += fmt.Sprintf(" store_write=%s store_step=%s sqlstate=%s",
			storeTransient.Write, storeTransient.Step, storeTransient.SQLState)
	}
	return cause
}

// exhaustedRetryCause names the class of a failure that is NOT terminal yet, so
// the retry ladder itself becomes readable. A restore window looks exactly like
// a provider outage in the durable row without it -- which is precisely what
// made 115e6246 undiagnosable after the fact.
const (
	retryCauseUnitNotClaimable = "unit_not_claimable"
	retryCauseClaimFailed      = "claim_failed"
	retryCauseReleaseFailed    = "release_for_retry_failed"
	retryCauseFailWriteFailed  = "terminal_write_failed"
	// The completion or failure write was refused transiently after its
	// in-place retry; the unit is released so it does not hold its slot.
	retryCauseCompleteWriteTransient = "complete_write_transient"
	retryCauseFailWriteTransient     = "terminal_write_transient"
	retryCauseExecution              = "execution_failed"
	// The DEFERRAL persistence paths (codex r2, P2). These are the arms where
	// the work itself did not fail -- a chunk continuation, a provider rate
	// limit, a shared-budget collision -- and only the write that RECORDS the
	// deferral did. Left unwrapped they were the worst case of all: the
	// durable trace says "dev-health job failed [retryable]" while the actual
	// fault is a database write on a healthy unit's happy path, so an operator
	// reading it looks at the provider instead of the store.
	retryCauseChunkDeferUnsupported  = "chunk_continuation_unsupported_repository"
	retryCauseChunkDeferFailed       = "chunk_continuation_defer_failed"
	retryCauseRateLimitEpisodeFailed = "rate_limit_episode_read_failed"
	retryCauseRateLimitDeferFailed   = "rate_limit_defer_failed"
	retryCauseBudgetDeferFailed      = "budget_contention_defer_failed"
)

func exhaustedFailureCategory(claim providersync.Claim) string {
	if claim.Provider == "github" && claim.Dataset == "files" {
		return GitHubFilesInventoryFailureCategory
	}
	return "provider_unit_exhausted"
}

// RouteFault describes a producer/consumer capability disagreement for
// alerting. It carries no credentials, URLs, or provider payloads.
type RouteFault struct {
	Provider          string
	Dataset           string
	DescriptorPresent bool
	RouteReady        bool
	Plannable         bool
	Attempt           int
	MaxAttempts       int
	// Released reports whether the claim was handed back to dispatching. When
	// false the unit is still leased and will recover through lease expiry, or
	// has been recorded as reconciliation-required.
	Released bool
	// Terminal reports that River has no attempt left, so the unit was moved to
	// the durable reconciliation-required state instead of being released.
	Terminal bool
}

type ExecutorFactory func(
	*providersync.LeaseSession,
) (providersync.CompleteRouteExecutor, error)

type UnitRepository interface {
	providersync.LeaseRepository
	Complete(
		context.Context,
		providersync.Claim,
		map[string]any,
		*time.Time,
		time.Time,
		time.Time,
	) error
	ReleaseForRetry(context.Context, providersync.Claim, time.Time) error
	DeferForBudgetContention(context.Context, providersync.Claim, time.Time, time.Time) (int, error)
	Fail(
		context.Context,
		providersync.Claim,
		string,
		time.Time,
		time.Time,
	) error
}

// RateLimitCategory is the terminal category for a unit whose rate-limit
// deferral episode is spent. Python fails with a rate-limit category rather
// than a generic exhaustion, so an operator can tell "the provider kept
// throttling us for two hours" from "this unit is broken".
const RateLimitCategory = "rate_limit"

// RateLimitDeferralRepository is optional so existing repository test doubles
// and older rolling binaries stay source-compatible, exactly like
// ChunkContinuationRepository. Production's PostgresRepository implements it.
type RateLimitDeferralRepository interface {
	RateLimitEpisode(context.Context, providersync.Claim) (providersync.RateLimitEpisode, error)
	DeferForRateLimit(context.Context, providersync.Claim, time.Time, time.Time, providersync.RateLimitObservation, providersync.RateLimitEpisodeStep) error
}

// ChunkContinuationRepository is optional so legacy repository test doubles
// and older rolling binaries remain source-compatible. Production's
// PostgresRepository implements it for the opt-in chunk route.
type ChunkContinuationRepository interface {
	DeferChunkContinuation(context.Context, providersync.Claim, time.Time, time.Time) error
}

// ChunkProgressRefundRepository is optional for the same reason. Production's
// PostgresRepository implements it with the chunk continuation's statement.
type ChunkProgressRefundRepository interface {
	RefundChunkProgress(context.Context, providersync.Claim, int, time.Time, time.Time) (bool, error)
}

type Handler struct {
	Repository    UnitRepository
	BuildExecutor ExecutorFactory
	LeaseDuration time.Duration
	Heartbeat     time.Duration
	Now           func() time.Time
	// OnRouteFault receives producer/consumer capability disagreements so a
	// binary can alert on them. A nil hook keeps the fail-safe behavior; it
	// never converts the fault into success.
	OnRouteFault func(RouteFault)
	// LeaseMetrics observes worker_sync_lease_expired_total. It is called only
	// for a claim whose Repository.Claim reported Recovered — i.e. this
	// attempt itself is River's recovery of a unit whose previous owner's
	// lease had expired — at the point this handler durably resolves that
	// attempt to retrying (ReleaseForRetry) or failed (Fail). A nil value
	// keeps behavior unchanged.
	LeaseMetrics jobruntime.SyncLeaseObserver
	// ProviderMetrics is the process-wide provider counter registry (the same
	// instance BuildExecutor hands each claim's HTTP client). It is used here
	// for exactly one signal: a unit terminalized while it already held
	// committed rows. A nil value keeps behavior unchanged.
	ProviderMetrics *providerfoundation.Metrics
}

// observeTerminalWithCommittedRows reports a unit that WAS terminalized while
// durable rows for it already exist. Call it only after the durable transition
// succeeded: an unrecorded failure leaves the unit retryable, and a counter
// that fired anyway would report destruction that never happened.
//
// This is the alarm CHAOS-4130 lacked. A page-budget refusal cancelled units
// holding ~9,500 committed rows, deleted their checkpoints, and let the run
// re-plan the same window from page one -- a 17-minute, ~970-API-call cycle
// that repeated for days while every individual signal looked ordinary. No
// healthy route destroys a unit that has already paid for durable rows, so the
// combination is the whole signal; neither half alerts on its own.
func (handler *Handler) observeTerminalWithCommittedRows(
	claim providersync.Claim,
	result providersync.CompleteRouteExecutionResult,
	category string,
	cause error,
) {
	if handler == nil {
		return
	}
	rows := result.CommittedRows
	if written := int64(result.Effects.Written); written > rows {
		rows = written
	}
	if rows <= 0 {
		return
	}
	handler.ProviderMetrics.RecordUnitTerminalWithRows(claim.Provider, claim.Dataset)
	slog.Warn(
		"provider unit terminalized while holding committed rows",
		"provider", claim.Provider, "dataset", claim.Dataset, "unit", claim.ID,
		"category", category, "committed_rows", rows, "error", cause,
	)
}

// observeAllArtifactsUnreadable reports a github tests/cicd unit that failed
// because every observed artifact was unreadable. Call it only AFTER the
// durable Fail transition succeeded, for the identical reason
// observeTerminalWithCommittedRows is: if Repository.Fail itself errors, this
// attempt stays retryable (jobruntime.Retryable(failErr) above), and a LATER
// attempt walks the route again -- which would re-detect the same condition
// and, if the metric fired here unconditionally, count one logical unit
// failure more than once (CHAOS-4185 codex round 1). Recording it only on the
// attempt whose Fail durably succeeded caps it at exactly one increment per
// unit, matching RecordUnitTerminalWithRows's contract above.
func (handler *Handler) observeAllArtifactsUnreadable(claim providersync.Claim, category string) {
	if handler == nil || category != AllArtifactsUnreadableCategory {
		return
	}
	handler.ProviderMetrics.RecordAllArtifactsUnreadable(claim.Provider, claim.Dataset)
}

// observeDuplicateNaturalKeyCollision reports one cicd/tests effect batch
// recordGitHubTestsKey rejected outright with ErrDuplicateNaturalKey
// (CHAOS-4557), labeled by the destination table so the counter distinguishes
// test_case_results from ci_job_runs etc. rather than collapsing every
// collision into one series. Call it only AFTER the durable Fail transition
// succeeds, for the identical over-counting reason
// observeAllArtifactsUnreadable documents: a retried attempt that re-detects
// the same condition must not increment this again.
func (handler *Handler) observeDuplicateNaturalKeyCollision(claim providersync.Claim, category string, cause error) {
	if handler == nil || category != DuplicateNaturalKeyCategory {
		return
	}
	table, _, ok := providersync.DuplicateNaturalKeyDetailFrom(cause)
	if !ok {
		return
	}
	handler.ProviderMetrics.RecordDuplicateNaturalKeyCollision(claim.Provider, claim.Dataset, table)
}

// DuplicateKeyDetailRepository is optional so existing repository test
// doubles and older rolling binaries remain source-compatible, exactly like
// ChunkContinuationRepository and RateLimitDeferralRepository above.
// Production's PostgresRepository implements it (CHAOS-4557): it persists the
// colliding destination table and natural-key fields alongside the bare
// category, so a duplicate_natural_key termination survives a worker restart
// in Postgres rather than living only in the stdout log line
// lifecycleErrorDetail already carries (which does not survive one).
type DuplicateKeyDetailRepository interface {
	FailWithDuplicateKeyDetail(
		ctx context.Context, claim providersync.Claim, category string,
		table string, fields []providersync.DuplicateNaturalKeyField,
		startedAt, completedAt time.Time,
	) error
}

// CauseClassRepository is optional so existing repository test doubles and
// older rolling binaries remain source-compatible, exactly like
// DuplicateKeyDetailRepository. Production's PostgresRepository implements it:
// the cause class is stored beside the category as result.cause_class.
type CauseClassRepository interface {
	FailWithCauseClass(
		ctx context.Context, claim providersync.Claim, category string, causeClass string,
		detail *providersync.CauseDetail, startedAt, completedAt time.Time,
	) error
}

// causeDetail returns the bounded counts of a size refusal, or nil.
func causeDetail(err error) *providersync.CauseDetail {
	var walkLimit *providersync.GitHubTreeWalkLimitError
	if errors.As(err, &walkLimit) {
		return &providersync.CauseDetail{Limit: walkLimit.Limit, Rows: walkLimit.Value}
	}
	var bound *providerfoundation.EffectBoundError
	if !errors.As(err, &bound) {
		return nil
	}
	return &providersync.CauseDetail{
		Limit: bound.Limit, Table: bound.Table, Rows: bound.Rows, Bytes: bound.Bytes,
	}
}

// failWithClass persists a failure category together with its cause class,
// falling back to the plain Fail for a repository that cannot store one.
func (handler *Handler) failWithClass(
	ctx context.Context, claim providersync.Claim, category, class string,
	detail *providersync.CauseDetail, startedAt, completedAt time.Time,
) error {
	if repository, supported := handler.Repository.(CauseClassRepository); supported {
		return repository.FailWithCauseClass(ctx, claim, category, class, detail, startedAt, completedAt)
	}
	return handler.Repository.Fail(ctx, claim, category, startedAt, completedAt)
}

// logTerminalFailure writes the one WARN per terminal failure. Closed labels
// and counts only: no error text, path, body or provider-supplied name.
func logTerminalFailure(
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim, category, class string, detail *providersync.CauseDetail,
) {
	attributes := []any{
		"provider", claim.Provider, "dataset", claim.Dataset,
		"category", category, "cause_class", class,
	}
	if detail != nil {
		attributes = append(attributes, "limit", detail.Limit, "table", detail.Table,
			"rows", detail.Rows, "bytes", detail.Bytes)
	}
	if execution != nil {
		attributes = append(attributes,
			"attempt", execution.Attempt, "max_attempts", execution.Definition.MaxAttempts)
	}
	slog.Warn("provider unit failed terminally", attributes...)
}

// workContext ends the unit's own work timeLimitReserve before the
// job deadline so the failure write still holds an unexpired lease. A deadline
// too close for a reserve is left unchanged.
func workContext(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	// The context deadline runs on the wall clock, not on the injectable
	// handler clock, so the remaining time is measured on the wall clock too.
	if deadline.IsZero() || time.Until(deadline) <= 2*timeLimitReserve {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, deadline.Add(-timeLimitReserve))
}

// failTerminal persists a unit's terminal category, and -- when err carries a
// structured duplicate-natural-key detail and the repository supports it --
// the colliding table and key fields too. Falls back to the plain Fail for
// every other category, and for a duplicate-key error against a repository
// (or test double) that does not implement DuplicateKeyDetailRepository, so
// this is purely additive: no existing caller's behavior changes.
func (handler *Handler) failTerminal(
	ctx context.Context, claim providersync.Claim, category, class string, err error,
	startedAt, completedAt time.Time,
) error {
	// Detached from the work context, which may already be past its deadline,
	// and bounded so a stuck write cannot hold the worker.
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureWriteTimeout)
	defer cancel()
	if table, fields, ok := providersync.DuplicateNaturalKeyDetailFrom(err); ok {
		if repository, supported := handler.Repository.(DuplicateKeyDetailRepository); supported {
			return repository.FailWithDuplicateKeyDetail(
				writeCtx, claim, category, table, fields, startedAt, completedAt,
			)
		}
	}
	return handler.failWithClass(writeCtx, claim, category, class, causeDetail(err), startedAt, completedAt)
}

// observeCicdPartialSuccess reports a github cicd/tests unit that advanced
// its watermark despite carrying non-empty incomplete evidence (CHAOS-4394).
// Call it only from the branch where Repository.Complete has ALREADY
// returned nil, for the identical reason observeTerminalWithCommittedRows and
// observeAllArtifactsUnreadable are: a metric fired before the durable
// transition commits would over-count a unit that fails to complete and gets
// recollected later (codex review round 1, P2). watermark is the SAME value
// just passed to Repository.Complete, and payload is the SAME map just
// persisted -- reading them here, after the commit, rather than re-deriving
// them, is what keeps this in sync with what was actually written.
//
// repo is deliberately logged, not passed to the counter -- see
// RecordCicdPartialSuccess's doc comment on why it stays off the Prometheus
// label.
//
// payload["incomplete"] is decoded via providersync.DecodeGitHubTestsIncomplete,
// NOT a direct type assertion (codex review round 2, P1): the real
// production caller reaches this branch through
// loadChunkedFinalResult -> PostgresRepository.LoadPreparedChunk, which
// reloads the final chunk's Result through a JSONB sidecar, so "incomplete"
// arrives here as the generic []any/map[string]any shape every time, never
// the live typed slice. A bare assertion would silently no-op this whole
// counter in production while every unit test using the live typed slice
// kept passing.
func (handler *Handler) observeCicdPartialSuccess(
	claim providersync.Claim, watermark *time.Time, payload map[string]any,
) {
	if handler == nil || watermark == nil ||
		claim.Provider != "github" || (claim.Dataset != "cicd" && claim.Dataset != "tests") {
		return
	}
	incomplete, ok := providersync.DecodeGitHubTestsIncomplete(payload["incomplete"])
	if !ok || len(incomplete) == 0 {
		return
	}
	reason := providersync.GitHubTestsCicdPartialSuccessReason(incomplete)
	repo, _ := payload["repo"].(string)
	handler.ProviderMetrics.RecordCicdPartialSuccess(reason)
	// Per-cause overflow metric (codex review gate round 5, P3):
	// RecordCicdPartialSuccess above names only ONE dominant reason for the
	// whole unit, indistinguishable from a single skip of that cause -- a
	// unit whose bounded sample overflowed for a cause gets its own signal
	// here, per overflowed cause, sorted for deterministic ordering.
	if causeOverflow, ok := providersync.DecodeGitHubTestsSkippedArtifactCauseOverflow(
		payload["skipped_artifact_cause_overflow"],
	); ok {
		overflowedCauses := make([]string, 0, len(causeOverflow))
		for cause, overflowed := range causeOverflow {
			if overflowed {
				overflowedCauses = append(overflowedCauses, cause)
			}
		}
		sort.Strings(overflowedCauses)
		for _, cause := range overflowedCauses {
			handler.ProviderMetrics.RecordSkippedArtifactCauseOverflow(claim.Provider, claim.Dataset, cause)
		}
	}
	slog.Info(
		"cicd/tests unit advanced its watermark with a durable, recorded gap",
		"provider", claim.Provider, "dataset", claim.Dataset, "unit", claim.ID,
		"repository", repo, "reason", reason,
	)
}

// observeGitHubTestsExpiredArtifacts counts the expired report artifacts a github cicd/tests unit committed
// (dev_health_provider_artifact_skipped_total{reason="artifact_expired"}, CHAOS-13980). Call it only after Repository.Complete
// returned nil: the route does not count them itself, because it runs once per attempt and a failed attempt that is recollected
// would charge the same artifact again. The count is the committed report_member/artifact_expired observation.
func (handler *Handler) observeGitHubTestsExpiredArtifacts(claim providersync.Claim, payload map[string]any) {
	if handler == nil || claim.Provider != "github" || (claim.Dataset != "cicd" && claim.Dataset != "tests") {
		return
	}
	incomplete, ok := providersync.DecodeGitHubTestsIncomplete(payload["incomplete"])
	if !ok {
		return
	}
	for _, observation := range incomplete {
		if observation.Component != "report_member" || observation.Cause != "artifact_expired" {
			continue
		}
		for count := 0; count < observation.Count; count++ {
			handler.ProviderMetrics.RecordArtifactRead(claim.Provider, claim.Dataset)
			handler.ProviderMetrics.RecordArtifactSkipped(claim.Provider, claim.Dataset, observation.Cause)
		}
	}
}

// logLifecycle records the safe, authoritative identity of one provider-unit
// attempt. River arguments deliberately carry only the unit ID, so provider,
// dataset, mode, and run identity become available only after Claim. Keep this
// record out of generic queue metrics: provider/dataset would make that scrape
// surface unbounded as the configured provider matrix grows.
func (handler *Handler) logLifecycle(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	event string,
	result string,
	err error,
) {
	handler.logLifecycleWith(ctx, execution, claim, event, result, err)
}

// logLifecycleWith is logLifecycle plus extra structured attributes. A
// deferral line uses it to carry the closed reason, how many times this unit
// has been deferred for that reason and the delay (CHAOS-7434).
func (handler *Handler) logLifecycleWith(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	event string,
	result string,
	err error,
	extra ...any,
) {
	if execution == nil {
		return
	}
	logger := execution.Logger
	if logger == nil {
		logger = slog.Default()
	}
	attributes := []any{
		"provider", claim.Provider,
		"dataset", claim.Dataset,
		"mode", claim.Mode,
		"kind", execution.Definition.Kind,
		"queue", execution.Definition.Queue,
		"job_id", execution.JobID,
		"attempt", execution.Attempt,
		"sync_run_id", claim.SyncRunID,
		"sync_unit_id", claim.ID,
	}
	if result != "" {
		attributes = append(attributes, "result", result)
	}
	if detail := lifecycleErrorDetail(err); detail != "" {
		attributes = append(attributes, "error_detail", detail)
	}
	attributes = append(attributes, extra...)
	logger.InfoContext(ctx, event, attributes...)
}

// logChunkAttempt says why a chunked attempt stopped and how much it did
// (CHAOS-7692): chunks committed, wall time, and the bound that ended it. A
// unit that needs hundreds of attempts is otherwise visible only as River
// snoozes, and nothing told the bounds apart. Counts, milliseconds and a closed
// reason vocabulary only: no cursor, row or payload content.
// logRateLimitEpisodeRestart is the one line of an episode restart: the unit,
// the counters it had, and the checkpoint marks that proved progress.
func logRateLimitEpisodeRestart(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	episode providersync.RateLimitEpisode,
) {
	if execution == nil || episode.Mark == nil || episode.Checkpoint == nil {
		return
	}
	logger := execution.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.InfoContext(ctx, "sync_provider_unit_rate_limit_episode_restarted",
		"provider", claim.Provider,
		"dataset", claim.Dataset,
		"job_id", execution.JobID,
		"attempt", execution.Attempt,
		"sync_run_id", claim.SyncRunID,
		"sync_unit_id", claim.ID,
		"prior_deferrals", episode.Deferrals,
		"old_prepared_chunks", episode.Mark.PreparedChunks,
		"old_next_ordinal", episode.Mark.NextOrdinal,
		"new_prepared_chunks", episode.Checkpoint.PreparedChunks,
		"new_next_ordinal", episode.Checkpoint.NextOrdinal,
	)
}

func (handler *Handler) logChunkAttempt(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	err error,
	delay time.Duration,
) {
	if execution == nil {
		return
	}
	var continuation providersync.ChunkContinuationError
	if !errors.As(err, &continuation) {
		return
	}
	logger := execution.Logger
	if logger == nil {
		logger = slog.Default()
	}
	reason := continuation.Reason
	if reason == "" {
		reason = "unspecified"
	}
	logger.InfoContext(ctx, "sync_provider_unit_chunk_attempt",
		"provider", claim.Provider,
		"dataset", claim.Dataset,
		"job_id", execution.JobID,
		"attempt", execution.Attempt,
		"sync_run_id", claim.SyncRunID,
		"sync_unit_id", claim.ID,
		"stop_reason", reason,
		"chunks_committed", continuation.Chunks,
		"elapsed_ms", continuation.Elapsed.Milliseconds(),
		"continue_in_ms", delay.Milliseconds(),
	)
}

func lifecycleErrorDetail(err error) string {
	if err == nil {
		return ""
	}
	detail := logging.RedactText(err.Error())
	if detail == "" {
		return ""
	}
	return detail
}

func (handler *Handler) observeRouteFault(fault RouteFault) {
	if handler == nil || handler.OnRouteFault == nil {
		return
	}
	handler.OnRouteFault(fault)
}

// observeLeaseRecovery records the durable resolution of a claim that itself
// recovered an expired lease. It is a no-op for an ordinary (non-recovered)
// claim, since ObserveSyncLeaseExpired's contract is specifically about
// expired-lease recovery, not every retry or failure.
func (handler *Handler) observeLeaseRecovery(claim providersync.Claim, result jobruntime.SyncLeaseResult) {
	if handler == nil || handler.LeaseMetrics == nil || !claim.Recovered {
		return
	}
	_ = handler.LeaseMetrics.ObserveSyncLeaseExpired(
		jobruntime.SyncLeaseLabels{Provider: claim.Provider, DatasetFamily: claim.Dataset},
		result,
	)
}

func (handler *Handler) now() time.Time {
	if handler.Now != nil {
		return handler.Now().UTC()
	}
	return time.Now().UTC()
}

// reconcileRouteFault preserves a claimed unit for the producer/reconciler
// when either route enablement or the activated GitHub work-item family shape
// is invalid. The latter carries ErrInvalidConfiguration as its cause while
// retaining the existing durable route-reconciliation lifecycle: a malformed
// persisted unit is real work that must be repaired, not silently dropped.
func (handler *Handler) reconcileRouteFault(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	descriptor providersync.CompleteRouteDescriptor,
	descriptorPresent bool,
	startedAt time.Time,
	configurationErr error,
) error {
	// TRD non-negotiable #3: a provider unit delivered to River must never
	// terminalize as route_disabled. A unit only reaches here when the Python
	// producer gate routed a scope the Go descriptor does not serve, or a
	// persisted GitHub family claim is malformed. The sync data is real and the
	// gate or stored claim needs reconciliation. Terminalizing it as
	// route_disabled would silently discard that scope's data for the whole run.
	fault := RouteFault{
		Provider: claim.Provider, Dataset: claim.Dataset,
		DescriptorPresent: descriptorPresent, RouteReady: descriptor.RouteReady,
		Plannable:   descriptor.Plannable,
		Attempt:     execution.Attempt,
		MaxAttempts: execution.Definition.MaxAttempts,
	}
	// Releasing on the terminal attempt would strand the unit: River discards
	// the job after the last attempt, leaving the unit `dispatching` with no
	// live consumer, and the producer outbox dedupe row makes a stale
	// redispatch report "queued" without enqueueing anything. Record an explicit
	// durable reconciliation-required state instead — terminal and alertable,
	// but never the silent route_disabled drop.
	if execution.Attempt >= execution.Definition.MaxAttempts {
		fault.Terminal = true
		handler.observeRouteFault(fault)
		if failErr := handler.Repository.Fail(
			context.WithoutCancel(ctx), claim, RouteReconciliationCategory,
			startedAt, handler.now(),
		); failErr != nil {
			return handler.failWriteFailed(ctx, execution, claim, failErr)
		}
		handler.observeLeaseRecovery(claim, jobruntime.SyncLeaseResultFailed)
		handler.logLifecycle(ctx, execution, claim, "sync_provider_unit_finished", "failed", configurationErr)
		// ErrRouteReconciliationRequired's own message is a compile-time
		// literal and ValidateClaim's messages name a field and its rule, never
		// a value, so plain WithSafeCause is correct here -- this is the one
		// failure path in this file whose error text is vettable as-is.
		return jobruntime.Retryable(jobruntime.WithSafeCause(routeReconciliationError(configurationErr)))
	}
	releaseErr := handler.Repository.ReleaseForRetry(
		context.WithoutCancel(ctx), claim, handler.now(),
	)
	fault.Released = releaseErr == nil
	handler.observeRouteFault(fault)
	if releaseErr != nil {
		return jobruntime.Retryable(jobruntime.WithSafeCauseText(releaseErr,
			safeCause(retryCauseReleaseFailed, claim, execution, releaseErr)))
	}
	handler.observeLeaseRecovery(claim, jobruntime.SyncLeaseResultRetrying)
	handler.logLifecycle(ctx, execution, claim, "sync_provider_unit_finished", "retrying", configurationErr)
	return jobruntime.Retryable(jobruntime.WithSafeCause(routeReconciliationError(configurationErr)))
}

// failWriteFailed answers a refused durable Fail. A transient refusal releases
// the unit (releaseAfterStoreTransient); any other refusal stays retryable
// with the unit untouched, so a later attempt can record the outcome.
func (handler *Handler) failWriteFailed(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	failErr error,
) error {
	if errors.Is(failErr, providersync.ErrStoreTransient) {
		return handler.releaseAfterStoreTransient(ctx, execution, claim, failErr, retryCauseFailWriteTransient)
	}
	return jobruntime.Retryable(jobruntime.WithSafeCauseText(failErr,
		safeCause(retryCauseFailWriteFailed, claim, execution, failErr)))
}

// releaseAfterStoreTransient ends an attempt whose Complete or Fail write the
// database refused transiently after the repository's in-place retry. A unit
// left running holds its bucket slot until its lease expires, so a non-final
// attempt releases it for the same job's next attempt. The final attempt does
// not: River discards the job after it, and a released unit with no consumer
// would be stranded dispatching; lease repair recovers the running unit.
func (handler *Handler) releaseAfterStoreTransient(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	writeErr error,
	cause string,
) error {
	if execution.Attempt < execution.Definition.MaxAttempts {
		if releaseErr := handler.Repository.ReleaseForRetry(
			context.WithoutCancel(ctx), claim, handler.now(),
		); releaseErr != nil {
			// The refused write stays the cause (class store_transient, registry
			// ceiling); the failed release is only logged next to it.
			releaseCause := safeCause(retryCauseReleaseFailed, claim, execution, releaseErr)
			slog.WarnContext(ctx, "provider unit release after a transient write failed",
				"provider", claim.Provider, "dataset", claim.Dataset,
				"write_cause", cause, "release_cause", releaseCause)
		} else {
			handler.observeLeaseRecovery(claim, jobruntime.SyncLeaseResultRetrying)
		}
	}
	handler.logLifecycle(ctx, execution, claim, "sync_provider_unit_finished", "retrying", writeErr)
	return jobruntime.Retryable(jobruntime.WithSafeCauseText(writeErr,
		safeCause(cause, claim, execution, writeErr)))
}

func routeReconciliationError(configurationErr error) error {
	if configurationErr == nil {
		return ErrRouteReconciliationRequired
	}
	return fmt.Errorf("%w: %w", ErrRouteReconciliationRequired, configurationErr)
}

func validateProviderFamilyExecutionClaim(claim providersync.Claim) error {
	policy, family := providerfamilycontract.PolicyFor(claim.Provider, claim.Dataset)
	if !family || policy.Mode == providerfamilycontract.Independent {
		return nil
	}
	// CHAOS-4054: an atomic family has exactly one canonical claim shape, and
	// capability is always on. The exactness of the claim was previously gated
	// on each provider's route switch, which meant a malformed persisted claim
	// was admitted purely because a deployment had not turned the route on.
	// With the switches gone the contract is what it always described: every
	// atomic family validates strictly.
	if err := providerfamilycontract.ValidateClaim(
		claim.Provider, claim.Dataset, claim.ProcessorFlags, true,
	); err != nil {
		return fmt.Errorf("%w: %w", providersync.ErrInvalidConfiguration, err)
	}
	return nil
}

// lifecycleResultUnitClosed is the sync_provider_unit_finished result of a job whose unit an
// operator cancel or the feature gate closed for good: the job completes without work.
const lifecycleResultUnitClosed = "unit_closed"

func (handler *Handler) Work(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
) error {
	if handler == nil || handler.Repository == nil || handler.BuildExecutor == nil ||
		handler.LeaseDuration < time.Second || handler.LeaseDuration > 15*time.Minute ||
		handler.Heartbeat <= 0 || handler.Heartbeat > handler.LeaseDuration/2 ||
		execution == nil || execution.OrganizationID == nil ||
		execution.Envelope.Domain.Type != "sync_run_unit" ||
		execution.Args.Payload.UnitID == "" ||
		execution.Args.Payload.UnitID != execution.Envelope.Domain.ID {
		return jobruntime.DomainMismatch(ErrUnavailable)
	}
	startedAt := handler.now()
	claim, err := handler.Repository.Claim(ctx, providersync.ClaimRequest{
		UnitID:               execution.Args.Payload.UnitID,
		OrgID:                *execution.OrganizationID,
		Owner:                uuid.NewString(),
		Now:                  startedAt,
		LeaseDuration:        handler.LeaseDuration,
		AllowExpiredRecovery: true,
	})
	var closed *providersync.UnitClosedError
	if errors.As(err, &closed) {
		// The job's work went with the unit's terminal failure: complete it now, not after four
		// retries and a River discard.
		handler.logLifecycleWith(ctx, execution, providersync.Claim{Unit: providersync.Unit{
			ID: execution.Args.Payload.UnitID, SyncRunID: closed.SyncRunID,
			Provider: closed.Provider, Dataset: closed.Dataset, Mode: closed.Mode,
		}}, "sync_provider_unit_finished", lifecycleResultUnitClosed, nil, "closed_by", closed.Category)
		return nil
	}
	if err != nil {
		// claim carries nothing yet (Claim failed), so the cause is built from
		// the classification alone. Both arms get one: a unit that is never
		// claimable and a unit whose claim query failed are opposite problems
		// and read identically in River's error row without this.
		if errors.Is(err, providersync.ErrUnitNotClaimable) {
			return jobruntime.Retryable(jobruntime.WithSafeCauseText(err,
				safeCause(retryCauseUnitNotClaimable, providersync.Claim{}, execution, err)))
		}
		return jobruntime.Permanent(jobruntime.WithSafeCauseText(err,
			safeCause(retryCauseClaimFailed, providersync.Claim{}, execution, err)))
	}
	handler.logLifecycle(ctx, execution, claim, "sync_provider_unit_started", "", nil)
	descriptor, descriptorPresent := providersync.Descriptor(claim.Provider, claim.Dataset)
	// This admission boundary is intentionally before LeaseSession and
	// BuildExecutor. A stale River unit can otherwise fetch credentials and
	// commit an incomplete work-item family before the completion-side
	// defense-in-depth check observes its flags.
	familyClaimErr := validateProviderFamilyExecutionClaim(claim)
	if familyClaimErr != nil || !descriptorPresent ||
		!descriptor.RouteReady || !descriptor.Plannable {
		return handler.reconcileRouteFault(
			ctx, execution, claim, descriptor, descriptorPresent, startedAt, familyClaimErr,
		)
	}
	session := &providersync.LeaseSession{
		Repository: handler.Repository,
		Claim:      claim, LeaseDuration: handler.LeaseDuration,
		Deadline: execution.Deadline, Now: handler.Now,
	}
	// Declared outside the success block on purpose: the chunked executor
	// reports CommittedRows on its FAILURE path too, and the terminalization
	// alarm below needs it (CHAOS-4130).
	var result providersync.CompleteRouteExecutionResult
	workCtx, cancelWork := workContext(ctx, execution.Deadline)
	defer cancelWork()
	if descriptor.Chunked {
		workCtx = providerfoundation.WithGatewayDeadlineClass(workCtx)
	}
	executor, err := handler.BuildExecutor(session)
	if err == nil {
		result, err = executor.Execute(workCtx, session, descriptor)
		if err == nil {
			payload := cloneResult(result.Result)
			if len(result.WorklogObservations) > 0 {
				payload["go_worklog_observations"] = result.WorklogObservations
			}
			payload["go_provider_route"] = map[string]any{
				"effects_written": result.Effects.Written,
				"effects_skipped": result.Effects.Skipped,
				"records":         result.Comparison.NativeRecords,
				"requests":        result.RequestUsage.Requests,
			}
			// A unit finished by a later attempt or chunk made requests this
			// execution did not count; the comparison says so.
			earlierWork := session.Claim.Attempt > 1 || result.CommittedRows > int64(result.Effects.Written)
			budgetRows := providersync.AttachBudgetObservations(
				payload, session.Claim.Result, result.RequestLedger, earlierWork, handler.now(),
			)
			if completeErr := handler.Repository.Complete(
				context.WithoutCancel(ctx), session.Claim, payload,
				result.Watermark, startedAt, handler.now(),
			); completeErr != nil {
				if errors.Is(completeErr, providersync.ErrStoreTransient) {
					return handler.releaseAfterStoreTransient(
						ctx, execution, session.Claim, completeErr, retryCauseCompleteWriteTransient,
					)
				}
				err = completeErr
			} else {
				handler.observeBudgetComparison(ctx, session.Claim, budgetRows, result.RequestLedger.Dropped, earlierWork)
				handler.observeCicdPartialSuccess(session.Claim, result.Watermark, payload)
				handler.observeGitHubTestsExpiredArtifacts(session.Claim, payload)
				handler.logLifecycle(ctx, execution, session.Claim, "sync_provider_unit_finished", "succeeded", nil)
				return nil
			}
		}
	}
	completedAt := handler.now()
	// A body cut mid-read on a chunked walk retries as provider_transient; it still ends: a refund needs checkpoint progress, the transient cap counts the rest.
	if descriptor.Chunked && chunkedBodyReadFailure(err) {
		err = chunkBodyReadError{err: err}
	}
	// The job time limit ended this attempt: the work context's own deadline,
	// set before the lease deadline, or the job's, which the work context
	// inherits. An error that merely wraps DeadlineExceeded is not enough: a
	// single provider request that timed out is transient and keeps the
	// ordinary retry.
	timedOut := err != nil && errors.Is(workCtx.Err(), context.DeadlineExceeded)
	// A prepared chunk can be continued after a bounded number of commits.
	// Persist the claimable not-before fence before returning an attempt-neutral
	// River snooze. Do not call ReleaseForRetry: that would turn a healthy
	// continuation into an ordinary failure attempt and erase the checkpoint's
	// lease-generation context.
	if delay, continuation := providersync.ChunkContinuationDelay(err); continuation {
		deferrer, supported := handler.Repository.(ChunkContinuationRepository)
		if !supported {
			return jobruntime.Retryable(jobruntime.WithSafeCauseText(err,
				safeCause(retryCauseChunkDeferUnsupported, session.Claim, execution, err)))
		}
		availableAt := completedAt.Add(delay)
		if deferErr := deferrer.DeferChunkContinuation(
			context.WithoutCancel(ctx), session.Claim, availableAt, completedAt,
		); deferErr != nil {
			return jobruntime.Retryable(jobruntime.WithSafeCauseText(deferErr,
				safeCause(retryCauseChunkDeferFailed, session.Claim, execution, deferErr)))
		}
		handler.ProviderMetrics.RecordChunkContinuation(session.Claim.Provider, session.Claim.Dataset)
		handler.ProviderMetrics.RecordUnitDeferred(session.Claim.Provider, session.Claim.Dataset, deferralReasonChunkContinuation)
		handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultRetrying)
		handler.logLifecycleWith(ctx, execution, session.Claim, "sync_provider_unit_finished", "continued", err,
			"deferral_reason", deferralReasonChunkContinuation, "delay_ms", delay.Milliseconds())
		handler.logChunkAttempt(ctx, execution, session.Claim, err, delay)
		return jobruntime.RetryableAfter(err, delay)
	}
	// A provider rate limit is the provider scheduling us, not the unit
	// failing. Python defers it up to 10 times over 2 hours without consuming
	// the failure budget; Go had no branch at all, so a 429 burned one of five
	// attempts on a 5s-5m backoff and a 30-60 minute reset window terminalized
	// the unit in two or three minutes (CHAOS-3868).
	if retryAfter, rateLimited := providerRateLimitDelay(err); rateLimited {
		if deferrer, supported := handler.Repository.(RateLimitDeferralRepository); supported {
			episode, episodeErr := deferrer.RateLimitEpisode(context.WithoutCancel(ctx), session.Claim)
			if episodeErr != nil {
				return jobruntime.Retryable(jobruntime.WithSafeCauseText(episodeErr,
					safeCause(retryCauseRateLimitEpisodeFailed, session.Claim, execution, episodeErr)))
			}
			// A chunked walk whose checkpoint moved since the last deferral is
			// making progress under a tight budget: its episode starts again, so
			// the 10-deferral / 2 h cap only ends a walk that stopped moving.
			step := providersync.RateLimitEpisodeStep{Mark: episodeMark(episode)}
			planned := episode
			if episode.Progressed() {
				step.Restart = true
				planned = providersync.RateLimitEpisode{}
			}
			plan, granted := planRateLimitDeferral(retryAfter, planned, session.Claim.ID, completedAt)
			if granted {
				if deferErr := deferrer.DeferForRateLimit(
					context.WithoutCancel(ctx), session.Claim, plan.notBefore, completedAt, rateLimitObservation(err), step,
				); deferErr != nil {
					return jobruntime.Retryable(jobruntime.WithSafeCauseText(deferErr,
						safeCause(retryCauseRateLimitDeferFailed, session.Claim, execution, deferErr)))
				}
				if step.Restart {
					handler.ProviderMetrics.RecordRateLimitEpisodeRestart(session.Claim.Provider, session.Claim.Dataset)
					logRateLimitEpisodeRestart(ctx, execution, session.Claim, episode)
				}
				handler.ProviderMetrics.RecordUnitDeferred(session.Claim.Provider, session.Claim.Dataset, deferralReasonRateLimited)
				handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultRetrying)
				handler.logLifecycleWith(ctx, execution, session.Claim, "sync_provider_unit_finished", "rate_limited", err,
					"deferral_reason", deferralReasonRateLimited, "deferrals", planned.Deferrals+1,
					"delay_ms", plan.countdown.Milliseconds())
				return jobruntime.RateLimited(err, plan.countdown)
			}
			// The episode's count or wall-clock budget is spent. Fail with the
			// rate-limit category rather than letting it fall through to the
			// generic provider_unit_exhausted, which buries the real cause.
			if failErr := handler.failWithClass(
				context.WithoutCancel(ctx), session.Claim, RateLimitCategory,
				causeClass(err, false), nil, startedAt, completedAt,
			); failErr != nil {
				return handler.failWriteFailed(ctx, execution, session.Claim, failErr)
			}
			logTerminalFailure(execution, session.Claim, RateLimitCategory, causeClass(err, false), nil)
			handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultFailed)
			handler.logLifecycle(ctx, execution, session.Claim, "sync_provider_unit_finished", "failed", err)
			return jobruntime.Permanent(jobruntime.WithSafeCauseText(err,
				safeCause(RateLimitCategory, session.Claim, execution, err)))
		}
	}
	// A provider 5xx / gateway burst on a chunked walk is the provider being
	// down, not the unit failing: defer it attempt-neutral so the unit keeps its
	// chunk checkpoint, instead of spending five attempts in about 75 s and
	// losing the checkpoint on the terminal failure (CHAOS-14696). A spent
	// episode falls through to the ordinary arms below.
	if gatewayBurstError(err) && descriptorIsChunked(session.Claim) {
		if deferrer, supported := handler.Repository.(RateLimitDeferralRepository); supported {
			episode, episodeErr := deferrer.RateLimitEpisode(context.WithoutCancel(ctx), session.Claim)
			if episodeErr != nil {
				return jobruntime.Retryable(jobruntime.WithSafeCauseText(episodeErr,
					safeCause(retryCauseRateLimitEpisodeFailed, session.Claim, execution, episodeErr)))
			}
			step := providersync.RateLimitEpisodeStep{Mark: episodeMark(episode)}
			planned := episode
			if episode.Progressed() {
				step.Restart = true
				planned = providersync.RateLimitEpisode{}
			}
			if plan, granted := planGatewayBurstDeferral(planned, session.Claim.ID, completedAt); granted {
				// No RateLimitObservation: a gateway burst must not feed the
				// dispatch cooldown gate that a provider rate limit feeds.
				if deferErr := deferrer.DeferForRateLimit(
					context.WithoutCancel(ctx), session.Claim, plan.notBefore, completedAt,
					providersync.RateLimitObservation{}, step,
				); deferErr != nil {
					return jobruntime.Retryable(jobruntime.WithSafeCauseText(deferErr,
						safeCause(retryCauseRateLimitDeferFailed, session.Claim, execution, deferErr)))
				}
				if step.Restart {
					handler.ProviderMetrics.RecordRateLimitEpisodeRestart(session.Claim.Provider, session.Claim.Dataset)
					logRateLimitEpisodeRestart(ctx, execution, session.Claim, episode)
				}
				handler.ProviderMetrics.RecordUnitDeferred(session.Claim.Provider, session.Claim.Dataset, deferralReasonGatewayBurst)
				handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultRetrying)
				handler.logLifecycleWith(ctx, execution, session.Claim, "sync_provider_unit_finished", "deferred", err,
					"deferral_reason", deferralReasonGatewayBurst, "deferrals", planned.Deferrals+1,
					"delay_ms", plan.countdown.Milliseconds())
				return jobruntime.RateLimited(err, plan.countdown)
			}
		}
	}
	// A healthy shared request bucket can be full when sibling provider units
	// overlap. That is scheduling contention, not an execution failure. Persist
	// the domain deferral before returning River's attempt-neutral snooze so a
	// process restart keeps the same not-before fence and operator evidence.
	if errors.Is(err, providerfoundation.ErrBudgetContended) {
		delay := providerBudgetContentionDelay(session.Claim.ID, budgetContentionDeferrals(session.Claim))
		availableAt := completedAt.Add(delay)
		deferrals, deferErr := handler.Repository.DeferForBudgetContention(
			context.WithoutCancel(ctx), session.Claim, availableAt, completedAt,
		)
		if deferErr != nil {
			return jobruntime.Retryable(jobruntime.WithSafeCauseText(deferErr,
				safeCause(retryCauseBudgetDeferFailed, session.Claim, execution, deferErr)))
		}
		handler.ProviderMetrics.RecordUnitDeferred(session.Claim.Provider, session.Claim.Dataset, deferralReasonBudgetContention)
		handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultRetrying)
		handler.logLifecycleWith(ctx, execution, session.Claim, "sync_provider_unit_finished", "deferred", err,
			"deferral_reason", deferralReasonBudgetContention, "deferrals", deferrals,
			"delay_ms", delay.Milliseconds())
		return jobruntime.BudgetContention(err, delay)
	}
	// A deterministic fault cannot succeed on a later attempt. Burning the
	// remaining attempts would only delay the outcome and then bury the real
	// cause under the generic provider_unit_exhausted category.
	category, deterministic := deterministicTerminalCategory(err)
	if !deterministic && timedOut {
		category, deterministic = TimeLimitCategory, true
	}
	if deterministic {
		class := causeClass(err, timedOut)
		// Discarding this error would report a permanent, already-recorded
		// outcome while the category never persisted and run finalization
		// never armed, leaving the run nonterminal. Stay retryable so a later
		// attempt can record it, exactly as the route-reconciliation path does.
		if failErr := handler.failTerminal(ctx, session.Claim, category, class, err, startedAt, completedAt); failErr != nil {
			return handler.failWriteFailed(ctx, execution, session.Claim, failErr)
		}
		// Only AFTER the durable transition, for the same reason
		// observeLeaseRecovery is: a lost CAS leaves the unit retryable, and a
		// counter that already claimed the unit was destroyed would page an
		// operator about an incident that did not happen -- and inflate the
		// exact series an operator would use to judge how bad CHAOS-4130 is.
		handler.observeTerminalWithCommittedRows(session.Claim, result, category, err)
		handler.observeAllArtifactsUnreadable(session.Claim, category)
		handler.observeDuplicateNaturalKeyCollision(session.Claim, category, err)
		handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultFailed)
		handler.logLifecycle(ctx, execution, session.Claim, "sync_provider_unit_finished", "failed", err)
		logTerminalFailure(execution, session.Claim, category, class, causeDetail(err))
		// The deterministic category IS the answer here -- all_artifacts_unreadable,
		// auth, not_found, pagination_incomplete, feature_disabled and the rest
		// are each a compile-time literal at the top of this file.
		return jobruntime.Permanent(jobruntime.WithSafeCauseText(err,
			safeCause(category, session.Claim, execution, err)))
	}
	if delay, refunded := handler.refundProgressFailure(ctx, execution, session.Claim, result, err, completedAt); refunded {
		return jobruntime.RetryableAfter(err, delay)
	}
	maxAttempts := execution.Definition.MaxAttempts
	if limit := retryMaxAttempts(err); limit > 0 && limit < maxAttempts {
		maxAttempts = limit
	}
	if execution.Attempt >= maxAttempts {
		// The collector's contract forbids recording a failed CAS attempt, so
		// this capture (where the prior code discarded the error entirely)
		// only adds the ability to gate the metric on true success; it does
		// not change the existing best-effort, always-retryable behavior.
		failErr := handler.failWithClass(
			context.WithoutCancel(ctx), session.Claim, exhaustedFailureCategory(session.Claim),
			causeClass(err, false), causeDetail(err), startedAt, completedAt,
		)
		if failErr == nil {
			logTerminalFailure(execution, session.Claim,
				exhaustedFailureCategory(session.Claim), causeClass(err, false), causeDetail(err))
			handler.observeTerminalWithCommittedRows(
				session.Claim, result, exhaustedFailureCategory(session.Claim), err,
			)
			handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultFailed)
			handler.logLifecycle(ctx, execution, session.Claim, "sync_provider_unit_finished", "failed", err)
			if execution.Attempt < execution.Definition.MaxAttempts {
				return jobruntime.Permanent(jobruntime.WithSafeCauseText(err,
					safeCause(exhaustedFailureCategory(session.Claim), session.Claim, execution, err)))
			}
		} else if errors.Is(failErr, providersync.ErrStoreTransient) {
			return handler.releaseAfterStoreTransient(
				ctx, execution, session.Claim, failErr, retryCauseFailWriteTransient,
			)
		}
		return jobruntime.Retryable(jobruntime.WithSafeCauseText(err,
			safeCause(exhaustedFailureCategory(session.Claim), session.Claim, execution, err)))
	}
	if releaseErr := handler.Repository.ReleaseForRetry(
		context.WithoutCancel(ctx), session.Claim, completedAt,
	); releaseErr != nil {
		return jobruntime.Retryable(jobruntime.WithSafeCauseText(releaseErr,
			safeCause(retryCauseReleaseFailed, session.Claim, execution, releaseErr)))
	}
	handler.observeLeaseRecovery(session.Claim, jobruntime.SyncLeaseResultRetrying)
	handler.logLifecycle(ctx, execution, session.Claim, "sync_provider_unit_finished", "retrying", err)
	// The ORDINARY retry. This is the arm all five of run 115e6246's attempts
	// took, and the one that left nothing behind: without a cause here a
	// restore window, a provider outage and a connection refusal are the same
	// "dev-health job failed [retryable]" string.
	return jobruntime.Retryable(jobruntime.WithSafeCauseText(err,
		safeCause(retryCauseExecution, session.Claim, execution, err)))
}

// refundProgressFailure refunds an ordinary provider_transient failure of a
// chunked attempt that moved the durable checkpoint (CHAOS-14574): sparse 5xx
// answers over a long walk must not exhaust a unit that keeps committing
// chunks. The refund is the chunk continuation's own write (attempts -1, an
// attempt-neutral snooze) after the delay the ordinary retry of this attempt
// would wait. The statement itself checks that the checkpoint moved past this
// attempt's start and that the run is younger than 24 h; with no row written
// the failure counts as before.
func (handler *Handler) refundProgressFailure(
	ctx context.Context,
	execution *jobruntime.Execution[jobruntime.ProviderUnitArgs],
	claim providersync.Claim,
	result providersync.CompleteRouteExecutionResult,
	err error,
	completedAt time.Time,
) (time.Duration, bool) {
	if !result.AttemptStartRead || causeClass(err, false) != causeClassProviderTransient {
		return 0, false
	}
	refunder, supported := handler.Repository.(ChunkProgressRefundRepository)
	if !supported {
		return 0, false
	}
	delay := progressRefundDelay(execution)
	refunded, refundErr := refunder.RefundChunkProgress(
		context.WithoutCancel(ctx), claim, result.AttemptStartOrdinal, completedAt.Add(delay), completedAt,
	)
	if refundErr != nil || !refunded {
		return 0, false
	}
	handler.ProviderMetrics.RecordUnitDeferred(claim.Provider, claim.Dataset, deferralReasonProgressRefund)
	handler.observeLeaseRecovery(claim, jobruntime.SyncLeaseResultRetrying)
	handler.logLifecycleWith(ctx, execution, claim, "sync_provider_unit_finished", "continued", nil,
		"deferral_reason", deferralReasonProgressRefund, "cause_class", causeClassProviderTransient,
		"start_ordinal", result.AttemptStartOrdinal, "delay_ms", delay.Milliseconds())
	return delay, true
}

// progressRefundDelay is the River retry delay of this attempt, at least 1 s.
func progressRefundDelay(execution *jobruntime.Execution[jobruntime.ProviderUnitArgs]) time.Duration {
	delay := jobruntime.RetryBackoff(execution.Definition, execution.JobID, execution.Attempt)
	if delay < time.Second {
		delay = time.Second
	}
	return delay
}

// rateLimitObservation is the budget dimension and the provider's delay of the
// rate limit that deferred the unit, for the durable observation row.
func rateLimitObservation(err error) providersync.RateLimitObservation {
	var providerErr *providerfoundation.ProviderError
	if !errors.As(err, &providerErr) {
		return providersync.RateLimitObservation{}
	}
	return providersync.RateLimitObservation{
		Dimension: providerErr.Dimension, RetryAfter: providerErr.RetryAfter,
	}
}

// providerRateLimitDelay reports whether the failure is a provider rate limit
// and, if so, the delay the provider asked for (already resolved from
// Retry-After or the reset headers by providerfoundation).
func providerRateLimitDelay(err error) (time.Duration, bool) {
	var providerErr *providerfoundation.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Class != providerfoundation.ErrorRateLimited {
		return 0, false
	}
	return providerErr.RetryAfter, true
}

// The closed vocabulary of attempt-neutral deferral reasons. It is the same set
// providerfoundation.MetricUnitDeferralReasonLabel accepts; a value outside it
// would collapse to "other" on the counter.
const (
	deferralReasonBudgetContention  = "budget_contention"
	deferralReasonRateLimited       = "rate_limited"
	deferralReasonChunkContinuation = "chunk_continuation"
	deferralReasonProgressRefund    = "progress_refund"
	deferralReasonGatewayBurst      = "gateway_burst"
)

// budgetContentionMaxBackoff caps the contention delay's growth (CHAOS-7434).
// The first deferral of a unit keeps the original 1-2 s; each further one
// doubles the base up to this cap, plus the per-unit jitter, so a unit that
// keeps losing the request reservation (the admission cap normally prevents
// that; this is the safety net for two dispatchers racing or two hosts under
// one bucket) stops re-claiming a worker slot every second. The bound is well
// under DeferForBudgetContention's 5 minute limit.
const budgetContentionMaxBackoff = 30 * time.Second

// providerBudgetContentionDelay is the not-before delay of the unit's next
// attempt after a budget-contention denial: min(1 s << prior, 30 s) plus a
// deterministic per-unit jitter in [0, 1 s). prior is how many contention
// deferrals the unit already has (0 for its first).
func providerBudgetContentionDelay(unitID string, prior int) time.Duration {
	digest := sha256.Sum256([]byte(unitID))
	jitter := time.Duration(binary.BigEndian.Uint64(digest[:8])%1000) * time.Millisecond
	if prior < 0 {
		prior = 0
	}
	if prior > 5 {
		prior = 5
	}
	base := time.Second << uint(prior)
	if base > budgetContentionMaxBackoff {
		base = budgetContentionMaxBackoff
	}
	return base + jitter
}

// budgetContentionDeferrals reads how many budget-contention deferrals the
// claimed unit already carries (result.provider_budget_contention_deferrals,
// written by DeferForBudgetContention). A missing or malformed value is 0.
func budgetContentionDeferrals(claim providersync.Claim) int {
	return providersync.BudgetContentionDeferrals(claim)
}

func cloneResult(input map[string]any) map[string]any {
	result := make(map[string]any, len(input)+1)
	for key, value := range input {
		result[key] = value
	}
	return result
}

// AuthoritativeIdempotency delegates duplicate/retry decisions to the
// SyncRunUnit CAS and effect ledger instead of introducing a second lease.
type AuthoritativeIdempotency struct{}

func (AuthoritativeIdempotency) Supports(policy string) bool {
	return policy == "sync_run_unit"
}

func (AuthoritativeIdempotency) Begin(
	_ context.Context,
	request jobruntime.ClaimRequest,
) (jobruntime.IdempotencyClaim, error) {
	if request.Kind != jobcontract.KindSyncProviderUnit ||
		request.Policy != "sync_run_unit" ||
		request.Domain.Type != "sync_run_unit" ||
		request.Domain.ID == "" || request.OrganizationID == nil {
		return nil, ErrUnavailable
	}
	return authoritativeClaim{}, nil
}

type authoritativeClaim struct{}

func (authoritativeClaim) State() jobruntime.ClaimState {
	return jobruntime.ClaimProceed
}

func (authoritativeClaim) Finish(context.Context, jobruntime.Completion) error {
	return nil
}

var _ jobruntime.Handler[jobruntime.ProviderUnitArgs] = (*Handler)(nil)
var _ jobruntime.Idempotency = AuthoritativeIdempotency{}

// gatewayBurstError reports a provider 5xx answer of the classes that mean the
// provider is not serving. A transport error (no status) is not one: the same
// transient class also carries store and credential failures.
func gatewayBurstError(err error) bool {
	var providerErr *providerfoundation.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Class != providerfoundation.ErrorTransient || providerErr.AfterResponse() {
		return false
	}
	switch providerErr.StatusCode {
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func descriptorIsChunked(claim providersync.Claim) bool {
	descriptor, ok := providersync.Descriptor(claim.Provider, claim.Dataset)
	return ok && descriptor.Chunked
}

// episodeMark is the mark a deferral stores. A unit with no saved chunk yet stores the zero mark, so its first committed
// chunk counts as progress and restarts the episode; a nil mark would never be passed.
func episodeMark(episode providersync.RateLimitEpisode) *providersync.RateLimitProgressMark {
	if episode.Checkpoint == nil {
		return &providersync.RateLimitProgressMark{}
	}
	return episode.Checkpoint
}
