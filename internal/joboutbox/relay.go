package joboutbox

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

const maxRelayPolicyKinds = 1000

type RelayConfig struct {
	LeaseDuration    time.Duration
	MaxRelayAttempts int
	BaseBackoff      time.Duration
	MaximumBackoff   time.Duration
}

func DefaultRelayConfig() RelayConfig {
	return RelayConfig{
		LeaseDuration:    30 * time.Second,
		MaxRelayAttempts: 10,
		BaseBackoff:      5 * time.Second,
		MaximumBackoff:   5 * time.Minute,
	}
}

func (config RelayConfig) validate() error {
	if config.LeaseDuration < time.Second || config.LeaseDuration > 15*time.Minute ||
		config.MaxRelayAttempts < 1 || config.MaxRelayAttempts > 100 ||
		config.BaseBackoff < time.Second || config.MaximumBackoff < config.BaseBackoff ||
		config.MaximumBackoff > time.Hour {
		return ErrInvalidConfiguration
	}
	return nil
}

type StepResult struct {
	Recovered                             int
	PostRepairContractRejectionsRecovered int
	StrandsRearmed                        int
	StrandJobsSkippedLive                 int
	StrandClaimsLive                      int
	StrandClaimsSettled                   int
	StrandRaceLost                        int
	StrandJobIdentityMismatches           []JobIdentityMismatch
	// RetiredKindObservations (r1 finding F1, codex, CHAOS-4438): see
	// StrandRepairResult.RetiredKindObservations. Relayed here unmodified so
	// ReconcilerLoop, the only layer in this chain holding a logger, can log
	// one line per observation.
	RetiredKindObservations []RetiredKindObservation
	// RetiredKindObservationsTruncated: see
	// StrandRepairResult.RetiredKindObservationsTruncated (r2 finding F3).
	RetiredKindObservationsTruncated bool
	// ProviderUnitRearms: see StrandRepairResult.ProviderUnitRearms. Relayed
	// unmodified for the same reason RetiredKindObservations is --
	// ReconcilerLoop is the only layer in this chain that holds a logger.
	ProviderUnitRearms []ProviderUnitRearm
	// UndeliveredResolutions, UndeliveredBlocked, UndeliveredRaceLost: see
	// StrandRepairResult. Relayed unmodified so ReconcilerLoop can log one
	// line per resolution and export the counters.
	UndeliveredResolutions []UndeliveredResolution
	UndeliveredBlocked     int
	UndeliveredRaceLost    int
	// StrandPassSkippedIdle: see StrandRepairResult.PassSkippedIdle. True when
	// the strand repair ran no survey in this step because its idle backoff
	// held the pass back.
	StrandPassSkippedIdle bool
	// StaleFinalizeRedriven, StaleFinalizeFailures, StaleFinalizeDeferred,
	// StaleFinalizeLevels: see StrandRepairResult. Relayed unmodified so
	// ReconcilerLoop can count them and log the failures.
	StaleFinalizeRedriven []string
	StaleFinalizeFailures []StaleFinalizeFailure
	StaleFinalizeDeferred int
	StaleFinalizeLevels   *StaleFinalizeLevels
	// DeadDeliveries names every row this step moved to 'dead', with its
	// bounded reason code, so a dropped delivery is never only a number in
	// Dead.
	DeadDeliveries []DeadDelivery
	Claimed        int
	Deferred       int
	// PausedKinds counts the route kinds this step left unclaimed because
	// their route is paused.
	PausedKinds int
	Delivered   int
	Retried     int
	Dead        int
	LeaseLost   int
}

// DeadDelivery is one outbox row the relay terminalized. Reason is the
// last_error_code written to the row (contract_rejected, policy_rejected, or
// river_insert_failed once the relay attempt budget is spent).
type DeadDelivery struct {
	OutboxID string
	JobKind  string
	Reason   string
	Attempts int
}

// Relay is a single bounded reconciliation step. Process lifecycle and polling
// are intentionally left to the Phase 2 reconciler binary.
type Relay struct {
	repository    *Repository
	inserter      *RiverInserter
	config        RelayConfig
	deferredKinds []string
	routes        RouteResolver
	repair        TerminalDeliveryRepairStepper
	strandRepair  StrandRepairStepper
}

type RouteResolver interface {
	DeferredKinds(context.Context) (deferred []string, paused []string, err error)
	Resolve(context.Context, string) (string, error)
}

type TerminalDeliveryRepairStepper interface {
	Step(context.Context, time.Time, int) (TerminalDeliveryRepairResult, error)
}

// StrandRepairStepper is the second queue-side recovery seam. It is kept
// separate from TerminalDeliveryRepairStepper rather than folded into it
// because the two answer different questions -- one asks whether River threw a
// delivery away, the other asks whether the domain row says the work never
// finished -- and because their counters must stay distinguishable. A strand
// rearm and a terminal-delivery recovery collapsing into one number would hide
// exactly the signal CHAOS-3997 exists to watch.
type StrandRepairStepper interface {
	Step(context.Context, time.Time, int) (StrandRepairResult, error)
}

func NewRelay(repository *Repository, inserter *RiverInserter, config RelayConfig) (*Relay, error) {
	if repository == nil || inserter == nil || config.validate() != nil {
		return nil, ErrInvalidConfiguration
	}
	registry, ok := inserter.registry.(RelayPolicyRegistry)
	if !ok {
		return nil, ErrInvalidConfiguration
	}
	deferredKinds, err := deferredRelayKinds(registry)
	if err != nil {
		return nil, err
	}
	return &Relay{
		repository:    repository,
		inserter:      inserter,
		config:        config,
		deferredKinds: deferredKinds,
	}, nil
}

func NewRelayWithRoutes(
	repository *Repository,
	inserter *RiverInserter,
	routes RouteResolver,
	config RelayConfig,
) (*Relay, error) {
	if routes == nil {
		return nil, ErrInvalidConfiguration
	}
	relay, err := NewRelay(repository, inserter, config)
	if err != nil {
		return nil, err
	}
	relay.routes = routes
	return relay, nil
}

func NewRelayWithRoutesAndRecovery(
	repository *Repository,
	inserter *RiverInserter,
	routes RouteResolver,
	repair TerminalDeliveryRepairStepper,
	config RelayConfig,
) (*Relay, error) {
	if repair == nil {
		return nil, ErrInvalidConfiguration
	}
	relay, err := NewRelayWithRoutes(repository, inserter, routes, config)
	if err != nil {
		return nil, err
	}
	relay.repair = repair
	return relay, nil
}

// NewRelayWithRoutesRecoveryAndStrandRepair adds the daily-metrics and
// work-graph strand sweep beside the provider-unit terminal-delivery repair.
// Both run before rows are claimed in the same step, so a row rearmed by
// either is delivered in the pass that rearmed it rather than one tick later.
func NewRelayWithRoutesRecoveryAndStrandRepair(
	repository *Repository,
	inserter *RiverInserter,
	routes RouteResolver,
	repair TerminalDeliveryRepairStepper,
	strandRepair StrandRepairStepper,
	config RelayConfig,
) (*Relay, error) {
	if strandRepair == nil {
		return nil, ErrInvalidConfiguration
	}
	relay, err := NewRelayWithRoutesAndRecovery(repository, inserter, routes, repair, config)
	if err != nil {
		return nil, err
	}
	relay.strandRepair = strandRepair
	return relay, nil
}

func deferredRelayKinds(registry RelayPolicyRegistry) ([]string, error) {
	if registry == nil {
		return nil, ErrInvalidConfiguration
	}
	descriptors := registry.Descriptors()
	if len(descriptors) < 1 || len(descriptors) > maxRelayPolicyKinds {
		return nil, ErrInvalidConfiguration
	}
	seen := make(map[string]struct{}, len(descriptors))
	deferred := make([]string, 0, len(descriptors))
	for _, descriptor := range descriptors {
		if descriptor.Kind == "" {
			return nil, ErrInvalidConfiguration
		}
		if _, duplicate := seen[descriptor.Kind]; duplicate {
			return nil, ErrInvalidConfiguration
		}
		seen[descriptor.Kind] = struct{}{}
		resolved, ok := registry.Descriptor(descriptor.Kind)
		if !ok || resolved.Kind != descriptor.Kind || resolved.Route != descriptor.Route {
			return nil, ErrInvalidConfiguration
		}
		switch descriptor.Route {
		case "celery":
			deferred = append(deferred, descriptor.Kind)
		case "shadow", "river_canary", "river":
		default:
			return nil, ErrInvalidConfiguration
		}
	}
	sort.Strings(deferred)
	return deferred, nil
}

// stepRecovery runs both queue-side repair seams before any row is claimed,
// so a row rearmed by either is delivered in the pass that rearmed it. It is
// separate from Step so each seam's contribution to StepResult can be asserted
// without standing up a repository.
func (relay *Relay) stepRecovery(ctx context.Context, now time.Time, limit int) (StepResult, error) {
	result := StepResult{}
	if relay.repair != nil {
		recovered, err := relay.repair.Step(ctx, now, limit)
		if err != nil {
			// team-lead ruling (CHAOS-4438, discard-on-error sweep): name
			// the seam so a caller's log line (recordStepFailure) shows
			// which of the two recovery stages failed, not just "step
			// failed." Wraps, never replaces, so errors.Is on the original
			// sentinel still holds.
			return result, fmt.Errorf("terminal delivery repair: %w", err)
		}
		result.Recovered = recovered.Recovered
		result.PostRepairContractRejectionsRecovered = recovered.PostRepairContractRejectionsRecovered
	}
	if relay.strandRepair != nil {
		rearmed, err := relay.strandRepair.Step(ctx, now, limit)
		// r2 finding F2 (P2, codex, CHAOS-4438): copy rearmed's fields into
		// result BEFORE checking err, not after -- StrandRepair.Step can
		// return a non-zero result alongside a non-nil error (its own
		// shapes already committed rearms; only the trailing read-only
		// retired-kind observation query failed). Checking err first and
		// returning early, as this used to, would silently re-introduce
		// the exact "discard already-committed work" bug the callee was
		// just fixed to avoid, one layer up.
		result.StrandsRearmed = rearmed.Rearmed
		result.StrandJobsSkippedLive = rearmed.SkippedJobLive
		result.StrandClaimsLive = rearmed.SkippedClaimLive
		result.StrandClaimsSettled = rearmed.SkippedClaimSettled
		result.StrandRaceLost = rearmed.SkippedRaceLost
		result.StrandJobIdentityMismatches = rearmed.JobIdentityMismatches
		result.RetiredKindObservations = rearmed.RetiredKindObservations
		result.RetiredKindObservationsTruncated = rearmed.RetiredKindObservationsTruncated
		result.ProviderUnitRearms = rearmed.ProviderUnitRearms
		result.UndeliveredResolutions = rearmed.UndeliveredResolutions
		result.UndeliveredBlocked = rearmed.UndeliveredBlocked
		result.UndeliveredRaceLost = rearmed.UndeliveredRaceLost
		result.StrandPassSkippedIdle = rearmed.PassSkippedIdle
		result.StaleFinalizeRedriven = rearmed.StaleFinalizeRedriven
		result.StaleFinalizeFailures = rearmed.StaleFinalizeFailures
		result.StaleFinalizeDeferred = rearmed.StaleFinalizeDeferred
		result.StaleFinalizeLevels = rearmed.StaleFinalizeLevels
		if err != nil {
			// Same naming as the terminal-delivery seam above; strandRepair's
			// own error already names its shape (see stepShape), this adds
			// which SEAM of stepRecovery that shape error came from.
			return result, fmt.Errorf("strand repair: %w", err)
		}
	}
	return result, nil
}

func (relay *Relay) Step(ctx context.Context, now time.Time, limit int) (StepResult, error) {
	if relay == nil || now.IsZero() {
		return StepResult{}, ErrInvalidConfiguration
	}
	result, err := relay.stepRecovery(ctx, now, limit)
	if err != nil {
		return result, err
	}
	deferred := relay.deferredKinds
	if relay.routes != nil {
		var paused []string
		var err error
		deferred, paused, err = relay.routes.DeferredKinds(ctx)
		if err != nil {
			// CHAOS-4993: preserve the real cause (jobroute.DeferredKinds
			// already names the offending kind) while keeping
			// errors.Is(_, ErrUnavailable) true for every existing caller
			// that classifies on the sentinel alone.
			return result, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		result.PausedKinds = len(paused)
		deferred = append(deferred, paused...)
		if len(deferred) > maxRelayPolicyKinds {
			return result, ErrInvalidConfiguration
		}
		sort.Strings(deferred)
	}
	claims, err := relay.repository.claimDueExcept(ctx, now, limit, relay.config.LeaseDuration, deferred)
	if err != nil {
		// r3 finding F3 (P2, codex, CHAOS-4438): `result` already carries
		// whatever stepRecovery committed above (both recovery seams'
		// counts survive their own errors, per F2's fix) -- a THIRD discard
		// layer here, on a claimDueExcept failure that has nothing to do
		// with what recovery already did, would erase that evidence a third
		// time. Same fix shape as stepRecovery's two seams. Named with the
		// bounded claim request's own identifiers (limit, lease duration --
		// there is no per-job identifier yet, nothing has been claimed) per
		// team-lead's discard-on-error sweep.
		return result, fmt.Errorf("claim due jobs (limit=%d, lease=%s): %w", limit, relay.config.LeaseDuration, err)
	}
	result.Claimed = len(claims)
	for _, claim := range claims {
		if relay.routes != nil {
			transport, routeErr := relay.routes.Resolve(ctx, claim.JobKind)
			if routeErr != nil {
				// CHAOS-4993: same preservation as the DeferredKinds branch
				// above -- kind name plus real cause, sentinel still
				// matches for classification.
				return result, fmt.Errorf("%w: resolve route for kind %q: %w", ErrUnavailable, claim.JobKind, routeErr)
			}
			if transport == "celery" {
				if releaseErr := relay.repository.releaseClaim(ctx, claim, now); releaseErr != nil {
					return result, releaseErr
				}
				result.Deferred++
				continue
			}
		}
		_, dispatchErr := relay.repository.Dispatch(ctx, claim, now, relay.inserter.Insert)
		switch {
		case dispatchErr == nil:
			result.Delivered++
		case errors.Is(dispatchErr, errInjectedCrash):
			return result, errInjectedCrash
		case errors.Is(dispatchErr, ErrLeaseLost):
			result.LeaseLost++
		case errors.Is(dispatchErr, ErrContractRejected):
			recorded, recordErr := relay.recordOutcome(ctx, claim, now, failureContract, &result)
			if recordErr != nil {
				return result, recordErr
			}
			if recorded {
				result.recordDead(claim, failureContract)
			}
		case errors.Is(dispatchErr, ErrPolicyRejected):
			recorded, recordErr := relay.recordOutcome(ctx, claim, now, failurePolicy, &result)
			if recordErr != nil {
				return result, recordErr
			}
			if recorded {
				result.recordDead(claim, failurePolicy)
			}
		default:
			recorded, recordErr := relay.recordOutcome(ctx, claim, now, failureRiver, &result)
			if recordErr != nil {
				return result, recordErr
			}
			if recorded {
				if claim.AttemptCount >= relay.config.MaxRelayAttempts {
					result.recordDead(claim, failureRiver)
				} else {
					result.Retried++
				}
			}
		}
	}
	return result, nil
}

func (result *StepResult) recordDead(claim Claim, kind failureKind) {
	code, _, _ := failureEvidence(kind)
	result.Dead++
	result.DeadDeliveries = append(result.DeadDeliveries, DeadDelivery{
		OutboxID: claim.ID,
		JobKind:  claim.JobKind,
		Reason:   code,
		Attempts: claim.AttemptCount,
	})
}

// recordOutcome distinguishes an expected stale-lease race from a persistence
// outage. Only a proven lost lease is counted and tolerated; an unavailable
// database is fatal so the lifecycle loop closes readiness instead of
// reporting a successful reconciliation step.
func (relay *Relay) recordOutcome(
	ctx context.Context,
	claim Claim,
	now time.Time,
	kind failureKind,
	result *StepResult,
) (bool, error) {
	return classifyRecordOutcome(relay.record(ctx, claim, now, kind), result)
}

func classifyRecordOutcome(err error, result *StepResult) (bool, error) {
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrLeaseLost) {
		result.LeaseLost++
		return false, nil
	}
	return false, err
}

func (relay *Relay) record(ctx context.Context, claim Claim, now time.Time, kind failureKind) error {
	return relay.repository.recordFailure(
		ctx,
		claim,
		now,
		kind,
		relay.config.MaxRelayAttempts,
		now.Add(relay.backoff(claim.AttemptCount)),
	)
}

func (relay *Relay) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	exponent := attempt - 1
	if exponent > 10 {
		exponent = 10
	}
	value := relay.config.BaseBackoff * time.Duration(1<<exponent)
	if value > relay.config.MaximumBackoff {
		return relay.config.MaximumBackoff
	}
	return value
}
