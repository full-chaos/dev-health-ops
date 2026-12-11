package workerservice

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

// domainPostureCheckProvider is the optional capability a workerDatabase has
// when it can hand out the cached domain posture check.
type domainPostureCheckProvider interface {
	DomainPostureCheck(logger *slog.Logger) health.CheckFunc
}

type preclaimReadinessComponent struct {
	registry *health.Registry
	logger   *slog.Logger
	// budget is the total wall-clock time Start spends retrying a readiness
	// check that keeps timing out before it gives up and returns an error.
	// Zero (the value every hand-built test fixture below leaves it at)
	// means no retry at all: the first evaluation is final, exactly like
	// this component behaved before retrying existed. Production
	// construction always supplies cfg.PreclaimReadinessTimeout.
	budget time.Duration
	// now and sleep are overridden by tests so the retry loop can be driven
	// deterministically without real wall-clock waits. Left nil, Start uses
	// time.Now and a context-aware time.Sleep.
	now    func() time.Time
	sleep  func(context.Context, time.Duration)
	jitter func(time.Duration) time.Duration
	// claim is the same execution_liveness claim tracker registered as part
	// of component.registry's checks. Start calls claim.markRuntimeLive on
	// it the instant readiness actually passes, so claimLivenessReady stops
	// treating a backlogged-but-unclaimed queue as merely "preclaim has not
	// finished yet" and starts enforcing its normal staleness contract, the
	// moment River is actually about to start claiming. nil in every
	// hand-built test fixture that does not exercise execution_liveness.
	claim *claimLiveness
}

func (preclaimReadinessComponent) Name() string { return "preclaim-readiness" }

// Start evaluates required checks and, while every failure is one that timed
// out rather than one that ran to completion and reported a real problem,
// keeps retrying with backoff until either the checks pass or the retry
// budget is spent. A roll storm that starts every replica of every worker
// group at once can push Postgres and its pooler past the per-check timeout
// for as long as it takes the burst of new connections to settle -- that is
// not a broken dependency, and treating it as one turns an ordinary rollout
// into a crash loop. A check that runs to completion and reports a genuine
// problem (wrong credentials, a posture mismatch) answers quickly and is
// never confused for a timeout, so that case still exits on the first
// attempt exactly as before.
func (component preclaimReadinessComponent) Start(ctx context.Context) error {
	if component.registry == nil {
		return errWorkerDependencyUnavailable
	}
	var latest health.Readiness
	err := postgres.DialRetry{
		Budget: component.budget, Now: component.now, Sleep: component.sleep, Jitter: component.jitter,
		Retryable: func(error) bool { return preclaimReadinessRetryable(latest) },
		OnRetry: func(attempt int, elapsed, wait time.Duration) {
			component.logRetry(ctx, latest, attempt, elapsed, wait)
		},
		OnGiveUp: func(attempt int, elapsed time.Duration, budgetExhausted bool) {
			reason := "dependency_check_failed"
			if budgetExhausted {
				reason = "retry_budget_exhausted"
			}
			component.logRefusal(ctx, latest, reason, attempt, elapsed)
		},
	}.Do(ctx, func(ctx context.Context) error {
		latest = component.registry.CheckRequired(ctx)
		if latest.Ready {
			return nil
		}
		return errWorkerDependencyUnavailable
	})
	if err != nil {
		return errWorkerDependencyUnavailable
	}
	if component.claim != nil {
		component.claim.markRuntimeLive()
	}
	return nil
}

// preclaimReadinessRetryable reports whether every currently failing check
// is failing only because it timed out. A single check that ran to
// completion and reported a real error is a genuine, non-transient failure
// (wrong credentials, a posture mismatch) that waiting out will not clear, so
// it is not retryable even alongside other checks that are merely slow right
// now.
func preclaimReadinessRetryable(readiness health.Readiness) bool {
	if readiness.Ready || len(readiness.Checks) == 0 {
		return false
	}
	for _, status := range readiness.Checks {
		if status.Failed && !status.TimedOut && !status.Transient {
			return false
		}
	}
	return true
}

// logRefusal reports the terminal (non-retrying) failure of preclaim
// readiness: either a genuine check failure, or a retryable one whose budget
// ran out. A preclaim failure aborts Start, so the shell exits 1 and the
// process is restarted -- and the readiness detail that would explain why is
// only reachable on the operator HTTP surface, which this process never
// lives long enough to serve. Without this line the whole crash loop reports
// nothing but the shell's generic "runtime_failure" category.
//
// Check names are bounded compile-time constants registered by this package,
// and Registry.CheckRequired returns names only -- never a dependency error
// string that could carry a DSN or credential -- so this is the same
// disclosure the /readyz surface already makes, on the one path that cannot
// reach it. Joined the way every other multi-valued worker startup attribute
// is (see the "queues" attribute).
func (component preclaimReadinessComponent) logRefusal(
	ctx context.Context, latest health.Readiness, reason string, attempt int, elapsed time.Duration,
) {
	if component.logger == nil {
		return
	}
	component.logger.ErrorContext(
		ctx,
		"preclaim readiness refused",
		"error_category", "dependency_unavailable",
		"failed_checks", strings.Join(latest.Failed, ","),
		"failed_causes", failedCauses(latest),
		"reason", reason,
		"attempts", attempt,
		"elapsed", elapsed.String(),
	)
}

// logRetry reports one non-terminal attempt: the failing checks all timed
// out and the retry budget is not yet spent, so Start is about to wait and
// try again. Logged at warn, not error, because this is the expected shape
// of a roll storm, not a failure an operator needs to act on unless it keeps
// recurring until the budget is exhausted (see logRefusal above).
func (component preclaimReadinessComponent) logRetry(
	ctx context.Context, latest health.Readiness, attempt int, elapsed, wait time.Duration,
) {
	if component.logger == nil {
		return
	}
	component.logger.WarnContext(
		ctx,
		"preclaim readiness timed out, retrying",
		"error_category", "dependency_unavailable",
		"failed_checks", strings.Join(latest.Failed, ","),
		"failed_causes", failedCauses(latest),
		"attempt", attempt,
		"elapsed", elapsed.String(),
		"retry_in", wait.String(),
	)
}

// failedCauses names each failed check with its bounded failure class ("name=timeout"), sorted by
// check name: the readiness detail an exit needs when the HTTP surface that would show it is never
// served (CHAOS-6955). At rev 191 the refusal named four failed checks and nothing said which of them
// had failed as a hard error rather than a timeout -- the only reason preclaim-readiness exits on
// attempt 1 instead of retrying.
func failedCauses(readiness health.Readiness) string {
	causes := make([]string, 0, len(readiness.Checks))
	for _, check := range readiness.Checks {
		if check.Failed {
			causes = append(causes, check.Name+"="+check.Cause)
		}
	}
	return strings.Join(causes, ",")
}

func (preclaimReadinessComponent) Shutdown(context.Context) error { return nil }
