package workerservice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

func formatQueueBudgets(budgets []jobruntime.QueueBudget) string {
	values := make([]string, 0, len(budgets))
	for _, budget := range budgets {
		values = append(values, fmt.Sprintf("%s=%d", budget.Queue, budget.MaxWorkers))
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}

// githubProjectsV2StartupReadiness implements CHAOS-3506's one warning-only
// D18 bridge. It first executes the existing domain authorization check (which
// proves migration 0088's snapshot-table posture without selecting Alembic
// state), then asks whether any enabled integration owns the durable target
// key. The environment value itself is never logged or read by the hot route.
func githubProjectsV2StartupReadiness(
	database workerDatabase,
	logger *slog.Logger,
) health.CheckFunc {
	if logger == nil {
		logger = slog.Default()
	}
	var warned sync.Once
	return func(ctx context.Context) error {
		orphaned, err := githubProjectsV2EnvironmentNeedsStartupWarning(
			ctx,
			func(ctx context.Context) (bool, error) {
				if database == nil {
					return false, errWorkerDependencyUnavailable
				}
				// Keep migration/least-privilege verification ahead of the
				// advisory query. DomainReady intentionally reaches only
				// postgres.CheckDomainAuthorization, never public.alembic_version.
				if err := database.DomainReady(ctx); err != nil {
					return false, errWorkerDependencyUnavailable
				}
				reader, ok := database.(githubProjectsV2DurableConfigReader)
				if !ok {
					return false, errWorkerDependencyUnavailable
				}
				return reader.GitHubProjectsV2Configured(ctx)
			},
		)
		if err != nil {
			return errWorkerDependencyUnavailable
		}
		if orphaned {
			warned.Do(func() {
				logger.Warn(
					"GITHUB_PROJECTS_V2 is set but no enabled GitHub integration has durable github_projects_v2 configuration; Go ignores the environment setting",
					"environment", "GITHUB_PROJECTS_V2",
				)
			})
		}
		return nil
	}
}

func composeWorkerFamily(existing, additional workerFamily) (workerFamily, error) {
	result := workerFamily{
		handlers:   append([]jobruntime.HandlerSpec(nil), existing.handlers...),
		queues:     append([]jobruntime.QueueBudget(nil), existing.queues...),
		cleanups:   append([]func() error(nil), existing.cleanups...),
		ownedKinds: append([]string(nil), existing.ownedKinds...),
	}
	if len(existing.metricsSource) > 0 {
		result.metricsSource = make(map[string]health.MetricsSource, len(existing.metricsSource)+len(additional.metricsSource))
		for name, source := range existing.metricsSource {
			result.metricsSource[name] = source
		}
	}
	result.cleanups = append(result.cleanups, additional.cleanups...)
	for name, source := range additional.metricsSource {
		if result.metricsSource == nil {
			result.metricsSource = make(map[string]health.MetricsSource, len(additional.metricsSource))
		}
		if _, duplicate := result.metricsSource[name]; duplicate {
			// Two families both naming the SAME metrics fragment would
			// silently drop one of them at registration; fail closed instead.
			// Two DIFFERENT names from two different families is the normal,
			// supported case (CHAOS-4586) -- each gets its own registry slot.
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		result.metricsSource[name] = source
	}
	seen := make(map[string]struct{}, len(result.handlers)+len(additional.handlers))
	for _, handler := range result.handlers {
		if handler.Kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[handler.Kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[handler.Kind] = struct{}{}
	}
	for _, handler := range additional.handlers {
		if handler.Kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[handler.Kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[handler.Kind] = struct{}{}
		result.handlers = append(result.handlers, handler)
	}
	// ownedKinds share the kind namespace with handlers: a kind may be claimed
	// exactly once across all families, whether it is reported as a handler
	// spec or registered directly. Fail closed on any overlap so a duplicate
	// registration surfaces here rather than as a River duplicate-kind panic.
	for _, kind := range result.ownedKinds {
		if kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[kind] = struct{}{}
	}
	for _, kind := range additional.ownedKinds {
		if kind == "" {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		if _, duplicate := seen[kind]; duplicate {
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		seen[kind] = struct{}{}
		result.ownedKinds = append(result.ownedKinds, kind)
	}
	queues := make(map[string]struct{}, len(result.queues)+len(additional.queues))
	for _, queue := range result.queues {
		queues[queue.Queue] = struct{}{}
	}
	for _, queue := range additional.queues {
		if _, duplicate := queues[queue.Queue]; duplicate {
			// Two families cannot both own one queue's worker budget: the
			// deployment manifest budgets each queue exactly once.
			return workerFamily{}, errWorkerDependencyUnavailable
		}
		queues[queue.Queue] = struct{}{}
		result.queues = append(result.queues, queue)
	}
	return result, nil
}

func closeWorkerFamily(family workerFamily) error {
	var closeErrors []error
	for index := len(family.cleanups) - 1; index >= 0; index-- {
		if family.cleanups[index] == nil {
			continue
		}
		if err := family.cleanups[index](); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}
	return errors.Join(closeErrors...)
}

func queueSelected(queues []string, target string) bool {
	for _, queue := range queues {
		if queue == target {
			return true
		}
	}
	return false
}

func anyQueueSelected(queues []string, targets ...string) bool {
	for _, target := range targets {
		if queueSelected(queues, target) {
			return true
		}
	}
	return false
}

func selectedQueueBudgets(queues, targets []string, concurrency map[string]int) []jobruntime.QueueBudget {
	selected := make([]jobruntime.QueueBudget, 0, len(targets))
	for _, queue := range targets {
		if queueSelected(queues, queue) {
			selected = append(selected, jobruntime.QueueBudget{
				Queue: queue, MaxWorkers: concurrency[queue],
			})
		}
	}
	return selected
}

// providerRouteSwitchesReady asserts the serving plane agrees with itself.
//
// CHAOS-4054 removed the route enablement plane: capability is always on in the
// binary, so there is no per-route switch to reconcile against the registry.
// What remains is the -Q topology contract — a process that selected the
// provider-unit queue must actually have constructed the provider-sync runtime
// (and validated the work-item runtime config it captures), or it consumes a
// queue whose units nothing can execute.
func providerRouteSwitchesReady(
	cfg config.Config,
	runtimeConstructed *bool,
) health.CheckFunc {
	if !queueSelected(cfg.Queues, providerUnitQueue) {
		return func(context.Context) error { return nil }
	}
	return func(context.Context) error {
		// The same helper feeds the production BuildExecutor closure below.
		// Ambient STATUS_MAPPING_PATH is rejected before either side opens a
		// provider connection (D19).
		if _, err := workItemsRuntimeConfigFrom(cfg); err != nil {
			return errWorkerDependencyUnavailable
		}
		if runtimeConstructed == nil || !*runtimeConstructed {
			return errWorkerDependencyUnavailable
		}
		return nil
	}
}
