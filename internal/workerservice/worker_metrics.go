package workerservice

import (
	"context"
	"io"
	"log/slog"
	"sort"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
	"github.com/full-chaos/dev-health-ops/internal/providersync"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/syncdispatchruntime"
)

type workerMetricsSource struct {
	collector              *jobruntime.MetricsCollector
	database               workerDatabase
	queueTelemetry         queueTelemetrySampler
	queueTelemetryRequired bool
}

func (source workerMetricsSource) WritePrometheus(output io.Writer) error {
	if source.collector == nil {
		return errWorkerDependencyUnavailable
	}
	if source.database != nil {
		domain, queueControl := source.database.PoolSaturation()
		if err := source.collector.SetDatabasePoolSaturation("domain", domain); err != nil {
			return err
		}
		if err := source.collector.SetDatabasePoolSaturation("queue_control", queueControl); err != nil {
			return err
		}
	}
	if source.queueTelemetryRequired {
		if source.queueTelemetry == nil {
			return errWorkerDependencyUnavailable
		}
		snapshot, err := source.queueTelemetry.Snapshot(context.Background())
		if err != nil {
			return errWorkerDependencyUnavailable
		}
		for _, job := range snapshot.Jobs {
			if err := source.collector.SetJobsAvailable(jobruntime.JobLabels{
				Queue: job.Queue,
				Kind:  job.Kind,
			}, job.Available); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.Queues {
			if err := source.collector.SetJobOldestAge(queue.Queue, queue.OldestAvailableAge); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.QueueStates {
			if err := source.collector.SetJobsScheduled(queue.Queue, queue.Scheduled); err != nil {
				return err
			}
			if err := source.collector.SetJobsRetryable(queue.Queue, queue.Retryable); err != nil {
				return err
			}
		}
		for _, queue := range snapshot.QueueCapacities {
			if err := source.collector.SetExecutionSaturation(queue.Queue, queue.Saturation); err != nil {
				return err
			}
		}
	}
	return source.collector.WritePrometheus(output)
}

func (dependencies *workerDependencies) buildQueueTelemetry(
	cfg config.Config,
	queueBudgets []jobruntime.QueueBudget,
	descriptors []jobruntime.Descriptor,
	sources workerDependencySources,
) {
	if len(descriptors) == 0 || len(queueBudgets) == 0 {
		return
	}
	dependencies.queueTelemetryRequired = true
	if dependencies.databaseErr != nil || dependencies.database == nil || dependencies.instanceID == "" {
		dependencies.queueTelemetryErr = errWorkerDependencyUnavailable
		return
	}
	queues := make([]riverstore.QueueTelemetryQueue, 0, len(queueBudgets))
	for _, queue := range queueBudgets {
		queues = append(queues, riverstore.QueueTelemetryQueue{Name: queue.Queue, MaxWorkers: queue.MaxWorkers})
	}
	jobs := make([]riverstore.QueueTelemetryJob, 0, len(descriptors))
	for _, descriptor := range descriptors {
		jobs = append(jobs, riverstore.QueueTelemetryJob{
			Queue:             descriptor.Queue,
			Kind:              descriptor.Kind,
			SupportedVersions: append([]int(nil), descriptor.SupportedVersions...),
		})
	}
	dependencies.queueTelemetry, dependencies.queueTelemetryErr = dependencies.database.NewQueueTelemetrySampler(
		riverstore.QueueTelemetryConfig{
			Schema: cfg.RiverDatabaseSchema,
			// CHAOS-5615: previously unset, so every deploy silently ran on
			// riverstore's own hardcoded 2s default regardless of any
			// operator-configured budget -- the prod incident's
			// --health-check-timeout=10s workaround had NO effect on this
			// query's own timeout without this wire-up.
			QueryTimeout: cfg.QueueTelemetryTimeout,
			ClientID:     dependencies.instanceID,
			Queues:       queues,
			Jobs:         jobs,
			Occupants:    nonRegistryQueueOccupants(queueBudgets),
		},
	)
	// CHAOS-6934: prove the queued contract versions at construction, before the first probe.
	dependencies.contractVersionsOptions = postgres.PostureCheckOptions{RunTimeout: cfg.QueueTelemetryTimeout, Logger: slog.Default()}
	if dependencies.queueTelemetryErr == nil && dependencies.queueTelemetry != nil {
		dependencies.contractVersionsProbe.Warm(
			"queued_contract_versions", dependencies.contractVersionsRun, dependencies.contractVersionsOptions,
		)
	}
}

// nonRegistryQueueOccupants is the second half of "who may legitimately have
// rows in the selected River queues". The first half is the bounded jobs
// registry, already projected into Jobs above from
// jobruntime.Registry.SelectedQueues.
//
// river.river_job is shared by two route planes that are deliberately distinct:
// worker_job_routes governs the bounded registry kinds, and
// sync_dispatch_transport_routes governs the coordinator kinds, which carry no
// registry descriptor at all (see syncdispatchruntime.RegisterWorkers). Nothing
// merges them, and nothing should -- the sync-dispatch kinds are outside the
// registry until CUT-10 brings them in, and giving dispatch_sync_run a
// registry entry today would additionally subject it to registry startup
// validation, which is precisely the coverage this binary does NOT report for
// it. So the reader unions the planes instead of the planes being merged.
//
// The union is derived, not enumerated: the occupancy comes from
// syncdispatchruntime.RiverQueueOccupancy(), which is itself derived from the
// frozen contract kinds. Adding one registry line for dispatch_sync_run would
// have fixed exactly one kind and left the next one to trip the same wire
// (CHAOS-3938).
func nonRegistryQueueOccupants(queueBudgets []jobruntime.QueueBudget) []riverstore.QueueTelemetryOccupant {
	selected := make(map[string]struct{}, len(queueBudgets))
	for _, budget := range queueBudgets {
		selected[budget.Queue] = struct{}{}
	}
	occupants := make([]riverstore.QueueTelemetryOccupant, 0, len(queueBudgets))
	for _, occupancy := range syncdispatchruntime.RiverQueueOccupancy() {
		if _, ok := selected[occupancy.Queue]; !ok {
			continue
		}
		occupants = append(occupants, riverstore.QueueTelemetryOccupant{
			Queue:             occupancy.Queue,
			Kind:              occupancy.Kind,
			SupportedVersions: append([]int(nil), occupancy.SupportedVersions...),
		})
	}
	return occupants
}

func buildWorkerMetrics(
	ctx context.Context,
	cfg config.Config,
	runtimeRegistry *jobruntime.Registry,
) (*jobruntime.MetricsCollector, error) {
	dimensions := jobruntime.MetricDimensions{}
	if runtimeRegistry != nil {
		derived, err := jobruntime.DimensionsForQueues(
			runtimeRegistry, cfg.Queues, nil,
			budgetDimensionsForQueues(cfg.Queues), syncLeaseDimensionsForQueues(cfg.Queues),
			concurrencyBudgetDimensionsForQueues(runtimeRegistry, cfg.Queues),
		)
		if err != nil {
			return nil, err
		}
		dimensions = derived
	}
	collector, err := jobruntime.NewMetricsCollector(dimensions)
	if err != nil {
		return nil, err
	}
	build := version.Current(cfg.Service)
	if err := jobruntime.RegisterRuntime(ctx, collector, jobruntime.RuntimeInfo{
		Version: build.Version,
		Commit:  build.Commit,
	}); err != nil {
		return nil, err
	}
	return collector, nil
}

func concurrencyBudgetDimensionsForQueues(registry *jobruntime.Registry, queues []string) []jobruntime.ConcurrencyBudgetLabels {
	if registry == nil {
		return nil
	}
	descriptors, err := registry.SelectedQueues(queues)
	if err != nil {
		return nil
	}
	seen := make(map[jobruntime.ConcurrencyBudgetLabels]struct{})
	var labels []jobruntime.ConcurrencyBudgetLabels
	for _, descriptor := range descriptors {
		if descriptor.ConcurrencyScope != "fleet" && descriptor.ConcurrencyScope != "organization" {
			continue
		}
		label := jobruntime.ConcurrencyBudgetLabels{Kind: descriptor.Kind, Scope: descriptor.ConcurrencyScope}
		if _, ok := seen[label]; ok {
			continue
		}
		seen[label] = struct{}{}
		labels = append(labels, label)
	}
	sort.Slice(labels, func(i, j int) bool {
		if labels[i].Kind == labels[j].Kind {
			return labels[i].Scope < labels[j].Scope
		}
		return labels[i].Kind < labels[j].Kind
	})
	return labels
}

// syncLeaseDimensionsForQueues registers the frozen provider/dataset matrix
// (providersync.MatrixProviders + Capabilities, TRD §10.1) as the bounded
// worker_sync_lease_expired_total dimension set. Only a process that selects
// the provider-unit queue constructs the handler that can observe a recovered
// claim, so other queue selections keep an empty, harmless set. The matrix is static
// deployment configuration, not runtime or tenant data, so this stays well
// under maxMetricSyncLeases regardless of which providers are feature-flag
// enabled today.
func syncLeaseDimensionsForQueues(queues []string) []jobruntime.SyncLeaseLabels {
	if !queueSelected(queues, providerUnitQueue) {
		return nil
	}
	var labels []jobruntime.SyncLeaseLabels
	for _, provider := range providersync.MatrixProviders() {
		for _, capability := range providersync.Capabilities(provider) {
			labels = append(labels, jobruntime.SyncLeaseLabels{
				Provider: capability.Provider, DatasetFamily: capability.Dataset,
			})
		}
	}
	return labels
}

// budgetDimensionsForQueues registers the same frozen provider matrix, paired
// with providersync's three static cost classes, as the bounded
// worker_budget_wait_seconds dimension set. Only a process selecting the
// provider-unit queue builds an executor that acquires a provider cost budget.
func budgetDimensionsForQueues(queues []string) []jobruntime.BudgetLabels {
	if !queueSelected(queues, providerUnitQueue) {
		return nil
	}
	costClasses := []providersync.CostClass{
		providersync.CostLight, providersync.CostMedium, providersync.CostHeavy,
	}
	var labels []jobruntime.BudgetLabels
	for _, provider := range providersync.MatrixProviders() {
		for _, costClass := range costClasses {
			labels = append(labels, jobruntime.BudgetLabels{
				Provider: provider, CostClass: string(costClass),
			})
			// The GitHub tests/cicd artifact prefetch waits on its class's own sub-budget (CHAOS-14542): an
			// unregistered class would be dropped from the histogram.
			if prefetch, ok := providersync.PrefetchBudgetCostClass(costClass); ok && provider == "github" {
				labels = append(labels, jobruntime.BudgetLabels{Provider: provider, CostClass: string(prefetch)})
			}
		}
	}
	return labels
}
