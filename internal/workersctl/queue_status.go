package workersctl

import (
	"context"
	"errors"
	"slices"
	"sort"

	"github.com/full-chaos/dev-health-ops/internal/deploymentcontract"
	"github.com/full-chaos/dev-health-ops/internal/joboperator"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
)

type streamProfileStatus struct {
	Profile          string `json:"profile"`
	Owner            string `json:"owner"`
	EnabledByDefault bool   `json:"enabled_by_default"`
	MinReplicas      int    `json:"min_replicas"`
	MaxReplicas      int    `json:"max_replicas"`
}

// workerQueueStatus is the operator view for a River worker group and its
// explicit canonical queue set. Stream runners keep profile-based commands.
type workerQueueStatus struct {
	Group                string   `json:"group"`
	Queues               []string `json:"queues"`
	ConfiguredInManifest bool     `json:"configured_in_manifest"`
	DesiredReplicas      int      `json:"desired_replicas"`
	LiveReplicas         int      `json:"live_replicas"`
	MaxReplicas          int      `json:"max_replicas"`
	QueueBacklog         int64    `json:"queue_backlog"`
	ActiveJobs           int64    `json:"active_jobs"`
	DrainState           string   `json:"drain_state"`
}

type workerQueueStatusSource interface {
	Status(context.Context) (workerQueueStatusResponse, error)
}

type workerQueueStatusSourceFunc func(context.Context) (workerQueueStatusResponse, error)

func (source workerQueueStatusSourceFunc) Status(ctx context.Context) (workerQueueStatusResponse, error) {
	return source(ctx)
}

type streamStatusResponse struct {
	DeploymentState string                `json:"deployment_state"`
	Profiles        []streamProfileStatus `json:"profiles"`
}

type workerQueueStatusResponse struct {
	DeploymentState  string                       `json:"deployment_state"`
	ConnectionBudget workerConnectionBudgetStatus `json:"connection_budget"`
	Groups           []workerQueueStatus          `json:"groups"`
}

type connectionBudgetStatus struct {
	Used     int `json:"used"`
	Limit    int `json:"limit"`
	Headroom int `json:"headroom"`
}

type workerConnectionBudgetStatus struct {
	QueueSession       connectionBudgetStatus `json:"queue_session"`
	CoordinatorSession connectionBudgetStatus `json:"coordinator_session"`
	DomainTransaction  connectionBudgetStatus `json:"domain_transaction"`
	Server             connectionBudgetStatus `json:"server"`
}

type manifestQueueStatusSource struct {
	service   *joboperator.Service
	principal joboperator.Principal
	manifest  deploymentcontract.Manifest
	budget    deploymentcontract.BudgetSummary
	presence  func(context.Context) ([]jobruntime.WorkerPresenceSummary, error)
}

func (source manifestQueueStatusSource) Status(ctx context.Context) (workerQueueStatusResponse, error) {
	if source.service == nil || source.presence == nil {
		return workerQueueStatusResponse{}, errors.New("queue status source is unavailable")
	}
	presenceRows, err := source.presence(ctx)
	if err != nil {
		return workerQueueStatusResponse{}, err
	}
	presence := make(map[string]jobruntime.WorkerPresenceSummary, len(presenceRows))
	for _, summary := range presenceRows {
		if _, duplicate := presence[summary.WorkerGroup]; duplicate {
			return workerQueueStatusResponse{}, errors.New("duplicate worker presence summary")
		}
		presence[summary.WorkerGroup] = summary
	}
	groups := make([]workerQueueStatus, 0, len(source.manifest.Processes)+len(presence))
	appendGroup := func(group string, queues []string, summary *jobruntime.WorkerPresenceSummary, desired, maximum int, configured bool) error {
		queueSummaries, err := source.service.Queues(ctx, source.principal, group, queues)
		if err != nil {
			return err
		}
		status := workerQueueStatus{
			Group: group, Queues: append([]string(nil), queues...),
			ConfiguredInManifest: configured,
			DesiredReplicas:      desired, MaxReplicas: maximum, DrainState: "inactive",
		}
		if summary != nil {
			status.LiveReplicas = summary.Live
			if summary.Draining > 0 {
				status.DrainState = "draining"
			} else {
				status.DrainState = "active"
			}
		}
		for _, queue := range queueSummaries {
			status.QueueBacklog += queue.Available + queue.Retryable + queue.Scheduled
			status.ActiveJobs += queue.Running
			if queue.Paused {
				status.DrainState = "draining"
			}
		}
		groups = append(groups, status)
		return nil
	}
	for _, process := range source.manifest.Processes {
		if process.Runtime != "river" {
			continue
		}
		if len(process.Queues) == 0 {
			return workerQueueStatusResponse{}, errors.New("river process is missing explicit queues")
		}
		queues := append([]string(nil), process.Queues...)
		var live *jobruntime.WorkerPresenceSummary
		if summary, ok := presence[process.Name]; ok {
			if !slices.Equal(summary.Queues, queues) {
				return workerQueueStatusResponse{}, errors.New("worker presence queue set differs from the deployment manifest")
			}
			live = &summary
			delete(presence, process.Name)
		}
		if err := appendGroup(process.Name, queues, live, process.DesiredReplicas, process.MaxReplicas, true); err != nil {
			return workerQueueStatusResponse{}, err
		}
	}
	customGroups := make([]string, 0, len(presence))
	for group := range presence {
		customGroups = append(customGroups, group)
	}
	sort.Strings(customGroups)
	for _, group := range customGroups {
		summary := presence[group]
		if err := appendGroup(group, summary.Queues, &summary, 0, 0, false); err != nil {
			return workerQueueStatusResponse{}, err
		}
	}
	if len(groups) == 0 {
		return workerQueueStatusResponse{}, errors.New("deployment manifest has no River worker groups")
	}
	return workerQueueStatusResponse{
		DeploymentState: string(source.manifest.DeploymentState),
		ConnectionBudget: workerConnectionBudgetStatus{
			QueueSession: connectionBudgetStatus{
				Used: source.budget.QueueSessionClientConnections,
				Limit: min(source.manifest.PostgresBudget.PgBouncerQueueSessionMaxClientConnections,
					source.manifest.PostgresBudget.PgBouncerQueueSessionPoolSize),
				Headroom: source.budget.QueueSessionHeadroom,
			},
			CoordinatorSession: connectionBudgetStatus{
				Used: source.budget.CoordinatorSessionClientConnections,
				Limit: min(source.manifest.PostgresBudget.PgBouncerCoordinatorSessionMaxClientConnections,
					source.manifest.PostgresBudget.PgBouncerCoordinatorSessionPoolSize),
				Headroom: source.budget.CoordinatorSessionHeadroom,
			},
			DomainTransaction: connectionBudgetStatus{
				Used:     source.budget.DomainTransactionClientConnections,
				Limit:    source.manifest.PostgresBudget.PgBouncerTransactionMaxClientConnections,
				Headroom: source.budget.DomainTransactionHeadroom,
			},
			Server: connectionBudgetStatus{
				Used:     source.budget.ServerConnectionFootprint,
				Limit:    source.manifest.PostgresBudget.ServerMaxConnections,
				Headroom: source.budget.ServerConnectionHeadroom,
			},
		},
		Groups: groups,
	}, nil
}
