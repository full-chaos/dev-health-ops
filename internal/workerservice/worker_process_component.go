package workerservice

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

type workerProcessComponent struct {
	components []lifecycle.Component
	budget     time.Duration
	// grace is the shutdown timeout the composition settled on (the configured
	// one, or the one derived from the selected queues when the flag is unset).
	// The lifecycle runtime is built from it (platform/shell.RuntimeShutdownTimeout).
	grace    time.Duration
	presence workerPresenceLifecycle
	// startBudget bounds how long Start retries the presence insert while the
	// domain endpoint is transiently unreachable; zero means no retry.
	startBudget time.Duration
	logger      *slog.Logger
	now         func() time.Time
	sleep       func(context.Context, time.Duration)
	jitter      func(time.Duration) time.Duration
}

type workerPresenceLifecycle interface {
	Start(context.Context) error
	BeginDrain(context.Context) error
	Shutdown(context.Context) error
	Errors() <-chan error
}

func (workerProcessComponent) Name() string                            { return "river-workers" }
func (component workerProcessComponent) ShutdownBudget() time.Duration { return component.budget }

// RequiredShutdownTimeout implements lifecycle.ShutdownTimeoutSource.
func (component workerProcessComponent) RequiredShutdownTimeout() time.Duration {
	return component.grace
}
func (component workerProcessComponent) Errors() <-chan error {
	if component.presence == nil {
		return nil
	}
	return component.presence.Errors()
}

func (component workerProcessComponent) Start(ctx context.Context) error {
	if component.presence != nil {
		if err := retryPresenceStart(ctx, component, component.presence.Start); err != nil {
			return postgres.MaskUnreachable(err)
		}
	}
	started := make([]lifecycle.Component, 0, len(component.components))
	for _, child := range component.components {
		if err := child.Start(ctx); err != nil {
			rollbackCtx := context.WithoutCancel(ctx)
			if component.budget > 0 {
				var rollbackCancel context.CancelFunc
				rollbackCtx, rollbackCancel = context.WithTimeout(rollbackCtx, component.budget)
				defer rollbackCancel()
			}
			var rollback []error
			for index := len(started) - 1; index >= 0; index-- {
				if stopErr := started[index].Shutdown(rollbackCtx); stopErr != nil {
					rollback = append(rollback, postgres.MaskUnreachable(stopErr))
				}
			}
			if component.presence != nil {
				if stopErr := component.presence.Shutdown(rollbackCtx); stopErr != nil {
					rollback = append(rollback, postgres.MaskUnreachable(stopErr))
				}
			}
			return errors.Join(postgres.MaskUnreachable(err), errors.Join(rollback...))
		}
		started = append(started, child)
	}
	return nil
}

func (component workerProcessComponent) Shutdown(ctx context.Context) error {
	var shutdownErrors []error
	if component.presence != nil {
		if err := component.presence.BeginDrain(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	results := make(chan error, len(component.components))
	for _, child := range component.components {
		go func(child lifecycle.Component) { results <- child.Shutdown(ctx) }(child)
	}
	for range component.components {
		if err := <-results; err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	if component.presence != nil {
		if err := component.presence.Shutdown(ctx); err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
	}
	return errors.Join(shutdownErrors...)
}
