package tierintent

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
)

const LoopInterval = 30 * time.Second

type Pool interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type Outcome int

const (
	Pending Outcome = iota
	Applied
	DeadLettered
)

// Deliverer is a red stub: it delivers nothing.
type Deliverer struct{ now func() time.Time }

func NewDeliverer(pool Pool, applier orgreactivate.TierApplier, logger *slog.Logger) *Deliverer {
	return &Deliverer{now: time.Now}
}

func (d *Deliverer) WithClock(now func() time.Time) *Deliverer { d.now = now; return d }

var pendingGauge, deadLetteredGauge atomic.Int64

func registerGauges(meter metric.Meter) error { return nil }

func (d *Deliverer) Deliver(ctx context.Context, org uuid.UUID, seq int64) (Outcome, error) {
	return Pending, nil
}

func (d *Deliverer) DeliverOrg(ctx context.Context, org uuid.UUID) error { return nil }

func backoff(attempts int) time.Duration { return 0 }

func errorClass(err error) string { return "" }

func (d *Deliverer) Name() string { return "organization-tier-intent-delivery" }

func (d *Deliverer) Start(ctx context.Context) error { return nil }

func (d *Deliverer) Shutdown(ctx context.Context) error { return nil }

func (d *Deliverer) Pass(ctx context.Context) {}
