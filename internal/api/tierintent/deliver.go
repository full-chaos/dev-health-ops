package tierintent

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
)

const (
	// LoopInterval is the delivery loop's period: an intent the writer's own delivery missed applies within it.
	LoopInterval = 30 * time.Second
	backoffBase  = 30 * time.Second
	backoffCap   = 10 * time.Minute
	loopOrgs     = 500
)

// Pool is go-api's pool as the delivery uses it (*pgxpool.Pool satisfies it).
type Pool interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Outcome is where one recorded intent stands after its writer's delivery.
type Outcome int

const (
	// Pending: not delivered yet (auth-service unreachable, a backoff, or another deliverer holds the organization);
	// the loop delivers it.
	Pending Outcome = iota
	// Applied: auth-service answered for it (applied, or stale because a newer intent was already applied).
	Applied
	// DeadLettered: auth-service refused it, or an older intent of the organization, so it is not applied until an
	// operator acts.
	DeadLettered
)

// Deliverer sends the organizations' pending intents to auth-service, oldest first per organization, from the writers
// (after their commit) and from its loop.
type Deliverer struct {
	pool    Pool
	applier orgreactivate.TierApplier
	logger  *slog.Logger
	now     func() time.Time

	cancel context.CancelFunc
	done   chan struct{}
}

// NewDeliverer builds the delivery over go-api's pool and auth-service's tier route.
func NewDeliverer(pool Pool, applier orgreactivate.TierApplier, logger *slog.Logger) *Deliverer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Deliverer{pool: pool, applier: applier, logger: logger, now: time.Now}
}

// WithClock sets the delivery's clock (the backoff reads it).
func (d *Deliverer) WithClock(now func() time.Time) *Deliverer {
	d.now = now
	return d
}

var (
	pendingGauge, deadLetteredGauge atomic.Int64

	deliveryFailures = func() metric.Int64Counter {
		meter := otel.Meter("github.com/full-chaos/dev-health-ops/internal/api/tierintent")
		counter, err := meter.Int64Counter("devhealth_api_org_tier_intent_delivery_failures_total",
			metric.WithDescription("Tier intents auth-service did not apply at one send, by class: transient (retried after a backoff) or permanent (dead-lettered)."))
		if err != nil {
			counter, _ = otel.GetMeterProvider().Meter("noop").Int64Counter("devhealth_api_org_tier_intent_delivery_failures_total")
		}
		return counter
	}()
	_ = registerGauges(otel.Meter("github.com/full-chaos/dev-health-ops/internal/api/tierintent"))
)

// registerGauges registers the backlog gauges. They are 0 until a delivery loop has counted: with the switch off they
// stay 0, which says nothing about a backlog (there is no queue in use), not that one is healthy.
func registerGauges(meter metric.Meter) error {
	if _, err := meter.Int64ObservableGauge("devhealth_api_org_tier_intents_pending",
		metric.WithDescription("Tier intents not yet delivered to auth-service and not dead-lettered, at the last loop pass; 0 with AUTH_ORG_WRITES_OWNED off."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(pendingGauge.Load())
			return nil
		})); err != nil {
		return err
	}
	_, err := meter.Int64ObservableGauge("devhealth_api_org_tier_intents_dead_lettered",
		metric.WithDescription("Tier intents auth-service refused (dead-lettered, holding their organization's later intents), at the last loop pass; 0 with AUTH_ORG_WRITES_OWNED off."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(deadLetteredGauge.Load())
			return nil
		}))
	return err
}

const (
	// oldestSQL locks the organization's oldest undelivered intent; another deliverer holding it makes it no row, so
	// one deliverer at a time sends an organization's intents, in order.
	oldestSQL = `SELECT id, intent_seq, tier, managed_by, source, attempts, dead_lettered_at IS NOT NULL, next_attempt_at
	FROM organization_tier_intents WHERE org_id = $1 AND delivered_at IS NULL
	AND intent_seq = (SELECT min(intent_seq) FROM organization_tier_intents WHERE org_id = $1 AND delivered_at IS NULL)
	FOR UPDATE SKIP LOCKED`
	deliveredSQL  = `UPDATE organization_tier_intents SET delivered_at = $2, attempts = attempts + 1, next_attempt_at = NULL, last_error_class = NULL WHERE id = $1`
	deadLetterSQL = `UPDATE organization_tier_intents SET dead_lettered_at = $2, attempts = attempts + 1, next_attempt_at = NULL, last_error_class = $3 WHERE id = $1`
	retryLaterSQL = `UPDATE organization_tier_intents SET attempts = attempts + 1, next_attempt_at = $2, last_error_class = $3 WHERE id = $1`
	outcomeSQL    = `SELECT i.delivered_at IS NOT NULL, i.dead_lettered_at IS NOT NULL OR EXISTS (SELECT 1 FROM organization_tier_intents o
	WHERE o.org_id = i.org_id AND o.intent_seq < i.intent_seq AND o.delivered_at IS NULL AND o.dead_lettered_at IS NOT NULL)
	FROM organization_tier_intents i WHERE i.org_id = $1 AND i.intent_seq = $2`
	// dueOrgsSQL filters each organization's head (the intent step sends) after it picks it, so an organization held by a
	// dead letter or a backoff takes no place in the batch, also with a due intent behind its head.
	dueOrgsSQL = `SELECT org_id FROM (SELECT DISTINCT ON (org_id) org_id, created_at, dead_lettered_at, next_attempt_at
	FROM organization_tier_intents WHERE delivered_at IS NULL ORDER BY org_id, intent_seq) heads
	WHERE dead_lettered_at IS NULL AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
	ORDER BY created_at, org_id LIMIT $2`
	backlogSQL = `SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL), count(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
	FROM organization_tier_intents WHERE delivered_at IS NULL`
)

// Deliver sends the organization's pending intents (DeliverOrg) and says where the intent seq stands after it.
func (d *Deliverer) Deliver(ctx context.Context, org uuid.UUID, seq int64) (Outcome, error) {
	if err := d.DeliverOrg(ctx, org); err != nil {
		return Pending, err
	}
	var delivered, dead bool
	if err := d.pool.QueryRow(ctx, outcomeSQL, org, seq).Scan(&delivered, &dead); err != nil {
		return Pending, err
	}
	switch {
	case delivered:
		return Applied, nil
	case dead:
		return DeadLettered, nil
	}
	return Pending, nil
}

// DeliverOrg sends the organization's undelivered intents in sequence order and stops at the first one it cannot
// send: dead-lettered, waiting out a backoff, held by another deliverer, or not applied at this send. An error is a
// store failure; a refusal or an outage of auth-service is recorded on the intent, not returned.
func (d *Deliverer) DeliverOrg(ctx context.Context, org uuid.UUID) error {
	for {
		more, err := d.step(ctx, org)
		if err != nil || !more {
			return err
		}
	}
}

func (d *Deliverer) step(ctx context.Context, org uuid.UUID) (bool, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var id int64
	var intent orgreactivate.TierIntent
	var attempts int
	var dead bool
	var next *time.Time
	switch err := tx.QueryRow(ctx, oldestSQL, org).Scan(&id, &intent.IntentSeq, &intent.Tier, &intent.ManagedBy, &intent.Source, &attempts, &dead, &next); {
	case errors.Is(err, pgx.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	now := d.now().UTC()
	if dead || (next != nil && next.After(now)) {
		return false, nil
	}
	_, sendErr := d.applier.TierApply(ctx, org, intent)
	var refused *orgreactivate.TierRefusedError
	switch {
	case sendErr == nil:
		_, err = tx.Exec(ctx, deliveredSQL, id, now)
	case errors.As(sendErr, &refused) && refused.Permanent():
		_, err = tx.Exec(ctx, deadLetterSQL, id, now, errorClass(sendErr))
		deliveryFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("class", "permanent")))
		d.logger.WarnContext(ctx, "tier intent dead-lettered: auth-service refused it; the organization's later intents wait behind it",
			"org_id", org.String(), "intent_seq", intent.IntentSeq, "error_class", errorClass(sendErr))
	default:
		_, err = tx.Exec(ctx, retryLaterSQL, id, now.Add(backoff(attempts)), errorClass(sendErr))
		deliveryFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("class", "transient")))
		d.logger.WarnContext(ctx, "tier intent not delivered; it is sent again after a backoff",
			"org_id", org.String(), "intent_seq", intent.IntentSeq, "error_class", errorClass(sendErr), "attempts", attempts+1)
	}
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return sendErr == nil, nil
}

// backoff is the wait after a transient failure of an intent that failed attempts times before: 30 s doubling, at
// most 10 min.
func backoff(attempts int) time.Duration {
	if attempts >= 5 {
		return backoffCap
	}
	return min(backoffBase<<attempts, backoffCap)
}

// errorClass names a failed send for the intent row and the log: never the answer text.
func errorClass(err error) string {
	var refused *orgreactivate.TierRefusedError
	switch {
	case errors.As(err, &refused):
		switch refused.Status {
		case 400:
			return "refused_400"
		case 403:
			return "refused_403"
		case 404:
			if errors.Is(err, orgreactivate.ErrNotFound) {
				return "refused_404_organization_not_found"
			}
			return "refused_404_not_mounted"
		case 409:
			return "refused_409"
		case 429:
			return "refused_429"
		}
		return "refused_other"
	case errors.Is(err, orgreactivate.ErrUnavailable):
		return "unavailable"
	}
	return "other"
}

// Name is the lifecycle component name.
func (d *Deliverer) Name() string { return "organization-tier-intent-delivery" }

// Start runs a pass now and then every LoopInterval.
func (d *Deliverer) Start(ctx context.Context) error {
	ctx, d.cancel = context.WithCancel(ctx)
	d.done = make(chan struct{})
	go func() {
		defer close(d.done)
		ticker := time.NewTicker(LoopInterval)
		defer ticker.Stop()
		for {
			d.Pass(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return nil
}

// Shutdown stops the loop and waits for a running pass, until ctx ends.
func (d *Deliverer) Shutdown(ctx context.Context) error {
	if d.cancel == nil {
		return nil
	}
	d.cancel()
	select {
	case <-d.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Pass delivers once every organization whose oldest undelivered intent is due, then counts the backlog for the
// gauges. A store failure ends the pass with one WARN line; the next pass starts over.
func (d *Deliverer) Pass(ctx context.Context) {
	orgs, err := d.dueOrgs(ctx)
	for _, org := range orgs {
		if err != nil {
			break
		}
		err = d.DeliverOrg(ctx, org)
	}
	if err == nil {
		var pending, dead int64
		if err = d.pool.QueryRow(ctx, backlogSQL).Scan(&pending, &dead); err == nil {
			pendingGauge.Store(pending)
			deadLetteredGauge.Store(dead)
		}
	}
	if err != nil && ctx.Err() == nil {
		d.logger.WarnContext(ctx, "tier intent delivery pass stopped on a store failure", "error", err.Error())
	}
}

func (d *Deliverer) dueOrgs(ctx context.Context) ([]uuid.UUID, error) {
	rows, err := d.pool.Query(ctx, dueOrgsSQL, d.now().UTC(), loopOrgs)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}
