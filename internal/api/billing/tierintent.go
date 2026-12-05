package billing

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
)

// TierIntentDelivery sends an organization's tier intents to auth-service (AUTH_ORG_WRITES_OWNED); nil (the switch
// off) keeps the webhooks' own organizations.tier write.
type TierIntentDelivery interface {
	Deliver(ctx context.Context, org uuid.UUID, seq int64) (tierintent.Outcome, error)
}

// recordedIntents collects the intents one subscription event's transaction records, for the delivery after its commit.
type recordedIntents struct{ seqs map[uuid.UUID]int64 }

type recordedIntentsKey struct{}

func withRecordedIntents(ctx context.Context) (context.Context, *recordedIntents) {
	r := &recordedIntents{seqs: map[uuid.UUID]int64{}}
	return context.WithValue(ctx, recordedIntentsKey{}, r), r
}

// tierIntentState takes the organization's intent lock and reads its effective tier columns when the switch is on;
// nil when it is off (the writer reads the row as before).
func (h handlers) tierIntentState(ctx context.Context, tx pgx.Tx, org uuid.UUID) (*tierintent.State, error) {
	if h.tierIntents == nil {
		return nil, nil
	}
	state, err := tierintent.Begin(ctx, tx, org)
	if err != nil {
		return nil, err
	}
	return &state, nil
}

// recordStripeIntent records a Stripe tier intent in the writer's transaction, in place of the organizations.tier
// write, and notes it for the delivery after the commit.
func (h handlers) recordStripeIntent(ctx context.Context, tx pgx.Tx, org uuid.UUID, tier string, now time.Time) (int64, error) {
	seq, err := tierintent.Record(ctx, tx, org, tier, nil, tierintent.SourceStripe, now)
	if r, ok := ctx.Value(recordedIntentsKey{}).(*recordedIntents); ok && err == nil {
		r.seqs[org] = seq
	}
	return seq, err
}

// deliverTierIntent sends the organization's intents after the writer's commit. A failure is the loop's to retry: the
// webhook still answers as it does today.
func (h handlers) deliverTierIntent(ctx context.Context, org uuid.UUID, seq int64) {
	if h.tierIntents == nil || seq == 0 {
		return
	}
	if _, err := h.tierIntents.Deliver(ctx, org, seq); err != nil {
		h.logger.WarnContext(ctx, "Tier intent not delivered after the webhook; the delivery loop sends it", "org_id", org.String(), "error", err.Error())
	}
}

// inTxDelivering is inTxFunc for a writer whose tier intents (recordStripeIntent under its ctx) are delivered after
// its commit.
func (h handlers) inTxDelivering(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	if h.tierIntents == nil {
		return h.inTxFunc(ctx, func(tx pgx.Tx) error { return fn(ctx, tx) })
	}
	txCtx, recorded := withRecordedIntents(ctx)
	if err := h.inTxFunc(txCtx, func(tx pgx.Tx) error { return fn(txCtx, tx) }); err != nil {
		return err
	}
	for org, seq := range recorded.seqs {
		h.deliverTierIntent(ctx, org, seq)
	}
	return nil
}
