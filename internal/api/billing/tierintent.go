package billing

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
)

// TierIntentDelivery: red stub (the webhooks still write the tier).
type TierIntentDelivery interface {
	Deliver(ctx context.Context, org uuid.UUID, seq int64) (tierintent.Outcome, error)
}

func (h handlers) inTxDelivering(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	return h.inTxFunc(ctx, func(tx pgx.Tx) error { return fn(ctx, tx) })
}
