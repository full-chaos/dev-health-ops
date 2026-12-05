package admin

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
)

// TierIntentDelivery sends an organization's tier intents to auth-service (AUTH_ORG_WRITES_OWNED).
type TierIntentDelivery interface {
	Deliver(ctx context.Context, org uuid.UUID, seq int64) (tierintent.Outcome, error)
}

// errTierNotApplied: auth-service refused the admin tier intent (or an older intent of the organization), so the
// recorded change is not applied; the PATCH answers 503, never a silent success.
var errTierNotApplied = errors.New("admin: tier change recorded but not applied")

// tierNotAppliedText is the 503 detail of errTierNotApplied.
const tierNotAppliedText = "Tier change recorded but not applied"
