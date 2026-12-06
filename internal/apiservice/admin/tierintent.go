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

// recordAdminTierIntent records the admin tier intent of a PATCH: managed_by is stripe for community, manual for any
// other tier (as updateOrganization derives it). A tier and managed_by equal to the effective ones record nothing; the
// seq returned is then the organization's newest pending intent as the same state read saw it (0 with none), so the
// caller answers for it. A nonzero seq is one the fold leaves at tier. An actual tier change keeps an existing
// org_licenses row in lockstep, in the same transaction. found is false with no organization row.
func (s pgStore) recordAdminTierIntent(ctx context.Context, id uuid.UUID, tier string) (seq int64, found bool, err error) {
	managedBy := "stripe"
	if tier != "community" {
		managedBy = "manual"
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	state, err := tierintent.Begin(ctx, tx, id)
	if err != nil || !state.Found {
		return 0, false, err
	}
	tierChanged := state.Tier == nil || tier != *state.Tier
	if !tierChanged && state.ManagedBy != nil && managedBy == *state.ManagedBy {
		return state.NewestPending, true, nil
	}
	now := s.now().UTC()
	if seq, err = tierintent.Record(ctx, tx, id, tier, &managedBy, tierintent.SourceAdmin, now); err != nil {
		return 0, false, err
	}
	if tierChanged {
		if _, err := tx.Exec(ctx, `UPDATE org_licenses SET tier = $2, managed_by = $3, updated_at = $4 WHERE org_id = $1`,
			id, tier, managedBy, now); err != nil {
			return 0, false, err
		}
	}
	return seq, true, tx.Commit(ctx)
}
