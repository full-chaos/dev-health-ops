package billing

import (
	"context"
	"math/big"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// publicDefaults is the standard offer, never an organization's entitlement.
// A null limit is unlimited. A null trial means this tier has no trial.
type publicDefaults struct {
	MaxRepos        *big.Int `json:"max_repos"`
	MaxUsers        *big.Int `json:"max_users"`
	MaxWorkItems    *big.Int `json:"max_work_items"`
	BackfillDays    *big.Int `json:"backfill_days"`
	TrialDays       *big.Int `json:"trial_days"`
	PrioritySupport bool     `json:"priority_support"`
}

// Read the public subset once for the whole catalog. No organization, license
// or request identity enters this lookup.
func (h handlers) catalogDefaults(ctx context.Context, q querier, plans []*planRow) (map[string]pyjson.Value, error) {
	rows, err := q.Query(ctx, `SELECT tier, limit_key, limit_value FROM public.tier_limits
		WHERE tier IN ('community','team','enterprise')
		AND limit_key IN ('max_repos','max_users','max_work_items','backfill_days')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byTier := make(map[string][]licensing.TierLimitRow)
	for rows.Next() {
		var tier string
		var r licensing.TierLimitRow
		if err := rows.Scan(&tier, &r.Key, &r.Value); err != nil {
			return nil, err
		}
		byTier[tier] = append(byTier[tier], r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	result := make(map[string]pyjson.Value)
	for _, plan := range plans {
		if _, ok := result[plan.Tier]; ok {
			continue
		}
		tier := normalizeBillingTier(plan.Tier, "")
		value, err := pyjson.FromGoModel(h.planDefaults(ctx, tier, byTier[tier]))
		if err != nil {
			return nil, err
		}
		result[plan.Tier] = value
	}
	return result, nil
}

func (h handlers) planDefaults(ctx context.Context, tier string, rows []licensing.TierLimitRow) *publicDefaults {
	if _, ok := licensing.TierLimits[tier]; !ok {
		return nil
	}
	inputs := licensing.TierLimitInputs{
		OrgTier:  &tier,
		TierRows: func(string) ([]licensing.TierLimitRow, error) { return rows, nil },
	}
	var d publicDefaults
	fields := map[string]**big.Int{
		"max_repos":      &d.MaxRepos,
		"max_users":      &d.MaxUsers,
		"max_work_items": &d.MaxWorkItems,
		"backfill_days":  &d.BackfillDays,
	}
	for key, dst := range fields {
		value, err := licensing.GetLimitFrom(inputs, key)
		if err != nil {
			return nil
		}
		if value == nil {
			// Licensing also returns nil for malformed text. Never advertise it as unlimited.
			for _, row := range rows {
				if row.Key == key && row.Value != nil {
					return nil
				}
			}
			continue
		}
		n, ok := value.(pyjson.Int)
		if !ok || n.Sign() < 0 {
			return nil
		}
		*dst = n.Int
	}
	d.TrialDays, _ = h.trialDays(ctx, tier)
	for _, f := range licensing.FeaturesForTier(tier) {
		if f.Key == "priority_support" {
			d.PrioritySupport = f.Enabled
			break
		}
	}
	return &d
}
