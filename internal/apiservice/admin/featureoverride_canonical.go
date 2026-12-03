package admin

import (
	"context"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/api/licensing"
)

// canonicalFeatureFlagByID loads the flag with the id and, for a retired feature key, the flag its grants are stored
// under (CHAOS-14861). It returns nil when the flag or its canonical flag is missing.
func (h *handlers) canonicalFeatureFlagByID(ctx context.Context, id uuid.UUID) (*featureFlag, error) {
	flag, err := scanFeatureFlag(h.store.Pool.QueryRow(ctx, `SELECT `+featureFlagColumns+` FROM feature_flags WHERE id = $1`, id))
	if err != nil || flag == nil {
		return flag, err
	}
	if canonical := licensing.CanonicalFeatureKey(flag.Key); canonical != flag.Key {
		return scanFeatureFlag(h.store.Pool.QueryRow(ctx, `SELECT `+featureFlagColumns+` FROM feature_flags WHERE key = $1`, canonical))
	}
	return flag, nil
}
