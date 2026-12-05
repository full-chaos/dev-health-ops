package apiservice

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
)

// The tier intent delivery and its loop exist only with an organization writer (AUTH_ORG_WRITES_OWNED) and a database:
// switch off, no component and no delivery, so the writers keep their own tier writes. On, one loop component, which is
// the writers' delivery too; without the organization client its sends are unavailable (the intents wait).
func TestTierIntentLoopIsNotStartedWithTheSwitchOff(t *testing.T) {
	for name, deps := range map[string]Deps{
		"switch off":  {Pool: &pgxpool.Pool{}},
		"no database": {OrgWriter: unavailableOrgWriter{}},
		"neither":     {},
	} {
		if components := tierIntentDelivery(&deps, &orgreactivate.Client{}, quietLogger()); len(components) != 0 || deps.TierIntents != nil {
			t.Errorf("%s: %d components, delivery %v; want none", name, len(components), deps.TierIntents)
		}
	}
	for name, client := range map[string]*orgreactivate.Client{"client": {}, "no client": nil} {
		deps := Deps{Pool: &pgxpool.Pool{}, OrgWriter: unavailableOrgWriter{}}
		components := tierIntentDelivery(&deps, client, quietLogger())
		delivery, ok := deps.TierIntents.(*tierintent.Deliverer)
		if len(components) != 1 || !ok || components[0] != delivery {
			t.Fatalf("%s: components %v, delivery %T; want the one delivery loop", name, components, deps.TierIntents)
		}
	}
	_, err := unavailableOrgWriter{}.TierApply(context.Background(), uuid.New(), orgreactivate.TierIntent{Tier: "team", Source: "stripe", IntentSeq: 1})
	if !errors.Is(err, orgreactivate.ErrUnavailable) {
		t.Fatalf("the unavailable writer's tier send: %v, want unavailable (transient: the intent waits)", err)
	}
}
