package apiservice

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/api/tierintent"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
)

// tierIntentDelivery is the tier intent delivery of AUTH_ORG_WRITES_OWNED (the writers' delivery and its loop) over the
// organization client, or, without AUTH_PROXY_ORG_PROVISIONING, one that refuses every send so the intents wait. Off
// (no organization writer) or without a database: none, no loop, and the backlog gauges stay 0.
func tierIntentDelivery(deps *Deps, orgClient *orgreactivate.Client, logger *slog.Logger) []lifecycle.Component {
	if deps.OrgWriter == nil || deps.Pool == nil {
		return nil
	}
	var applier orgreactivate.TierApplier = unavailableOrgWriter{}
	if orgClient != nil {
		applier = orgClient
	}
	delivery := tierintent.NewDeliverer(deps.Pool, applier, logger)
	deps.TierIntents = delivery
	return []lifecycle.Component{delivery}
}
