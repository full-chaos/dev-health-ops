package apiservice

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/api/orgreactivate"
	"github.com/full-chaos/dev-health-ops/internal/platform/lifecycle"
)

// tierIntentDelivery: red stub, no delivery.
func tierIntentDelivery(deps *Deps, orgClient *orgreactivate.Client, logger *slog.Logger) []lifecycle.Component {
	return nil
}
