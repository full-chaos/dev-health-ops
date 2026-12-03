package authapi

import (
	"context"

	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
)

// requestIDLogValue is the request id of ctx in the form a log line may carry: the wire form, "" when none is bound.
func requestIDLogValue(ctx context.Context) string {
	return requestid.LoggableWire(requestid.Wire(ctx))
}
