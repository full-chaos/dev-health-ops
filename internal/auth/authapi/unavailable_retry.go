package authapi

import (
	"net/http"

	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
)

// UnavailableRetry answers go-api's 503 unavailable shape (goAPIRefusal, which carries Retry-After: 1).
// It reads no body and touches no limiter, flow, store or mail sender.
func UnavailableRetry() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goAPIRefusal(w, r, httpapi.CodeUnavailable)
	})
}
