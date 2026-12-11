package admin

import (
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/wiretime"
)

// pyTimeString is the JSON form of an aware UTC instant (Z suffix, microseconds
// only when non-zero); internal/api/wiretime is the shared implementation.
func pyTimeString(t time.Time) string {
	return wiretime.UTCZ(t)
}
