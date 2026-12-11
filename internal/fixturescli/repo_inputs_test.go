package fixturescli

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cacheinputs"
)

// Names of the shared repo-input helpers in this package.
func trackRepoHere(t *testing.T) {
	t.Helper()
	cacheinputs.TrackRepoHere(t)
}
