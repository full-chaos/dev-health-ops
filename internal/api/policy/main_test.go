package policy_test

import (
	"os"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

func TestMain(m *testing.M) {
	os.Exit(containers.RunWithSharedServers(func() int { return venueoracle.RunTests(m) }))
}
