package teamsidentity

import (
	"os"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/egressallow"
)

func TestMain(m *testing.M) {
	egressallow.LocalTests()
	os.Exit(containers.RunWithSharedServers(m.Run))
}
