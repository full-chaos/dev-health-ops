package teamsidentity

import (
	"net/netip"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// r2 G3: the App exchange uses main's client (externalurl.GuardedTransport) while the provider list is empty, and the
// provider egress client (translation refused) only while the list is in force.
func TestTheAppExchangeClientFollowsTheProviderList(t *testing.T) {
	restore := egressguard.SetAllowForTest()
	if appExchangeClient() != discoveryAppExchangeClient {
		t.Error("list empty: the App exchange does not use main's client")
	}
	restore()
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("10.20.0.0/16")))
	if appExchangeClient() != listedAppExchangeClient {
		t.Error("list in force: the App exchange does not use the provider egress client")
	}
}
