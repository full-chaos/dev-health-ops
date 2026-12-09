package admin

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// The provider egress allow list is not a BYO-LLM list: with PROVIDER_EGRESS_ALLOW_CIDRS set and the parsed list
// holding loopback, the readiness probe still refuses a loopback base_url at dial, and the key is never sent.
func TestTheProviderListNeverWidensTheReadinessProbe(t *testing.T) {
	t.Setenv(egressguard.AllowEnv, "127.0.0.0/8")
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("127.0.0.0/8")))
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer server.Close()
	outcome, _ := newOpenAICompatibleReadinessProber(nil).probe(t.Context(), "openai", "m", server.URL, "org-secret-key")
	if hits.Load() != 0 || outcome == "ready" {
		t.Fatalf("outcome %q, %d requests: the provider list admitted a BYO-LLM base_url", outcome, hits.Load())
	}
}
