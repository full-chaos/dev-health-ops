package categorize

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// The provider egress allow list is not a BYO-LLM list: with PROVIDER_EGRESS_ALLOW_CIDRS set and the parsed list
// holding loopback, an org's BYO provider still refuses a loopback base_url at dial, and the key is never sent.
func TestTheProviderListNeverWidensTheOrgLLMClient(t *testing.T) {
	t.Setenv(egressguard.AllowEnv, "127.0.0.0/8")
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("127.0.0.0/8")))
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"{}"}}],"usage":{}}`))
	}))
	defer server.Close()
	provider, err := NewProviderFromCredentials(ProviderKindOpenAI, "org-secret-key", server.URL+"/v1", "m")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Complete(context.Background(), CompletionRequest{Prompt: "p", SystemMessage: "s"}); err == nil || hits.Load() != 0 {
		t.Fatalf("error %v, %d requests: the provider list admitted a BYO-LLM base_url", err, hits.Load())
	}
}
