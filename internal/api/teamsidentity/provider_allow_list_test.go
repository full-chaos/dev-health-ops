package teamsidentity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// selfHostedAppName is the host name of a self-hosted GitHub; the cells map it to the fake's loopback address.
const selfHostedAppName = "ghe.example.test"

func selfHostedAppLookup(_ context.Context, host string) ([]netip.Addr, error) {
	if host == selfHostedAppName {
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{addr}, nil
	}
	return nil, errors.New("no such host")
}

func selfHostedAppCredential(t *testing.T, base string) providerfoundation.Credential {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemKey := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	return providerfoundation.NewCredential("github", "c", nil, map[string]secrets.Value{
		"app_id": secrets.NewValue("1"), "installation_id": secrets.NewValue("2"), "private_key": secrets.NewValue(pemKey),
		"base_url": secrets.NewValue(base),
	})
}

// A self-hosted GitHub whose address is in PROVIDER_EGRESS_ALLOW_CIDRS mints the App installation token for teams
// discovery: the URL check and the production exchange client both honour the provider list.
func TestAListedSelfHostedGitHubAppBaseMintsTheDiscoveryToken(t *testing.T) {
	for _, form := range []string{"address", "name"} {
		t.Run(form, func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if !strings.HasSuffix(r.URL.Path, "/app/installations/2/access_tokens") {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"token":"inst_ok","expires_at":"2099-01-01T00:00:00Z"}`))
			}))
			t.Cleanup(server.Close)
			t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("127.0.0.0/8")))
			t.Cleanup(egressguard.SetLookupForTest(selfHostedAppLookup))
			withHostLookup(t, selfHostedAppLookup)
			base := server.URL
			if form == "name" {
				base = strings.Replace(base, "127.0.0.1", selfHostedAppName, 1)
			}
			prepared, err := prepareDiscoveryCredential(context.Background(), "github", selfHostedAppCredential(t, base))
			if err != nil {
				t.Fatalf("prepare = %v, want the installation token minted against the listed host", err)
			}
			if token, ok := prepared.Secret("token"); !ok || token.Reveal() != "inst_ok" {
				t.Fatalf("token present %v, want the minted installation token", ok)
			}
			if hits.Load() == 0 {
				t.Fatal("the fake GitHub received no request")
			}
		})
	}
}
