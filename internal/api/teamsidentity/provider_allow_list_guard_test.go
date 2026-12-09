package teamsidentity

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"reflect"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/externalurl"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/httpguard"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/redirectprobe"
)

// appClassHosts maps "<class>.example.test" to one address of each non-public class.
var appClassHosts = map[string]string{
	"loopback.example.test":    "127.0.0.1",
	"loopback6.example.test":   "::1",
	"private.example.test":     "10.1.2.3",
	"private192.example.test":  "192.168.1.1",
	"ula.example.test":         "fd00:20::5",
	"linklocal.example.test":   "169.254.1.1",
	"metadata.example.test":    "169.254.169.254",
	"unspecified.example.test": "0.0.0.0",
	"reserved.example.test":    "240.0.0.1",
}

func appClassLookup(ctx context.Context, host string) ([]netip.Addr, error) {
	if address, ok := appClassHosts[host]; ok {
		return []netip.Addr{netip.MustParseAddr(address)}, nil
	}
	return selfHostedAppLookup(ctx, host)
}

func appExchangeAnswer(t *testing.T, base string) string {
	t.Helper()
	_, err := prepareDiscoveryCredential(context.Background(), "github", selfHostedAppCredential(t, base))
	var status *discoveryStatusError
	if !errors.As(err, &status) {
		t.Fatalf("base %s: prepare = %v, want a discovery status refusal", base, err)
	}
	return http.StatusText(status.Status) + " | " + status.Detail
}

// An address that is not in the list (R2), or a metadata or link-local address that is (R3), is refused before the
// App token exchange with the URL check's 400 and text.
func TestAnUnlistedOrNeverAllowedGitHubAppBaseIsRefused(t *testing.T) {
	withHostLookup(t, appClassLookup)
	for _, row := range []struct {
		list string
		base string
		want string
	}{
		{"10.20.0.0/16", "http://127.0.0.1:8443", "Bad Request | Connection to localhost is not allowed"},
		{"10.20.0.0/16", "http://loopback.example.test", "Bad Request | Connection to private/internal networks is not allowed"},
		{"10.20.0.0/16", "http://private192.example.test", "Bad Request | Connection to private/internal networks is not allowed"},
		{"169.254.169.254/32", "http://metadata.example.test", "Bad Request | Connection to private/internal networks is not allowed"},
		{"169.254.0.0/16", "http://linklocal.example.test", "Bad Request | Connection to private/internal networks is not allowed"},
	} {
		restore := egressguard.SetAllowForTest(netip.MustParsePrefix(row.list))
		if got := appExchangeAnswer(t, row.base); got != row.want {
			t.Errorf("list %s base %s: %q, want %q", row.list, row.base, got, row.want)
		}
		restore()
	}
}

// With PROVIDER_EGRESS_ALLOW_CIDRS empty, the App base check answers every non-public address class as
// externalurl.Validate answers it (R6), "localhost." (resolving to 127.0.0.1) and a zoned IPv6 literal included.
func TestAnEmptyProviderListAnswersEveryGitHubAppBaseAsValidate(t *testing.T) {
	t.Cleanup(egressguard.SetAllowForTest())
	lookup := func(ctx context.Context, host string) ([]netip.Addr, error) {
		if strings.ToLower(host) == "localhost." {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return appClassLookup(ctx, host)
	}
	withHostLookup(t, lookup)
	bases := []string{"http://127.0.0.1:8443", "http://localhost:8443", "http://0.0.0.0", "http://[::1]/",
		"http://localhost.:8443", "http://LOCALHOST."}
	for host := range appClassHosts {
		bases = append(bases, "http://"+host)
	}
	for _, base := range bases {
		_, want := externalurl.Validate(context.Background(), base, lookup)
		if want == "" {
			t.Fatalf("Validate passes %s: the row measures nothing", base)
		}
		if got := appExchangeAnswer(t, base); got != "Bad Request | "+want {
			t.Errorf("%s: %q, want Validate's %q", base, got, want)
		}
	}
	// Validate passes a zoned unique-local literal; the exchange dial then refuses it, as on main.
	const zoned = "http://[fd00:20::5%25eth0]:8443"
	if ok, _ := externalurl.Validate(context.Background(), zoned, lookup); !ok {
		t.Fatalf("Validate refuses %s: the row measures the URL check, not the dial", zoned)
	}
	if got := appExchangeAnswer(t, zoned); got != "Unauthorized | GitHub App authentication failed" {
		t.Errorf("%s: %q, want the exchange refused at dial (401)", zoned, got)
	}
}

// The App exchange client of a list in force keeps its policy on the provider egress transport: the per-attempt
// timeout, no redirect policy of its own (NewGitHubAppAuth refuses redirects), no proxy, the TLS and connection
// settings of httpguard.Transport(), and the provider guard itself (guarding it again returns it).
func TestTheAppExchangeClientKeepsItsPolicyOnTheProviderTransport(t *testing.T) {
	client, ok := listedAppExchangeClient.(*http.Client)
	if !ok {
		t.Fatalf("listedAppExchangeClient is %T", listedAppExchangeClient)
	}
	if client.Timeout != discoveryPerAttemptTimeout || client.CheckRedirect != nil {
		t.Fatalf("timeout %v, redirect policy set %v; want %v and none", client.Timeout, client.CheckRedirect != nil, discoveryPerAttemptTimeout)
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport is %T, want the guarded *http.Transport", client.Transport)
	}
	if transport.Proxy != nil || transport.DialContext == nil || transport.DialTLSContext != nil {
		t.Fatalf("proxy set %v, dialer set %v, TLS dialer set %v: want no proxy and the guarded dialer", transport.Proxy != nil, transport.DialContext != nil, transport.DialTLSContext != nil)
	}
	base := httpguard.Transport()
	if !reflect.DeepEqual(transport.TLSClientConfig, base.TLSClientConfig) || transport.TLSHandshakeTimeout != base.TLSHandshakeTimeout ||
		transport.ForceAttemptHTTP2 != base.ForceAttemptHTTP2 || transport.MaxIdleConns != base.MaxIdleConns || transport.IdleConnTimeout != base.IdleConnTimeout {
		t.Fatalf("TLS or connection settings differ from httpguard.Transport()")
	}
	if egressguard.Wrap(transport) != http.RoundTripper(transport) {
		t.Fatal("the transport is not the provider egress guard's clone")
	}
}

// On the listed path, the production App exchange client (not a test transport) follows no redirect with the App JWT.
func TestTheListedAppExchangeFollowsNoRedirect(t *testing.T) {
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("127.0.0.0/8")))
	probe := redirectprobe.New(t)
	credential := selfHostedAppCredential(t, probe.Base.URL)
	auth, err := providerfoundation.NewGitHubAppAuth(credential, probe.Base.URL, appExchangeClient())
	if err != nil {
		t.Fatal(err)
	}
	request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, probe.Base.URL+"/x", nil)
	_ = auth.Apply(request)
	probe.Assert(t)
	if !strings.HasPrefix(probe.Base.URL, "http://127.0.0.1:") {
		t.Fatalf("the probe base %s is not the listed loopback address", probe.Base.URL)
	}
}
