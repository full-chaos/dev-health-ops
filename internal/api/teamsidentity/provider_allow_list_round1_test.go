package teamsidentity

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
	"github.com/full-chaos/dev-health-ops/internal/netclass"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// appTranslationAddresses are translation forms of the public address 93.184.216.34 (5db8:d822).
var appTranslationAddresses = []struct{ name, address string }{
	{"nat64", "64:ff9b::5db8:d822"},
	{"6to4", "2002:5db8:d822::1"},
	{"teredo", "2001:0:5db8:d822::ffff:ffff"},
	{"v4-compatible", "::5db8:d822"},
	{"v4-translated", "::ffff:0:5db8:d822"},
}

// r1 F3: the App exchange client refuses a dial to a translation address the dial lookup returns: with the list empty
// as main did (the provider wrap decides it on its IPv4 targets, and externalurl.GuardedTransport refuses it at
// connect), and with the list in force as a translation address (the provider guard, class translation).
func TestTheAppExchangeClientRefusesADialToATranslationAddress(t *testing.T) {
	for _, list := range [][]string{nil, {"10.20.0.0/16"}} {
		for _, row := range appTranslationAddresses {
			t.Run(row.name+" list "+strings.Join(list, ","), func(t *testing.T) {
				prefixes := make([]netip.Prefix, len(list))
				for i, cidr := range list {
					prefixes[i] = netip.MustParsePrefix(cidr)
				}
				t.Cleanup(egressguard.SetAllowForTest(prefixes...))
				if netclass.BlockedAddressClass(netip.MustParseAddr(row.address)) == "" {
					t.Fatalf("%s is public to the dial check: the cell would connect to it", row.address)
				}
				t.Cleanup(egressguard.SetLookupForTest(func(_ context.Context, host string) ([]netip.Addr, error) {
					if host == selfHostedAppName {
						return []netip.Addr{netip.MustParseAddr(row.address)}, nil
					}
					return nil, errors.New("no such host")
				}))
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+selfHostedAppName+"/app/installations/2/access_tokens", nil)
				if err != nil {
					t.Fatal(err)
				}
				response, err := providerfoundation.EgressGuardedDoer(appExchangeClient()).Do(request)
				if err == nil {
					response.Body.Close()
				}
				if list == nil {
					if err == nil || (!errors.Is(err, egressguard.ErrRefused) && !strings.Contains(err.Error(), "Connection to private/internal networks is not allowed")) {
						t.Errorf("dial to %s = %v, want main's refusal (the provider wrap or GuardedTransport)", row.address, err)
					}
				} else if !errors.Is(err, egressguard.ErrRefused) {
					t.Errorf("dial to %s = %v, want the provider egress refusal", row.address, err)
				}
			})
		}
	}
}

// r1 F4: a listed IPv6 App base with a zone is refused by the URL check with its 400, before any token exchange.
func TestAZonedListedIPv6GitHubAppBaseIsRefusedByTheURLCheck(t *testing.T) {
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("fd00:20::/64")))
	got := appExchangeAnswer(t, "http://[fd00:20::5%25eth0]:8443")
	for _, want := range []string{"Bad Request | Connection to private/internal networks is not allowed", "Bad Request | Cannot resolve hostname",
		"Bad Request | Connection to localhost is not allowed", "Bad Request | No hostname in URL", "Bad Request | Invalid URL scheme"} {
		if strings.HasPrefix(got, want) {
			return
		}
	}
	t.Fatalf("answer %q, want 400 with the URL check's refusal detail", got)
}

// r1 F5: "localhost." is refused like "localhost" with 127.0.0.1/32 listed and both lookups answering 127.0.0.1.
func TestATrailingDotLocalhostGitHubAppBaseIsRefusedLikeLocalhost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("the App exchange reached the server at %s", r.URL.Path)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(egressguard.SetAllowForTest(netip.MustParsePrefix("127.0.0.1/32")))
	lookup := func(ctx context.Context, host string) ([]netip.Addr, error) {
		if strings.TrimSuffix(strings.ToLower(host), ".") == "localhost" {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return selfHostedAppLookup(ctx, host)
	}
	withHostLookup(t, lookup)
	t.Cleanup(egressguard.SetLookupForTest(lookup))
	port := server.URL[strings.LastIndex(server.URL, ":")+1:]
	if got := appExchangeAnswer(t, "http://localhost.:"+port); got != "Bad Request | Connection to localhost is not allowed" {
		t.Fatalf("answer %q, want the localhost refusal", got)
	}
}
