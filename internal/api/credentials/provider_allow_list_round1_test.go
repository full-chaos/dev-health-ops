package credentials

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/externalurl"
	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// translationAddresses are translation forms of the public address 93.184.216.34 (5db8:d822): each embeds a public
// IPv4 address, and the URL check refuses each one when it resolves to it.
var translationAddresses = []struct{ name, address string }{
	{"nat64", "64:ff9b::5db8:d822"},
	{"6to4", "2002:5db8:d822::1"},
	{"teredo", "2001:0:5db8:d822::ffff:ffff"},
	{"v4-compatible", "::5db8:d822"},
	{"v4-translated", "::ffff:0:5db8:d822"},
}

// validateDetails are the texts of the URL check's refusals.
var validateDetails = []string{"Invalid URL scheme", "No hostname in URL", "Credentials must not be embedded", "Connection to localhost is not allowed",
	"Cannot resolve hostname", "Connection to private/internal networks is not allowed"}

func isValidateDetail(text string) bool {
	for _, detail := range validateDetails {
		if strings.HasPrefix(text, detail) {
			return true
		}
	}
	return false
}

// r1 F3: with the list in force, the admin client (probe and repository listing) refuses a dial to a translation
// address the dial lookup returns, as the URL check refuses that address and as main's GuardedTransport refused it.
func TestTheAdminClientRefusesADialToATranslationAddress(t *testing.T) {
	for _, row := range translationAddresses {
		t.Run(row.name, func(t *testing.T) {
			h := listedLoopbackHandlers(t, "10.20.0.0/16")
			t.Cleanup(egressguard.SetLookupForTest(func(_ context.Context, host string) ([]netip.Addr, error) {
				if host == selfHostedName {
					return []netip.Addr{netip.MustParseAddr(row.address)}, nil
				}
				return nil, errors.New("no such host")
			}))
			for _, client := range []struct {
				name   string
				client *http.Client
			}{{"probe client", h.client}, {"repository listing client", h.repoClient}} {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+selfHostedName+":8443/user", nil)
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				response, err := client.client.Do(request)
				cancel()
				if err == nil {
					response.Body.Close()
				}
				if !errors.Is(err, egressguard.ErrRefused) {
					t.Errorf("%s dial to %s = %v, want the provider egress refusal", client.name, row.address, err)
				}
			}
		})
	}
}

// r1 F4: a listed IPv6 base with a zone is refused by the URL check (a refusal detail, no request), on every credential
// admin path; it never reaches the request builder.
func TestAZonedListedIPv6BaseIsRefusedByTheURLCheck(t *testing.T) {
	h := listedLoopbackHandlers(t, "fd00:20::/64")
	h.lookup = externalurl.ResolveHostAddrs
	for path, answer := range adminPathAnswers(t, h, "http://[fd00:20::5%25eth0]:8443") {
		if strings.HasPrefix(path, "probe ") {
			parts := strings.SplitN(answer, " | ", 3)
			if len(parts) != 3 || parts[0] != "false" || !isValidateDetail(parts[1]) || parts[2] != "" {
				t.Errorf("%s = %q, want the URL check's refusal detail and no error", path, answer)
			}
		} else if !strings.HasPrefix(answer, "Bad Request | ") || !isValidateDetail(strings.TrimSuffix(strings.TrimPrefix(answer, "Bad Request | {\"detail\":\""), "\"}")) {
			t.Errorf("%s = %q, want 400 with the URL check's refusal detail", path, answer)
		}
	}
}

// r1 F5: "localhost." (the name with the DNS root dot) is refused like "localhost" on every credential admin path,
// even with 127.0.0.1/32 listed and both lookups answering 127.0.0.1.
func TestATrailingDotLocalhostBaseIsRefusedLikeLocalhost(t *testing.T) {
	server, hits := selfHostedProvider(t)
	port := server.URL[strings.LastIndex(server.URL, ":")+1:]
	h := listedLoopbackHandlers(t, "127.0.0.1/32")
	lookup := func(ctx context.Context, host string) ([]netip.Addr, error) {
		if strings.TrimSuffix(strings.ToLower(host), ".") == "localhost" {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		return selfHostedLookup(ctx, host)
	}
	h.lookup = lookup
	t.Cleanup(egressguard.SetLookupForTest(lookup))
	for path, answer := range adminPathAnswers(t, h, "http://localhost.:"+port) {
		if !strings.Contains(answer, "Connection to localhost is not allowed") {
			t.Errorf("%s = %q, want the localhost refusal", path, answer)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("the provider received %d requests", hits.Load())
	}
}
