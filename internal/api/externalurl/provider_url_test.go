package externalurl

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/egressguard"
)

// classLookup resolves "<label>.example.test" to the addresses of label in names; an address literal is itself.
func classLookup(names map[string][]netip.Addr) func(context.Context, string) ([]netip.Addr, error) {
	return func(_ context.Context, host string) ([]netip.Addr, error) {
		if addrs, ok := names[strings.TrimSuffix(host, ".example.test")]; ok {
			return addrs, nil
		}
		if addr, err := netip.ParseAddr(host); err == nil {
			return []netip.Addr{addr}, nil
		}
		return nil, errors.New("no such host")
	}
}

func addrs(values ...string) []netip.Addr {
	out := make([]netip.Addr, len(values))
	for i, value := range values {
		out[i] = netip.MustParseAddr(value)
	}
	return out
}

func allowList(t *testing.T, cidrs ...string) {
	t.Helper()
	prefixes := make([]netip.Prefix, len(cidrs))
	for i, cidr := range cidrs {
		prefixes[i] = netip.MustParsePrefix(cidr)
	}
	t.Cleanup(egressguard.SetAllowForTest(prefixes...))
}

// classNames is one host name per address class (and a mixed answer), for both tables below.
var classNames = func() map[string][]netip.Addr {
	names := map[string][]netip.Addr{}
	for _, row := range []struct {
		label     string
		addresses []string
	}{
		{"loopback", []string{"127.0.0.1"}},
		{"loopback6", []string{"::1"}},
		{"private10", []string{"10.1.2.3"}},
		{"private172", []string{"172.16.0.1"}},
		{"private192", []string{"192.168.1.1"}},
		{"shared", []string{"100.64.0.1"}},
		{"ula", []string{"fd00:20::5"}},
		{"linklocal", []string{"169.254.1.1"}},
		{"linklocal6", []string{"fe80::1"}},
		{"metadata", []string{"169.254.169.254"}},
		{"alimetadata", []string{"100.100.100.200"}},
		{"multicast", []string{"224.0.0.1"}},
		{"unspecified", []string{"0.0.0.0"}},
		{"reserved", []string{"240.0.0.1"}},
		{"documentation", []string{"192.0.2.10"}},
		{"nat64", []string{"64:ff9b::a01:203"}},
		{"mapped", []string{"::ffff:10.1.2.3"}},
		{"public", []string{"93.184.216.34"}},
		{"mixed", []string{"93.184.216.34", "192.168.1.1"}},
	} {
		names[row.label] = addrs(row.addresses...)
	}
	return names
}()

// With PROVIDER_EGRESS_ALLOW_CIDRS empty, ValidateProviderURL gives Validate's answer, byte for byte, for every address
// class and every URL shape: "localhost." (resolving to 127.0.0.1) and a zoned IPv6 literal included.
func TestValidateProviderURLIsValidateWhenTheListIsEmpty(t *testing.T) {
	allowList(t)
	lookup := withRootDotLocalhost(classLookup(classNames))
	urls := []string{"http://localhost:8080", "http://127.0.0.1:8080", "http://0.0.0.0", "http://[::1]/", "https://LOCALHOST",
		"ftp://public.example.test", "https://user:pw@public.example.test", "https://", "https://nowhere.example.test",
		"http://localhost.:8443", "http://LOCALHOST.", "http://[fd00:20::5%25eth0]:8443", "http://[2606:2800:220:1::1%25eth0]:8443"}
	for label := range classNames {
		urls = append(urls, "https://"+label+".example.test/api/v4")
	}
	for _, raw := range urls {
		wantOK, wantDetail := Validate(context.Background(), raw, lookup)
		gotOK, gotDetail := ValidateProviderURL(context.Background(), raw, lookup)
		if gotOK != wantOK || gotDetail != wantDetail {
			t.Errorf("%s: ValidateProviderURL = (%v, %q), Validate = (%v, %q)", raw, gotOK, gotDetail, wantOK, wantDetail)
		}
	}
}

// withRootDotLocalhost answers "localhost." (any case) with 127.0.0.1 and every other host as lookup does.
func withRootDotLocalhost(lookup func(context.Context, string) ([]netip.Addr, error)) func(context.Context, string) ([]netip.Addr, error) {
	return func(ctx context.Context, host string) ([]netip.Addr, error) {
		if strings.ToLower(host) == "localhost." {
			return addrs("127.0.0.1"), nil
		}
		return lookup(ctx, host)
	}
}

// With a list, a listed address passes the check; an unlisted one, a never-allowed class inside a listed range, a
// translation address, the name localhost and the unspecified literal are refused with Validate's text. An address
// Validate passes (the metadata address inside the shared range) passes here too: the dial refuses it.
func TestValidateProviderURLPassesOnlyAListedAddressOfAnAllowedClass(t *testing.T) {
	allowList(t, "127.0.0.0/8", "10.0.0.0/8", "fd00:20::/64", "100.64.0.0/10", "169.254.169.254/32", "64:ff9b::/96")
	lookup := classLookup(classNames)
	const localhost, internal = "Connection to localhost is not allowed", "Connection to private/internal networks is not allowed"
	for _, row := range []struct{ raw, want string }{
		{"http://127.0.0.1:8080", ""},
		{"http://loopback.example.test", ""},
		{"https://private10.example.test", ""},
		{"https://mapped.example.test", ""},
		{"https://ula.example.test", ""},
		{"https://shared.example.test", ""},
		{"https://public.example.test", ""},
		{"http://[::1]/", localhost},
		{"http://localhost:8080", localhost},
		{"http://0.0.0.0", localhost},
		{"https://private192.example.test", internal},
		{"https://mixed.example.test", internal},
		{"https://loopback6.example.test", internal},
		{"https://metadata.example.test", internal},
		{"https://alimetadata.example.test", ""},
		{"https://linklocal.example.test", internal},
		{"https://nat64.example.test", internal},
		{"https://unspecified.example.test", internal},
		{"https://user:pw@private10.example.test", "Credentials must not be embedded in the URL"},
	} {
		ok, detail := ValidateProviderURL(context.Background(), row.raw, lookup)
		if ok != (row.want == "") || detail != row.want {
			t.Errorf("%s: (%v, %q), want detail %q", row.raw, ok, detail, row.want)
		}
	}
}

// The provider list is not a list of the BYO-LLM or OIDC calls: with it set (the setting and the parsed list), the
// transport of those calls (GuardedTransport; IdPTransport with SSO_EGRESS_ALLOW_CIDRS empty) still refuses a loopback
// address before it connects.
func TestTheProviderListNeverWidensTheGuardedAndIdPTransports(t *testing.T) {
	t.Setenv(egressguard.AllowEnv, "127.0.0.0/8")
	t.Setenv(IdPAllowEnv, "")
	allowList(t, "127.0.0.0/8")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a transport reached the listed loopback server")
	}))
	defer server.Close()
	for name, transport := range map[string]*http.Transport{"GuardedTransport": GuardedTransport(), "IdPTransport": IdPTransport()} {
		conn, err := transport.DialContext(context.Background(), "tcp", server.Listener.Addr().String())
		if err == nil {
			conn.Close()
			t.Fatalf("%s connected to a loopback address listed only for provider calls", name)
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) || !strings.Contains(err.Error(), "Connection to private/internal networks is not allowed") {
			t.Fatalf("%s dial error = %v, want the internal-network refusal", name, err)
		}
	}
}

// The provider-only refusals (a zoned IPv6 host; "localhost." as localhost) leave Validate as it is: its answers stay
// Python's, byte for byte.
func TestTheProviderOnlyRefusalsLeaveValidateUnchanged(t *testing.T) {
	allowList(t, "127.0.0.1/32", "fd00:20::/112")
	lookup := func(_ context.Context, host string) ([]netip.Addr, error) {
		if strings.TrimSuffix(strings.ToLower(host), ".") == "localhost" {
			return addrs("127.0.0.1"), nil
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {
			return nil, err
		}
		return []netip.Addr{addr.WithZone("")}, nil
	}
	for _, row := range []struct{ raw, validate, provider string }{
		{"http://localhost.:8443", "Connection to private/internal networks is not allowed", "Connection to localhost is not allowed"},
		{"http://LOCALHOST.", "Connection to private/internal networks is not allowed", "Connection to localhost is not allowed"},
		{"http://[fd00:20::5%25eth0]:8443", "Connection to private/internal networks is not allowed", "Connection to private/internal networks is not allowed"},
		{"http://[fd00:20::5]:8443", "Connection to private/internal networks is not allowed", ""},
	} {
		if _, got := Validate(context.Background(), row.raw, lookup); got != row.validate {
			t.Errorf("Validate(%s) = %q, want %q", row.raw, got, row.validate)
		}
		if ok, got := ValidateProviderURL(context.Background(), row.raw, lookup); got != row.provider || ok != (row.provider == "") {
			t.Errorf("ValidateProviderURL(%s) = (%v, %q), want %q", row.raw, ok, got, row.provider)
		}
	}
}
