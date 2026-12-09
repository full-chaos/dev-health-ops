package egressguard

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/httpguard"
)

// reloadAllowFromEnv sets the setting and makes the next LoadAllowList parse it, as a new process start would.
func reloadAllowFromEnv(t *testing.T, value string) {
	t.Helper()
	if allowForTest.Load() != nil {
		t.Fatal("a test allow list is set: LoadAllowList would not read the setting")
	}
	t.Setenv(AllowEnv, value)
	previous := allowFromEnv
	allowFromEnv = sync.OnceValue(func() []netip.Prefix { return parseAllow(os.Getenv(AllowEnv)) })
	t.Cleanup(func() { allowFromEnv = previous })
}

// r1 F1a: a dual-stack loopback list is kept at start (one WARN, two entries), and both loopbacks pass the URL-check
// predicate and the admin dial (Wrap over httpguard.Transport(), the admin clients' transport).
func TestADualStackLoopbackListIsKeptAndAdmitsBothLoopbacks(t *testing.T) {
	reloadAllowFromEnv(t, "127.0.0.1/32,::1/128")
	logs := captureLogs(t)
	LoadAllowList()
	records := logRecords(t, logs.String())
	if !AllowListInForce() || len(allowList()) != 2 || len(records) != 1 || records[0]["level"] != "WARN" || records[0]["entries"] != float64(2) {
		t.Fatalf("list %v, logs %v: want the two entries kept with one WARN entries=2", allowList(), records)
	}
	client := &http.Client{Transport: Wrap(httpguard.Transport()), Timeout: 5 * time.Second}
	for _, row := range []struct{ network, address string }{{"tcp4", "127.0.0.1:0"}, {"tcp6", "[::1]:0"}} {
		listener, err := net.Listen(row.network, row.address)
		if err != nil {
			t.Fatalf("listen %s: %v", row.address, err)
		}
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		server.Listener = listener
		server.Start()
		t.Cleanup(server.Close)
		host, _, _ := net.SplitHostPort(listener.Addr().String())
		if !Listed(netip.MustParseAddr(host)) {
			t.Errorf("Listed(%s) = false, want the URL check to pass a listed loopback", host)
		}
		if err := get(t, client, server.URL); err != nil {
			t.Errorf("GET %s through the admin transport = %v, want the listed loopback dialled", server.URL, err)
		}
	}
}

// r1 F1b: an entry on a metadata address that the dial classifier finds by its pattern (a unique-local address ending
// a9fe:a9fe) empties the list at start: one ERROR, one counter increment, and the other entry is not in force.
func TestAMetadataPatternEntryEmptiesTheListAtStart(t *testing.T) {
	reloadAllowFromEnv(t, "10.20.0.0/16,fd12:3456:789a::a9fe:a9fe/128")
	before := allowListInvalidTotal(t)
	logs := captureLogs(t)
	LoadAllowList()
	records := logRecords(t, logs.String())
	if AllowListInForce() || len(records) != 1 || records[0]["level"] != "ERROR" || records[0]["entries"] != float64(2) {
		t.Fatalf("list %v, logs %v: want the list dropped with one ERROR entries=2", allowList(), records)
	}
	if grown := allowListInvalidTotal(t) - before; grown != 1 {
		t.Fatalf("the hygiene counter grew by %d, want 1", grown)
	}
	if Listed(netip.MustParseAddr("10.20.0.1")) {
		t.Fatal("10.20.0.1 passes the URL check after a dropped list")
	}
	if err := check(netip.MustParseAddr("10.20.0.1")); !errors.Is(err, ErrRefused) {
		t.Fatalf("check(10.20.0.1) = %v after a dropped list, want refused", err)
	}
}

// r1 F1 sweep: a single-address entry ON a metadata address, the metadata pattern or a translation range is rejected by
// the parser; a single-address entry BESIDE it (an address the dial classifier does not call metadata or translation)
// is kept. The link-local metadata addresses have no allowable neighbour (169.254.0.0/16 is never allowed).
func TestTheParserAgreesWithTheDialClassifierOnMetadataAndTranslationEntries(t *testing.T) {
	_ = captureLogs(t)
	for _, row := range []struct {
		entry string
		kept  bool
	}{
		{"169.254.169.254/32", false},
		{"169.254.170.2/32", false},
		{"169.254.170.23/32", false},
		{"100.100.100.200/32", false},
		{"100.100.100.201/32", true},
		{"168.63.129.16/32", false},
		{"168.63.129.17/32", true},
		{"fd00:ec2::254/128", false},
		{"fd00:ec2::255/128", true},
		{"fd00:ec2::23/128", false},
		{"fd00:ec2::24/128", true},
		{"fd20:ce::254/128", false},
		{"fd20:ce::255/128", true},
		{"fd00:c1::a9fe:a9fe/128", false},
		{"fd00:c1::a9fe:a9ff/128", true},
		{"fd12:3456:789a::a9fe:a9fe/128", false},
		{"fd12:3456:789a::a9fe:a9ff/128", true},
		{"64:ff9b::a01:203/128", false},
		{"64:ff9a:ffff:ffff:ffff:ffff:ffff:ffff/128", true},
		{"64:ff9b:1::a01:203/128", false},
		{"2002:a01:203::1/128", false},
		{"2003::1/128", true},
		{"2001:0:a01:203::1/128", false},
		{"2001:1::1/128", true},
		{"::a01:203/128", false},
		{"::1/128", true},
		{"::ffff:0:a01:203/128", false},
	} {
		if got := parseAllow(row.entry); (got != nil) != row.kept {
			t.Errorf("parseAllow(%q) = %v, want kept %v", row.entry, got, row.kept)
		}
	}
	if strings.Contains(os.Getenv(AllowEnv), "a9fe") {
		t.Fatal("the setting leaked from another cell")
	}
}

// The admin option refuses a translation address at dial (with the list empty and in force) before any connection;
// the sync paths' Wrap without it is unchanged: it dials a translation address whose IPv4 target is public. Guarding the
// admin clone again keeps the refusal.
func TestOnlyTheAdminOptionRefusesATranslationAddressAtDial(t *testing.T) {
	errReached := errors.New("the inner dialer was reached")
	mapNames(t, map[string][]netip.Addr{"provider.example.test": {netip.MustParseAddr("64:ff9b::5db8:d822")}})
	for _, list := range [][]string{nil, {"10.20.0.0/16"}} {
		allowOnly(t, list...)
		var dialled []string
		source := func() *http.Transport {
			return &http.Transport{DialContext: func(_ context.Context, _, address string) (net.Conn, error) {
				dialled = append(dialled, address)
				return nil, errReached
			}}
		}
		dialled = nil
		syncClient := &http.Client{Transport: Wrap(source()), Timeout: 5 * time.Second}
		if err := get(t, syncClient, "http://provider.example.test/"); !errors.Is(err, errReached) || len(dialled) != 1 || dialled[0] != "[64:ff9b::5db8:d822]:80" {
			t.Fatalf("list %v: sync Wrap = %v, dialled %v; want the translation address dialled as before", list, err, dialled)
		}
		dialled = nil
		admin := Wrap(source(), RefuseTranslation())
		if Wrap(admin) != admin {
			t.Fatal("guarding the admin clone again returned another transport")
		}
		var refused *RefusedError
		err := get(t, &http.Client{Transport: Wrap(admin), Timeout: 5 * time.Second}, "http://provider.example.test/")
		if !errors.As(err, &refused) || refused.Class != "translation" || len(dialled) != 0 {
			t.Fatalf("list %v: admin Wrap = %v, dialled %v; want the translation refusal before any dial", list, err, dialled)
		}
	}
}

// A wide unique-local range is kept by the real parser, and the metadata pattern addresses inside it are still refused
// at dial (metadata is never allowed, per address) and by the URL-check predicate.
func TestAListedULARangeKeepsRefusingItsMetadataPatternAddresses(t *testing.T) {
	for _, row := range []struct{ list, target string }{
		{"fd00:20::/64", "fd00:20::a9fe:a9fe"},
		{"fd12:3456:789a::/48", "fd12:3456:789a::a9fe:a9fe"},
	} {
		reloadAllowFromEnv(t, row.list)
		_ = captureLogs(t)
		LoadAllowList()
		if !AllowListInForce() {
			t.Fatalf("%s was dropped at parse, want it kept", row.list)
		}
		target := netip.MustParseAddr(row.target)
		if Listed(target) {
			t.Errorf("Listed(%s) with %s listed, want false", row.target, row.list)
		}
		mapNames(t, map[string][]netip.Addr{"ula.example.test": {target}})
		var refused *RefusedError
		err := get(t, &http.Client{Transport: Wrap(httpguard.Transport()), Timeout: 5 * time.Second}, "http://ula.example.test/")
		if !errors.As(err, &refused) || refused.Class != "metadata" {
			t.Errorf("dial to %s with %s listed = %v, want the metadata refusal", row.target, row.list, err)
		}
		if !Listed(target.Prev()) {
			t.Errorf("Listed(%s) = false: the listed range does not admit its other addresses", target.Prev())
		}
	}
}
