package netclass

import (
	"net/netip"
	"testing"
)

// Every cloud metadata address, and every form that embeds one (IPv4-mapped, NAT64 well-known and local-use prefixes,
// 6to4), is the metadata class, whatever range it sits in: no allow list may ever admit it.
func TestEveryMetadataFormIsTheMetadataClass(t *testing.T) {
	for _, address := range []string{
		"169.254.169.254", "169.254.170.2", "169.254.170.23", "100.100.100.200", "fd00:ec2::254", "fd00:ec2::23",
		"::ffff:169.254.169.254", "::ffff:100.100.100.200",
		"64:ff9b::a9fe:a9fe", "64:ff9b::6464:64c8", "64:ff9b:1::a9fe:a9fe", "64:ff9b:1:ffff::6464:64c8",
		"2002:a9fe:a9fe::", "2002:6464:64c8::1",
		"::a9fe:a9fe", "::ffff:0:a9fe:a9fe", "::6464:64c8",
		"fd20:ce::254", "fd00:c1::a9fe:a9fe", "fd12:3456:789a::a9fe:a9fe", "fc00::a9fe:a9fe", "168.63.129.16", "64:ff9b::a83f:8110",
	} {
		if got := BlockedAddressClass(netip.MustParseAddr(address)); got != "metadata" {
			t.Errorf("BlockedAddressClass(%s) = %q, want metadata", address, got)
		}
	}
}

func TestBlockedAddressClassTable(t *testing.T) {
	for address, want := range map[string]string{
		"10.1.2.3": "private", "172.16.0.1": "private", "192.168.1.1": "private", "127.0.0.1": "loopback", "::1": "loopback",
		"169.254.1.1": "link_local", "fe80::1": "link_local", "fd00::1": "unique_local", "224.0.0.1": "multicast",
		"0.0.0.0": "unspecified", "::": "unspecified", "240.0.0.1": "reserved", "100.64.0.1": "shared_address",
		"100.127.255.254": "shared_address", "64:ff9b::a00:1": "private", "2002:a00:1::": "private", "64:ff9b::7f00:1": "loopback", "64:ff9b::a9fe:101": "link_local",
		"64:ff9b::e000:1": "multicast", "2002:808:808::": "reserved", "64:ff9b::808:808": "reserved", "64:ff9b:1::808:808": "reserved",
		"64:ff9b::": "unspecified", "64:ff9b:1::": "unspecified", "2002::": "unspecified", "64:ff9b::1": "reserved",
		// local-use NAT64 whose /64 reading is private and /96 reading link-local: the stricter class wins
		"64:ff9b:1:0:a:0:a9fe:101": "link_local",
		// Teredo: the server (bits 32-63) and the client (the last 32 bits, inverted) are both embedded IPv4 targets
		"2001:0:a9fe:a9fe::": "metadata", "2001:0:808:808::5601:5601": "metadata", "2001:0:808:808::f7f7:f7f7": "reserved",
		"93.184.216.34": "", "8.8.8.8": "", "2606:2800:220:1::1": "", "100.128.0.1": "",
	} {
		if got := BlockedAddressClass(netip.MustParseAddr(address)); got != want {
			t.Errorf("BlockedAddressClass(%s) = %q, want %q", address, got, want)
		}
	}
}

func TestTranslationTargets(t *testing.T) {
	for address, want := range map[string][]string{
		"64:ff9b::a00:1":            {"10.0.0.1"},
		"64:ff9b::":                 {"0.0.0.0"},
		"2002:7f00:1::":             {"127.0.0.1"},
		"2001:0:808:808::f7f7:f7f7": {"8.8.8.8", "8.8.8.8"},
		"64:ff9b:1::808:808":        {"0.0.0.8", "8.8.8.8"},
		"fd00::1":                   nil,
		"10.0.0.1":                  nil,
	} {
		got := TranslationTargets(netip.MustParseAddr(address))
		if len(got) != len(want) {
			t.Errorf("TranslationTargets(%s) = %v, want %v", address, got, want)
			continue
		}
		for i := range want {
			if got[i] != netip.MustParseAddr(want[i]) {
				t.Errorf("TranslationTargets(%s) = %v, want %v", address, got, want)
			}
		}
	}
}

// lastAddr is the last address of prefix.
func lastAddr(prefix netip.Prefix) netip.Addr {
	b := prefix.Masked().Addr().AsSlice()
	for bit := prefix.Bits(); bit < len(b)*8; bit++ {
		b[bit/8] |= 0x80 >> (bit % 8)
	}
	addr, _ := netip.AddrFromSlice(b)
	return addr
}

func single(addr netip.Addr) netip.Prefix { return netip.PrefixFrom(addr, addr.BitLen()) }

// The provider list rule walks the dial classifier's own sets: an entry on every fixed metadata address, on every
// translation range, and a unique-local entry of /96 or narrower on the a9fe:a9fe pattern is forbidden; the single
// address beside each is allowed; loopback (::1 included), private and wider unique-local ranges are allowed. The SSO
// rule (AllowEntryForbidden) is unchanged.
func TestProviderAllowEntryRuleWalksEveryMetadataAndTranslationForm(t *testing.T) {
	check := func(prefix netip.Prefix, forbidden bool) {
		t.Helper()
		if got := ProviderAllowEntryForbidden(prefix); got != forbidden {
			t.Errorf("ProviderAllowEntryForbidden(%s) = %v, want %v", prefix, got, forbidden)
		}
	}
	if len(metadataAddrs) < 9 {
		t.Fatalf("%d metadata addresses: the walk would measure too little", len(metadataAddrs))
	}
	for addr := range metadataAddrs {
		check(single(addr), true)
		check(single(addr.Prev()), false)
		check(single(addr.Next()), false)
	}
	for _, addr := range []string{"fd12:3456:789a::a9fe:a9fe", "fc00::a9fe:a9fe", "fdff:ffff:ffff:ffff:ffff:ffff:a9fe:a9fe"} {
		pattern := netip.MustParseAddr(addr)
		check(single(pattern), true)
		check(single(pattern.Prev()), false)
		check(single(pattern.Next()), false)
	}
	translations := []netip.Prefix{nat64WellKnown, nat64LocalUse, sixToFour, teredo, ipv4Translated}
	for _, translation := range translations {
		check(translation, true)
		check(single(translation.Addr().Next()), true)
		check(single(lastAddr(translation)), true)
		check(single(translation.Addr().Prev()), false)
		check(single(lastAddr(translation).Next()), false)
	}
	for _, row := range []struct {
		entry     string
		forbidden bool
	}{
		{"0.0.0.0/0", true},
		{"::/0", true},
		{"::/96", true},
		{"::a01:203/128", true},
		{"::100:0/104", true},
		{"::1/128", false},
		{"::1:0:0/128", false},
		{"::ffff:10.0.0.0/104", true},
		{"127.0.0.1/32", false},
		{"127.0.0.0/8", false},
		{"10.0.0.0/8", false},
		{"192.168.0.0/16", false},
		{"100.64.0.0/10", true},
		{"168.63.0.0/16", true},
		{"169.254.0.0/16", true},
		{"fc00::/7", true},
		{"fd00::/8", true},
		{"fd00:20::/64", false},
		{"fd12:3456:789a::/48", false},
		{"fd00:20::/95", false},
		{"fd00:20::/96", true},
		{"fd12:3456:789a::a9fe:0/112", true},
		{"fd00:20::/112", false},
		{"fd00:20::5/128", false},
	} {
		check(netip.MustParsePrefix(row.entry), row.forbidden)
	}
	for _, entry := range []string{"::1/128", "169.254.1.0/24"} {
		if !AllowEntryForbidden(netip.MustParsePrefix(entry)) {
			t.Errorf("AllowEntryForbidden(%s) = false: the SSO rule changed", entry)
		}
	}
}

// r2 G2: an entry is forbidden when it overlaps the IPv4-mapped range ::ffff:0:0/96, the range itself and an entry
// that encloses it from an address outside it (::fffe:0:0/95).
func TestProviderAllowEntryForbidsTheMappedRangeAndItsEnclosures(t *testing.T) {
	for _, entry := range []string{"::ffff:0:0/96", "::fffe:0:0/95"} {
		if !ProviderAllowEntryForbidden(netip.MustParsePrefix(entry)) {
			t.Errorf("ProviderAllowEntryForbidden(%s) = false, want true", entry)
		}
	}
}
