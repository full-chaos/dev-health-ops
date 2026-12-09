package egressguard

import (
	"errors"
	"net/netip"
	"testing"
)

// r2 G2: an entry that encloses the IPv4-mapped range (::fffe:0:0/95 holds ::ffff:0:0/96) empties the list at start,
// read from the setting by the real parser: one ERROR with the entry count, one counter increment, and the other entry
// is not in force.
func TestAnEntryEnclosingTheMappedRangeEmptiesTheListAtStart(t *testing.T) {
	reloadAllowFromEnv(t, "10.20.0.0/16,::fffe:0:0/95")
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

// r2 G2: the entry rule refuses the mapped range, yet an IPv4 entry still matches a resolver answer in mapped form:
// the URL check and the dial unmap the address first.
func TestAnIPv4EntryStillMatchesAMappedAnswer(t *testing.T) {
	reloadAllowFromEnv(t, "10.20.0.0/16")
	_ = captureLogs(t)
	LoadAllowList()
	mapped := netip.MustParseAddr("::ffff:10.20.0.1")
	if !AllowListInForce() || !Listed(mapped) {
		t.Fatalf("list %v: Listed(%s) = false, want the IPv4 entry to match the mapped answer", allowList(), mapped)
	}
	if err := check(mapped); err != nil {
		t.Fatalf("check(%s) = %v, want admitted by 10.20.0.0/16", mapped, err)
	}
}
