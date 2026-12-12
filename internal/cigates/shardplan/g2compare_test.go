package shardplan_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-15424: the go-quality fan-in compares the G2 receipts of the test legs. Every row is synthetic.

const (
	g2Shares    = "g2 shares 589 578 split 397d40c834fe\n"
	g2Committed = "g2 committed 721 580 a leg over 720 s split 0123456789ab\n"
	g2Off       = "g2 off\n"
)

func g2Want(n int) []string {
	var want []string
	for k := 1; k <= n; k++ {
		want = append(want, "test-"+strconv.Itoa(k)+"-of-"+strconv.Itoa(n))
	}
	return want
}

func g2All(want []string, text string) []shardplan.G2Receipt {
	var out []shardplan.G2Receipt
	for _, leg := range want {
		out = append(out, shardplan.G2Receipt{Leg: leg, Text: text})
	}
	return out
}

func TestG2CompareAcceptsEqualReceiptsOfEveryTestLeg(t *testing.T) {
	t.Parallel()
	want := g2Want(13)
	for _, tc := range []struct{ text, out string }{
		{g2Shares, "g2 shares 589 578 split 397d40c834fe x13\n"},
		{g2Committed, "g2 committed 721 580 a leg over 720 s split 0123456789ab x13\n"},
		{g2Off, "g2 off x13\n"},
	} {
		if r := shardplan.G2Compare(want, g2All(want, tc.text)); r.Code != 0 || r.Stdout != tc.out || r.Stderr != "" {
			t.Errorf("%q: exit %d, stdout %q, stderr %q; want exit 0 and %q", tc.text, r.Code, r.Stdout, r.Stderr, tc.out)
		}
	}
}

func TestG2CompareNamesAMissingAndAnExtraReceipt(t *testing.T) {
	t.Parallel()
	want := g2Want(13)
	all := g2All(want, g2Shares)
	r := shardplan.G2Compare(want, append(append([]shardplan.G2Receipt(nil), all[:6]...), all[7:]...))
	if r.Code != 1 || !strings.Contains(r.Stderr, "leg test-7-of-13 has no receipt") || r.Stdout != "" {
		t.Errorf("one missing: exit %d, stdout %q, stderr %q; want exit 1 naming test-7-of-13", r.Code, r.Stdout, r.Stderr)
	}
	r = shardplan.G2Compare(want, append(all, shardplan.G2Receipt{Leg: "race-1-of-16", Text: g2Shares}))
	if r.Code != 1 || !strings.Contains(r.Stderr, "receipt of race-1-of-16 is not a wanted leg") {
		t.Errorf("one extra: exit %d, stderr %q; want exit 1 naming race-1-of-16", r.Code, r.Stderr)
	}
	if r := shardplan.G2Compare(want, nil); r.Code != 1 || strings.Count(r.Stderr, "has no receipt") != 13 {
		t.Errorf("none: exit %d, stderr %q; want 13 missing legs", r.Code, r.Stderr)
	}
}

func TestG2CompareNamesBothLegsOfADifference(t *testing.T) {
	t.Parallel()
	want := g2Want(13)
	for _, tc := range []struct{ name, odd, base string }{
		{"two G2 lines", g2Committed, g2Shares},
		{"off and a G2 line", g2Off, g2Shares},
		{"a G2 line and off", g2Shares, g2Off},
		{"another split table", "g2 shares 589 578 split 000000000000\n", g2Shares},
	} {
		all := g2All(want, tc.base)
		all[8].Text = tc.odd
		r := shardplan.G2Compare(want, all)
		bothLegs := strings.Contains(r.Stderr, "leg test-1-of-13 holds '"+strings.TrimSpace(tc.base)+"'") && strings.Contains(r.Stderr, "leg test-9-of-13 holds '"+strings.TrimSpace(tc.odd)+"'")
		if r.Code != 1 || !bothLegs || r.Stdout != "" {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 1 naming test-1-of-13 and test-9-of-13 with both lines", tc.name, r.Code, r.Stdout, r.Stderr)
		}
	}
}

func TestG2CompareRefusesAReceiptThatDoesNotRead(t *testing.T) {
	t.Parallel()
	want := g2Want(3)
	for _, tc := range []struct{ name, text string }{
		{"empty", ""},
		{"a blank line", "\n"},
		{"two lines", g2Shares + g2Shares},
		{"no prefix", "shares 589 578 split 397d40c834fe\n"},
		{"no split table", "g2 shares 589 578\n"},
		{"a short split sha", "g2 shares 589 578 split 397d40c8\n"},
		{"off with a tail", "g2 off split 397d40c834fe\n"},
		{"another decision", "g2 maybe 589 578 split 397d40c834fe\n"},
	} {
		all := g2All(want, g2Shares)
		all[1].Text = tc.text
		r := shardplan.G2Compare(want, all)
		if r.Code != 1 || !strings.Contains(r.Stderr, "leg test-2-of-3 receipt does not read") {
			t.Errorf("%s: exit %d, stderr %q; want exit 1 naming test-2-of-3", tc.name, r.Code, r.Stderr)
		}
	}
	twice := append(g2All(want, g2Shares), shardplan.G2Receipt{Leg: "test-1-of-3", Text: g2Shares})
	if r := shardplan.G2Compare(want, twice); r.Code != 1 || !strings.Contains(r.Stderr, "two receipts for leg test-1-of-3") {
		t.Errorf("a leg twice: exit %d, stderr %q; want exit 1 naming test-1-of-3", r.Code, r.Stderr)
	}
}

// Race legs never plan a split package from the shares, so they print no G2 line: a race leg in the expected set would turn
// every run red.
func TestG2CompareRefusesAWantSetThatHoldsARaceLeg(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want []string
		part string
	}{
		{"a race leg", []string{"test-1-of-2", "race-1-of-16"}, "race-1-of-16"},
		{"the static leg", []string{"test-1-of-2", "static"}, "static"},
		{"no leg", nil, "no test leg"},
		{"a leg twice", []string{"test-1-of-2", "test-1-of-2"}, "test-1-of-2"},
	} {
		r := shardplan.G2Compare(tc.want, g2All(tc.want, g2Shares))
		if r.Code != 2 || !strings.Contains(r.Stderr, tc.part) || r.Stdout != "" {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 2 naming %q", tc.name, r.Code, r.Stdout, r.Stderr, tc.part)
		}
	}
}
