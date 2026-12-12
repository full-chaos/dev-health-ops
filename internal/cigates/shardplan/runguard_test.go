package shardplan_test

import (
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// CHAOS-15209 S3c PR3a: the run guard G2 keeps the shares only when their largest modelled leg is at most
// RunGuardLegSeconds and at most RunGuardMargin x the largest leg of the committed plan.
func TestRunGuardKeepsTheSharesUnder720AndUnderTheMargin(t *testing.T) {
	t.Parallel()
	r := shardplan.RunGuard("1\t500\n2\t600\n", "1\t560\n2\t580\n")
	if r.Code != 0 || r.Stdout != "shares 600 580\n" {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 0 and %q", r.Code, r.Stdout, r.Stderr, "shares 600 580\n")
	}
}

func TestRunGuardRefusesALegOver720(t *testing.T) {
	t.Parallel()
	r := shardplan.RunGuard("1\t500\n2\t721\n", "1\t700\n2\t710\n")
	if r.Code != 1 || r.Stdout != "committed 721 710 a leg over 720 s\n" {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 1 and the reason", r.Code, r.Stdout, r.Stderr)
	}
}

func TestRunGuardRefusesMoreThanTheMarginOverTheCommittedPlan(t *testing.T) {
	t.Parallel()
	r := shardplan.RunGuard("1\t691\n2\t400\n", "1\t600\n2\t590\n")
	if r.Code != 1 || r.Stdout != "committed 691 600 over 1.15 x the committed plan\n" {
		t.Errorf("exit %d, stdout %q, stderr %q; want exit 1 and the reason", r.Code, r.Stdout, r.Stderr)
	}
	if r := shardplan.RunGuard("1\t690\n2\t400\n", "1\t600\n2\t590\n"); r.Code != 0 {
		t.Errorf("exactly 1.15 x: exit %d, stdout %q; want exit 0", r.Code, r.Stdout)
	}
}

func TestRunGuardRefusesWallsThatDoNotRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, shares, committed string }{
		{"no leg", "", "1\t5\n"},
		{"a line without seconds", "1\n", "1\t5\n"},
		{"seconds that are no number", "1\tabc\n", "1\t5\n"},
		{"a different leg count", "1\t5\n2\t5\n", "1\t5\n"},
		{"a repeated leg", "1\t5\n1\t6\n", "1\t5\n2\t5\n"},
	} {
		if r := shardplan.RunGuard(tc.shares, tc.committed); r.Code != 2 || !strings.Contains(r.Stderr, "run-guard") {
			t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 2 and a message", tc.name, r.Code, r.Stdout, r.Stderr)
		}
	}
}
