package shardplan

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// The G2 receipt compare of the go-quality fan-in (CHAOS-15424). Each test leg writes one receipt line: the decision it planned
// from, "g2 <shares|committed> <max shares> <max committed> [reason] split <sha12>", or "g2 off" when it planned from the committed
// rows with no G2 decision. Every test leg of one run must hold the same line; else some tests could run twice or not at all.
var (
	g2TestLeg = regexp.MustCompile(`^test-[0-9]+-of-[0-9]+$`)
	g2Line    = regexp.MustCompile(`^g2 (off|(shares|committed) .+ split [0-9a-f]{12})$`)
)

const g2ComparePrefix = "shardplan g2-compare: "

// G2Receipt is the receipt file of one test leg: the leg name and the text of the file.
type G2Receipt struct {
	Leg  string
	Text string
}

// G2Compare compares the receipts of the legs in want (test legs only: a race leg never prints the G2 line). It prints the line
// every leg holds and the leg count and exits 0 when each wanted leg has one receipt and all lines are equal; exit 1 names each
// missing, extra, unreadable, repeated or different receipt (a different line names both legs); exit 2 is a want set that holds
// no leg, a repeated leg or a leg that is not a test leg.
func G2Compare(want []string, receipts []G2Receipt) Result {
	if len(want) == 0 {
		return Result{Stderr: g2ComparePrefix + "no test leg is expected\n", Code: 2}
	}
	wanted := map[string]bool{}
	for _, leg := range want {
		switch {
		case !g2TestLeg.MatchString(leg):
			return Result{Stderr: g2ComparePrefix + leg + " is not a test leg: a race or static leg prints no G2 line\n", Code: 2}
		case wanted[leg]:
			return Result{Stderr: g2ComparePrefix + "the expected leg " + leg + " is named twice\n", Code: 2}
		}
		wanted[leg] = true
	}
	held := map[string]string{}
	var faults, extra []string
	for _, r := range receipts {
		if _, dup := held[r.Leg]; dup {
			faults = append(faults, "two receipts for leg "+r.Leg)
			continue
		}
		line := strings.TrimSuffix(r.Text, "\n")
		if wanted[r.Leg] && !g2Line.MatchString(line) {
			held[r.Leg] = ""
			faults = append(faults, "leg "+r.Leg+" receipt does not read: "+strconv.Quote(r.Text))
			continue
		}
		held[r.Leg] = line
		if !wanted[r.Leg] {
			extra = append(extra, r.Leg)
		}
	}
	sort.Strings(extra)
	for _, leg := range extra {
		faults = append(faults, "receipt of "+leg+" is not a wanted leg")
	}
	first, line := "", ""
	for _, leg := range want {
		got, ok := held[leg]
		switch {
		case !ok:
			faults = append(faults, "leg "+leg+" has no receipt")
		case got == "":
		case first == "":
			first, line = leg, got
		case got != line:
			faults = append(faults, "leg "+first+" holds '"+line+"', leg "+leg+" holds '"+got+"'")
		}
	}
	if len(faults) > 0 {
		return Result{Stderr: g2ComparePrefix + strings.Join(faults, "\n"+g2ComparePrefix) + "\n", Code: 1}
	}
	return Result{Stdout: line + " x" + strconv.Itoa(len(want)) + "\n"}
}
