package shardplan

import (
	"math"
	"strconv"
	"strings"
)

// The run guard G2 of the share hand-off (CHAOS-15209 S3c): the shares plan a run only when the modelled test legs stay
// clear of the leg wall cap and close to the plan of the committed split rows.
const (
	// RunGuardLegSeconds is the largest modelled leg the shares may plan: 0.8 x the 900 s fail line of a test leg
	// (GO_TEST_SHARD_WALL_FAIL_SECONDS), a margin for runner noise the model does not see.
	RunGuardLegSeconds = 720
	// RunGuardMargin is how far the largest modelled leg of the shares may exceed that of the committed plan: more is a
	// share table that packs worse than the rows it replaces.
	RunGuardMargin = 1.15
)

const runGuardPrefix = "shardplan run-guard: "

// RunGuard decides between the two test-plan -walls outputs (leg<TAB>seconds, legs 1..n once each, the same n in both). It
// prints "shares <max shares> <max committed>" and exits 0 when the largest leg of the shares is at most RunGuardLegSeconds
// and at most RunGuardMargin x the largest committed leg; else it prints "committed <max shares> <max committed> <reason>"
// and exits 1. Walls that do not read exit 2.
func RunGuard(shares, committed string) Result {
	var maxes [2]float64
	legs := -1
	for i, text := range []string{shares, committed} {
		m, n, err := maxWall(text)
		if err != "" {
			return Result{Stderr: runGuardPrefix + []string{"the shares", "the committed"}[i] + " walls: " + err + "\n", Code: 2}
		}
		if legs >= 0 && n != legs {
			return Result{Stderr: runGuardPrefix + "the shares walls have " + itoa(legs) + " leg(s), the committed walls " + itoa(n) + "\n", Code: 2}
		}
		legs = n
		maxes[i] = m
	}
	s, c := maxes[0], maxes[1]
	head := NumString(s) + " " + NumString(c)
	limit := round2(RunGuardMargin * c)
	switch {
	case s > RunGuardLegSeconds:
		return Result{Stdout: "committed " + head + " a leg over " + itoa(RunGuardLegSeconds) + " s\n", Code: 1}
	case s > limit:
		return Result{Stdout: "committed " + head + " over " + strconv.FormatFloat(RunGuardMargin, 'f', -1, 64) + " x the committed plan\n", Code: 1}
	}
	return Result{Stdout: "shares " + head + "\n"}
}

// maxWall reads one -walls output: the largest seconds and the number of legs, or what does not read.
func maxWall(text string) (float64, int, string) {
	seen := map[string]bool{}
	m := 0.0
	for _, line := range lines(text) {
		leg, secs, ok := strings.Cut(line, "\t")
		if !ok || !allDigits(leg) || Num(leg) < 1 || seen[leg] {
			return 0, 0, "a bad or repeated leg line: " + line
		}
		v, err := strconv.ParseFloat(secs, 64)
		if err != nil || v < 0 || math.IsInf(v, 0) || math.IsNaN(v) {
			return 0, 0, "the seconds of a leg are no number: " + line
		}
		seen[leg] = true
		m = math.Max(m, v)
	}
	if len(seen) == 0 {
		return 0, 0, "no leg"
	}
	return m, len(seen), ""
}
