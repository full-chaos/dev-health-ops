//go:build integration

package operatingreview

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"
)

// The cells of the team-set reads of the operating review (CHAOS-10665): fetchWorkItems and fetchStateDurations for
// several teams. The plant (day D = 2, scope S): item X, primary team T-A, co-owner T-B; item Y, primary T-C,
// co-owners T-A and T-B. The org writer stores X under T-A and Y under T-C; each team row sums the items the team
// owns; the team-set writer stores one row per owning set: "T-A<US>T-B" (X) and "T-A<US>T-B<US>T-C" (Y). The writer
// is not in this PR: the cells plant the rows.

func orTSKey(teams ...string) string { return strings.Join(teams, "\x1f") }

// orTSRows is the plant on day d. X: 1 item, wip 1, cycle 10, wip age 100, touched 2, duration 20. Y: 1 item, wip 2,
// cycle 30, wip age 300, touched 4, duration 40.
func orTSRows(d int, at time.Time) []orTVRow {
	return []orTVRow{
		{d, "T-A", "org", at, 1, 1, 10, 100, 2, 20}, {d, "T-C", "org", at, 1, 2, 30, 300, 4, 40},
		{d, "T-A", "team", at, 2, 2, 20, 200, 6, 60}, {d, "T-B", "team", at, 2, 2, 20, 200, 6, 60}, {d, "T-C", "team", at, 1, 2, 30, 300, 4, 40},
		{d, orTSKey("T-A", "T-B"), "teamset", at, 1, 1, 10, 100, 2, 20}, {d, orTSKey("T-A", "T-B", "T-C"), "teamset", at, 1, 2, 30, 300, 4, 40},
	}
}

// X and Y once each: throughput 1+1, wip max(1,2), cycle avg(10,30), wip age avg(100,300), state avg(20,40).
const orTSBothItems = "team=nil week=2026-10-19/2026-10-12 throughput=2/true wip_count=2/true cycle_time_p50_hours=20/true wip_age_p90_hours=200/true state_duration_hours=30/true"

// RED CELL. A team set counts an item that two of its teams own once, also when its primary team is outside the set:
// [T-A, T-B] and [T-B, T-C] read X and Y once each (the org form reads X only, or Y only). One team and no team are as
// before. O3 holds Y alone (no team of [T-A, T-B] is its primary): the set reads it, the org form read nothing.
func TestOperatingReviewTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, admin, client := startOperatingReviewSchema(t)
	_, at, _ := orTVVersions()
	const o1, o2, o3 = "org-10665-or-o1", "org-10665-or-o2", "org-10665-or-o3"
	seedOrTV(ctx, t, admin, o1, orTSRows(2, at))
	seedOrTV(ctx, t, admin, o2, []orTVRow{{2, "T-A", "org", at, 5, 5, 50, 500, 8, 80}, {2, "T-A", "team", at, 5, 5, 50, 500, 8, 80}, {2, "T-A", "teamset", at, 5, 5, 50, 500, 8, 80}})
	seedOrTV(ctx, t, admin, o3, []orTVRow{
		{2, "T-C", "org", at, 1, 2, 30, 300, 4, 40}, {2, "T-A", "team", at, 1, 2, 30, 300, 4, 40}, {2, "T-B", "team", at, 1, 2, 30, 300, 4, 40},
		{2, "T-C", "team", at, 1, 2, 30, 300, 4, 40}, {2, orTSKey("T-A", "T-B", "T-C"), "teamset", at, 1, 2, 30, 300, 4, 40},
	})
	wantOrTV(ctx, t, client, o1, "set T-A+T-B", orTSBothItems, nil, "T-A", "T-B")
	wantOrTV(ctx, t, client, o1, "set T-B+T-C", orTSBothItems, nil, "T-B", "T-C")
	wantOrTV(ctx, t, client, o3, "set T-A+T-B, Y alone (primary T-C outside the set)",
		"team=nil week=2026-10-19/2026-10-12 throughput=1/true wip_count=2/true cycle_time_p50_hours=30/true wip_age_p90_hours=300/true state_duration_hours=40/true", nil, "T-A", "T-B")
	// One team reads the team view, no team the org view: unchanged.
	wantOrTV(ctx, t, client, o1, "one team T-A", "team=T-A week=2026-10-19/2026-10-12 throughput=2/true wip_count=2/true cycle_time_p50_hours=20/true wip_age_p90_hours=200/true state_duration_hours=60/true", nil, "T-A")
	wantOrTV(ctx, t, client, o1, "no team", orTSBothItems, nil)
	// Control: O2's own rows are read for O2 and never into O1.
	wantOrTV(ctx, t, client, o2, "O2 set T-A+T-B (control)",
		"team=nil week=2026-10-19/2026-10-12 throughput=5/true wip_count=5/true cycle_time_p50_hours=50/true wip_age_p90_hours=500/true state_duration_hours=80/true", nil, "T-A", "T-B")
}

// The org form where no live team-set row exists: a day before the writer (D1, org rows only) reads its org rows, and a
// (day, scope) whose team-set rows are all retracted reads its live org rows, never 0.
func TestOperatingReviewTeamSetFallsBackToTheOrgForm(t *testing.T) {
	ctx, admin, client := startOperatingReviewSchema(t)
	t1, t2, t3 := orTVVersions()
	const preRoll, retracted = "org-10665-or-preroll", "org-10665-or-retracted"
	seedOrTV(ctx, t, admin, preRoll, append(orTSRows(2, t2), orTVRow{1, "T-A", "org", t1, 1, 1, 10, 100, 2, 20}))
	seedOrTV(ctx, t, admin, retracted, append(orTSRows(2, t2),
		orTVRow{2, orTSKey("T-A", "T-B"), "teamset", t3, 0, 0, -1, -1, 0, 0}, orTVRow{2, orTSKey("T-A", "T-B", "T-C"), "teamset", t3, 0, 0, -1, -1, 0, 0}))
	for _, c := range []struct{ org, what, want string }{
		{preRoll, "pre-roll day D1 reads the org form, D2 the team-set rows", "throughput=3/true"},
		{retracted, "retracted team-set rows read the live org rows", "throughput=1/true"},
	} {
		if got, _, _ := orTVServed(ctx, t, client, c.org, nil, "T-A", "T-B"); !strings.Contains(got, c.want) {
			t.Errorf("%s: got %s, want %s", c.what, got, c.want)
		}
	}
}

// A team-set row (huge values, key "T-A<US>T-B") leaves every read of one team and of no team as it is: the whole
// served review equals the one without the row (byte-equal, the organization id replaced).
func TestOperatingReviewTeamSetRowLeavesOneTeamAndOrgAnswersAsTheyAre(t *testing.T) {
	ctx, admin, client := startOperatingReviewSchema(t)
	t1, t2, t3 := orTVVersions()
	const plain, planted = "org-10665-or-plain", "org-10665-or-planted"
	rows := append(orTVOrgWriterDays(t1, t2, t3), orTVTeamRows(t1, t2)...)
	seedOrTV(ctx, t, admin, plain, rows)
	seedOrTV(ctx, t, admin, planted, append(append([]orTVRow{}, rows...), orTVRow{2, orTSKey("P", "C"), "teamset", t2, 900, 900, 9000, 9000, 900, 9000}))
	for _, teams := range [][]string{{"P"}, {"C"}, nil, {"Q"}} {
		wantEqualServed(ctx, t, client, plain, planted, teams)
	}
}

func wantEqualServed(ctx context.Context, t *testing.T, client QueryClient, plain, planted string, teams []string) {
	t.Helper()
	want, _, wantRaw := orTVServed(ctx, t, client, plain, nil, teams...)
	got, _, gotRaw := orTVServed(ctx, t, client, planted, nil, teams...)
	// The served review carries its organization id (computeReview OrgID): the two orgs differ in that id only.
	gotRaw = strings.ReplaceAll(gotRaw, planted, plain)
	if got != want || gotRaw != wantRaw {
		t.Errorf("teams %v: planted %s (sha %x), plain %s (sha %x)", teams, got, sha256.Sum256([]byte(gotRaw)), want, sha256.Sum256([]byte(wantRaw)))
	}
}
