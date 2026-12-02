//go:build integration

package sankey

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The cells of the team-set sankey reads (CHAOS-10665), through BuildResponse: mode "expense" and mode "state". The
// plant (day D = 1 day ago, scope S): item X, primary team T-A, co-owner T-B; item Y, primary T-C, co-owners T-A and
// T-B. The org writer stores X under T-A and Y under T-C; each team row sums the items the team owns; the team-set
// writer stores one row per owning set: "T-A<US>T-B" (X) and "T-A<US>T-B<US>T-C" (Y). The writer is not in this PR:
// the cells plant the rows. A row of value v is the row of sankeyTVRow (team_view_integration_test.go), so a sum S of
// the v values gives expense Planned->Unplanned S and Unplanned->Rework S/2, state 3S, 2S and S. No canceled item is
// stored, so the abandonment link is dropped.

func sankeyTSKey(teams ...string) string { return strings.Join(teams, "\x1f") }

func sankeyTSPlant(at time.Time) []sankeyTVRow {
	return []sankeyTVRow{
		{1, "T-A", 1, at, "org"}, {1, "T-C", 1, at, "org"},
		{1, "T-A", 2, at, "team"}, {1, "T-B", 2, at, "team"}, {1, "T-C", 1, at, "team"},
		{1, sankeyTSKey("T-A", "T-B"), 1, at, "teamset"}, {1, sankeyTSKey("T-A", "T-B", "T-C"), 1, at, "teamset"},
	}
}

// wantSankeyTS compares both modes of one selection to the answers of the sum s of the v values.
func wantSankeyTS(ctx context.Context, t *testing.T, client QueryClient, org, what string, s float64, teams ...string) {
	t.Helper()
	expense := "nodes=[Planned work/planned, Unplanned work/unplanned, Rework/rework, Abandonment / rewrite/abandonment] links=[" +
		fmt.Sprintf("Planned work>Unplanned work=%g, Unplanned work>Rework=%g", s, s/2) + "]"
	state := "nodes=[Todo/state, In Progress/state, In Review/state, Done/state] links=[" +
		fmt.Sprintf("Todo>In Progress=%g, In Progress>In Review=%g, In Review>Done=%g", 3*s, 2*s, s) + "]"
	if s == 0 {
		expense, state = sankeyTVExpenseNone, sankeyTVStateNone
	}
	wantSankeyTV(t, what+" expense", sankeyTVSummary(sankeyTVServe(ctx, t, client, org, "expense", teams...)), expense)
	wantSankeyTV(t, what+" state", sankeyTVSummary(sankeyTVServe(ctx, t, client, org, "state", teams...)), state)
}

// RED CELL (companion of TestOperatingReviewTeamSetCountsACoOwnedItemOnce). A team set counts an item that two of its
// teams own once, also when its primary team is outside the set: [T-A, T-B] and [T-B, T-C] read X and Y once each
// (S = 2; the org form reads X only, or Y only: S = 1). One team and no team are as before. O3 holds Y alone: the set
// reads it, the org form read nothing.
func TestSankeyTeamSetCountsACoOwnedItemOnce(t *testing.T) {
	ctx, admin, client := startSankeyTV(t)
	t1, _, _ := sankeyTVVersions()
	const o1, o2, o3 = "org-10665-sankey-o1", "org-10665-sankey-o2", "org-10665-sankey-o3"
	seedSankeyTV(ctx, t, admin, o1, sankeyTSPlant(t1))
	seedSankeyTV(ctx, t, admin, o2, []sankeyTVRow{{1, "T-A", 5, t1, "org"}, {1, "T-A", 5, t1, "team"}, {1, "T-A", 5, t1, "teamset"}})
	seedSankeyTV(ctx, t, admin, o3, []sankeyTVRow{
		{1, "T-C", 1, t1, "org"}, {1, "T-A", 1, t1, "team"}, {1, "T-B", 1, t1, "team"}, {1, "T-C", 1, t1, "team"},
		{1, sankeyTSKey("T-A", "T-B", "T-C"), 1, t1, "teamset"},
	})
	wantSankeyTS(ctx, t, client, o1, "set T-A+T-B", 2, "T-A", "T-B")
	wantSankeyTS(ctx, t, client, o1, "set T-B+T-C", 2, "T-B", "T-C")
	wantSankeyTS(ctx, t, client, o3, "set T-A+T-B, Y alone (primary T-C outside the set)", 1, "T-A", "T-B")
	// One team reads the team view, no team the org view: unchanged.
	wantSankeyTS(ctx, t, client, o1, "one team T-A", 2, "T-A")
	wantSankeyTS(ctx, t, client, o1, "no team", 2)
	// Control: O2's own rows are read for O2 and never into O1.
	wantSankeyTS(ctx, t, client, o2, "O2 set T-A+T-B (control)", 5, "T-A", "T-B")
}

// The org form where no live team-set row exists: a day before the writer (2 days ago, org rows only) reads its org
// rows, and a (day, scope) whose team-set rows are all retracted reads its live org rows, never 0.
func TestSankeyTeamSetFallsBackToTheOrgForm(t *testing.T) {
	ctx, admin, client := startSankeyTV(t)
	t1, t2, _ := sankeyTVVersions()
	const preRoll, retracted = "org-10665-sankey-preroll", "org-10665-sankey-retracted"
	seedSankeyTV(ctx, t, admin, preRoll, append(sankeyTSPlant(t1), sankeyTVRow{2, "T-A", 1, t1, "org"}))
	seedSankeyTV(ctx, t, admin, retracted, append(sankeyTSPlant(t1),
		sankeyTVRow{1, sankeyTSKey("T-A", "T-B"), 0, t2, "teamset"}, sankeyTVRow{1, sankeyTSKey("T-A", "T-B", "T-C"), 0, t2, "teamset"}))
	wantSankeyTS(ctx, t, client, preRoll, "pre-roll day reads the org form (1), the day of the rows the team-set rows (2)", 3, "T-A", "T-B")
	wantSankeyTS(ctx, t, client, retracted, "retracted team-set rows read the live org row of T-A", 1, "T-A", "T-B")
}

// A team-set row (huge values, key "T-A<US>T-B") leaves every read of one team and of no team as it is: the whole
// served Response equals the one without the row.
func TestSankeyTeamSetRowLeavesOneTeamAndOrgAnswersAsTheyAre(t *testing.T) {
	ctx, admin, client := startSankeyTV(t)
	t1, t2, t3 := sankeyTVVersions()
	const plain, planted = "org-10665-sankey-plain", "org-10665-sankey-planted"
	rows := append(sankeyTVOrgWriterDays(t1, t2, t3), sankeyTVRow{1, "P", 9, t2, "team"}, sankeyTVRow{2, "C", 5, t2, "team"})
	seedSankeyTV(ctx, t, admin, plain, rows)
	seedSankeyTV(ctx, t, admin, planted, append(append([]sankeyTVRow{}, rows...), sankeyTVRow{1, sankeyTSKey("P", "C"), 900, t2, "teamset"}))
	seedSankeyTVCycles(ctx, t, admin, plain, 2, 1)
	seedSankeyTVCycles(ctx, t, admin, planted, 2, 1)
	for _, mode := range []string{"expense", "state"} {
		for _, teams := range [][]string{{"P"}, {"C"}, nil, {"Q"}} {
			got := sankeyTVServed(t, sankeyTVServe(ctx, t, client, planted, mode, teams...))
			wantSankeyTV(t, fmt.Sprintf("%s %v", mode, teams), got, sankeyTVServed(t, sankeyTVServe(ctx, t, client, plain, mode, teams...)))
		}
	}
}
