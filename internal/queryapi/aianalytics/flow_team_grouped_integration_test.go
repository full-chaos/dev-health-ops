//go:build integration

package aianalytics

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

const flowOrgScopedPick = "work_item_metrics_daily.org_id = {org_id:String} AND "
const flowOrgScopedWhere = "\n  AND org_id = {org_id:String}"

// The cells of the team entities of the flow opportunities read when no team is named (CHAOS-14772, also 14377 in
// Linear): each active team is read as its one-team read is (the team row, else the org row, else the legacy row; a live
// row first), so the entity of a co-owner team is the same as the answer for that team alone. Team T-A is the primary
// team of the items of scope S; T-B co-owns them, so T-B has 'team' rows only and no org row. HAVING data_days >= 5
// needs five days of rows. The measures are set so only LOW_THROUGHPUT fires (cycle 100 h, wip 0.2): its value is the
// summed items_completed of the entity.

func seedFlowGroupedTeams(ctx context.Context, t *testing.T, admin stdclickhouse.Conn, org string, teams ...string) {
	t.Helper()
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	for _, team := range teams {
		if err := admin.Exec(ctx, `INSERT INTO teams (id, team_uuid, name, repo_patterns, updated_at, org_id, is_active)
			VALUES (?, generateUUIDv4(), ?, ['org/*'], ?, ?, 1)`, team, team, at, org); err != nil {
			t.Fatalf("insert team %s: %v", team, err)
		}
	}
}

// flowDaysOf is five days (5..1 ago) of one team in one view; the items of the last day are items, the others hold 0.
func flowDaysOf(team, view string, items uint32, at time.Time) []flowTeamViewRow {
	var rows []flowTeamViewRow
	for d := 5; d >= 1; d-- {
		n := uint32(0)
		if d == 1 {
			n = items
		}
		rows = append(rows, flowTeamViewRow{d, team, flowNum(100), 0.2, n, at, view})
	}
	return rows
}

// flowEntities is the served opportunities of a no-team read as "KIND entity value", sorted (entities of one score have
// no fixed order).
func flowEntities(keys string) []string {
	if keys == "" {
		return nil
	}
	out := strings.Split(keys, "; ")
	sort.Strings(out)
	return out
}

func wantFlowEntities(t *testing.T, what, keys string, want ...string) {
	t.Helper()
	got := flowEntities(keys)
	sort.Strings(want)
	if strings.Join(got, "; ") != strings.Join(want, "; ") {
		t.Errorf("%s: got %q, want %q", what, got, want)
	}
}

// (1) The red cell. With no team named, a co-owner team has its entity, and it equals the read of that team alone.
func TestFlowGroupedTeamsReadEachTeamsView(t *testing.T) {
	ctx, admin, client := startFlowTeamView(t)
	t1, t2, _ := flowTeamViewVersions()
	const org = "org-14772-flow-grouped"
	seedFlowGroupedTeams(ctx, t, admin, org, "T-A", "T-B")
	// One item is co-owned: T-A holds it in its org row and its team row, T-B in its team row only.
	rows := flowDaysOf("T-A", "", 0, t1)
	rows = append(rows, flowDaysOf("T-A", "team", 1, t2)...)
	rows = append(rows, flowDaysOf("T-B", "team", 1, t2)...)
	rows = append(rows, flowTeamViewRow{1, "T-A", flowNum(100), 0.2, 1, t2, "org"})
	seedFlowTeamView(ctx, t, admin, org, rows)

	_, _, grouped := flowServed(ctx, t, client, org, "")
	got := flowEntities(grouped)
	for _, team := range []string{"T-A", "T-B"} {
		_, _, one := flowServed(ctx, t, client, org, team)
		want := "LOW_THROUGHPUT " + team + " 1"
		if one != want {
			t.Errorf("entity %s: the one-team read is %q, want %q", team, one, want)
		}
		found := false
		for _, entity := range got {
			found = found || entity == one
		}
		if !found {
			t.Errorf("entity %s: the no-team read has no entity equal to its one-team read %q (got %q)", team, one, got)
		}
	}
	wantFlowEntities(t, "no team", grouped, "LOW_THROUGHPUT T-A 1", "LOW_THROUGHPUT T-B 1")
}

// (2) Live first: a retracted team row never hides the live org row; a team whose every view is retracted has no entity.
func TestFlowGroupedTeamsLiveFirst(t *testing.T) {
	ctx, admin, client := startFlowTeamView(t)
	t1, t2, t3 := flowTeamViewVersions()
	const org = "org-14772-flow-live"
	seedFlowGroupedTeams(ctx, t, admin, org, "T-A", "T-B")
	rows := flowDaysOf("T-A", "", 0, t1)
	rows = append(rows, flowTeamViewRow{1, "T-A", flowNum(100), 0.2, 1, t2, "org"},
		flowTeamViewRow{1, "T-A", flowNum(400), 0.99, 9, t1, "team"}, flowRetraction(1, "T-A", t3, "team"))
	// T-B: its only view is retracted on one day, so that day is no day of data and HAVING data_days >= 5 fails.
	rows = append(rows, flowDaysOf("T-B", "team", 1, t1)...)
	rows = append(rows, flowRetraction(1, "T-B", t3, "team"))
	seedFlowTeamView(ctx, t, admin, org, rows)
	_, _, keys := flowServed(ctx, t, client, org, "")
	wantFlowEntities(t, "no team", keys, "LOW_THROUGHPUT T-A 1")
}

// (3) Two organizations never mix: org B's team rows (the same team ids, other values) do not reach org A.
func TestFlowGroupedTeamsNeverMixTwoOrgs(t *testing.T) {
	ctx, admin, client := startFlowTeamView(t)
	t1, t2, _ := flowTeamViewVersions()
	const orgA, orgB = "org-14772-flow-two-a", "org-14772-flow-two-b"
	seedFlowGroupedTeams(ctx, t, admin, orgA, "T-A", "T-B")
	seedFlowGroupedTeams(ctx, t, admin, orgB, "T-A", "T-B")
	rowsA := flowDaysOf("T-A", "", 0, t1)
	rowsA = append(rowsA, flowDaysOf("T-A", "team", 1, t2)...)
	seedFlowTeamView(ctx, t, admin, orgA, rowsA)
	var rowsB []flowTeamViewRow
	for _, team := range []string{"T-A", "T-B"} {
		for d := 5; d >= 0; d-- {
			rowsB = append(rowsB, flowTeamViewRow{d, team, flowNum(500), 0.9, 7, t2, "team"})
		}
	}
	seedFlowTeamView(ctx, t, admin, orgB, rowsB)
	_, _, keys := flowServed(ctx, t, client, orgA, "")
	wantFlowEntities(t, "org A no team (org B holds T-B rows only)", keys, "LOW_THROUGHPUT T-A 1")

	// The mutant arm: the same statement with both org_id predicates cut out (the pick's and the outer one) and no
	// active-team filter must see org B's T-B, so the plant can tell the reads apart.
	if !strings.Contains(teamFlowStatement, flowOrgScopedPick) || !strings.Contains(teamFlowStatement, flowOrgScopedWhere) {
		t.Fatalf("the statement holds no org_id predicate to cut:\n%s", teamFlowStatement)
	}
	mutant := strings.ReplaceAll(strings.ReplaceAll(teamFlowStatement, flowOrgScopedPick, ""), flowOrgScopedWhere, "")
	mutant = strings.ReplaceAll(mutant, "@@TEAM@@", "")
	rows, err := admin.Query(ctx, mutant, stdclickhouse.Named("window_days", uint32(flowTeamViewWindow)))
	if err != nil {
		t.Fatalf("mutant read: %v", err)
	}
	defer rows.Close()
	seenB := false
	for rows.Next() {
		var entity string
		var days uint64
		var cycle, wip, items *float64
		if err := rows.Scan(&entity, &days, &cycle, &wip, &items); err != nil {
			t.Fatalf("mutant scan: %v", err)
		}
		seenB = seenB || (entity == "T-B")
	}
	if !seenB {
		t.Error("mutant: the team statement with no org_id predicate does not see org B's T-B, the plant cannot tell")
	}
}
