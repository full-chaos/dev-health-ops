package compoundingrisk

import (
	"context"
	"reflect"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// CHAOS-15245: a repoIds list of only blank ids reads no rows and never
// widens to the whole org; blank ids beside real ids are dropped.

const noBreakSpace = "\xc2\xa0"

func blankArms() []repoIdsArm {
	return []repoIdsArm{
		{name: "REPO", breakout: model.CompoundingRiskScopeRepo},
		{name: "REPO-team-named", breakout: model.CompoundingRiskScopeRepo, teamIDs: []string{"big"}},
		{name: "TEAM", breakout: model.CompoundingRiskScopeTeam},
		{name: "TEAM-team-named", breakout: model.CompoundingRiskScopeTeam, teamIDs: []string{"big"}},
		{name: "REPO-day-given", breakout: model.CompoundingRiskScopeRepo, day: true},
		{name: "TEAM-day-given", breakout: model.CompoundingRiskScopeTeam, day: true},
	}
}

func TestBlankOnlyRepoIdsReadNoRowsAndSendNoStatement(t *testing.T) {
	now := sweepNow()
	lists := map[string][]string{
		"empty-string":    {""},
		"spaces":          {"  "},
		"tab":             {"\t"},
		"no-break-space":  {noBreakSpace},
		"empty-and-space": {"", " "},
	}
	for name, ids := range lists {
		for _, a := range blankArms() {
			t.Run(name+"/"+a.name, func(t *testing.T) {
				rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
				got, err := Resolve(context.Background(), rec, sweepOrg, a.filter(ids), now)
				if err != nil {
					t.Fatalf("blank-only repoIds %q: %v", ids, err)
				}
				if len(rec.statements) != 0 {
					t.Errorf("%d statements sent; want 0", len(rec.statements))
				}
				if got == nil || got.Rows == nil || got.Trend == nil || len(got.Rows) != 0 || len(got.Trend) != 0 {
					t.Errorf("result %+v; want non-nil empty Rows and Trend", got)
				}
				if got != nil && (got.OrgID != sweepOrg || got.Breakout != a.breakout) {
					t.Errorf("OrgID %q Breakout %v; want %q %v", got.OrgID, got.Breakout, sweepOrg, a.breakout)
				}
			})
		}
	}
}

func TestMixedBlankAndRealRepoIdsBindOnlyTheRealIds(t *testing.T) {
	now := sweepNow()
	lists := map[string][]string{
		"empty-and-real":          {"", bigRepoID(0)},
		"no-break-space-and-real": {noBreakSpace, bigRepoID(0), "  "},
	}
	for name, ids := range lists {
		for _, a := range blankArms() {
			t.Run(name+"/"+a.name, func(t *testing.T) {
				rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
				if _, err := Resolve(context.Background(), rec, sweepOrg, a.filter(ids), now); err != nil {
					t.Fatal(err)
				}
				bound := 0
				for i, b := range rec.bindings {
					v := bindingOf(b, "repo_ids")
					if v == nil {
						continue
					}
					bound++
					if !reflect.DeepEqual(v, []string{bigRepoID(0)}) {
						t.Errorf("statement %d binds repo_ids %q; want [%s]", i, v, bigRepoID(0))
					}
				}
				if a.breakout == model.CompoundingRiskScopeRepo && len(a.teamIDs) == 0 && bound == 0 {
					t.Errorf("no statement binds repo_ids; want the real id bound")
				}
			})
		}
	}
}

func TestAbsentNilAndEmptyRepoIdsStayWholeOrg(t *testing.T) {
	now := sweepNow()
	run := func(f *model.CompoundingRiskFilterInput) *sweepRecorder {
		rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
		if _, err := Resolve(context.Background(), rec, sweepOrg, f, now); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	absent := run(nil)
	if len(absent.statements) == 0 || bindingOf(absent.bindings[0], "repo_ids") != nil {
		t.Fatalf("absent filter: %d statements, first binds repo_ids %v; want a whole-org read", len(absent.statements), bindingOf(absent.bindings[0], "repo_ids") != nil)
	}
	for name, ids := range map[string][]string{"nil-repoIds": nil, "empty-repoIds": {}} {
		t.Run(name, func(t *testing.T) {
			rec := run(&model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, RepoIds: ids, TrendDays: 30})
			if !reflect.DeepEqual(rec.statements, absent.statements) || !reflect.DeepEqual(rec.bindings, absent.bindings) {
				t.Errorf("statements or bindings differ from the absent-filter read (%d vs %d statements)", len(rec.statements), len(absent.statements))
			}
		})
	}
}

func TestBlankRepoIdsOver500AreStillRefused(t *testing.T) {
	ids := make([]string, maxRows+1)
	for i := range ids {
		ids[i] = " " + noBreakSpace
	}
	for _, a := range blankArms() {
		t.Run(a.name, func(t *testing.T) {
			rec := &recordClient{}
			got, err := Resolve(context.Background(), rec, sweepOrg, a.filter(ids), sweepNow())
			wantRepoIdsRefused(t, got, err, maxRows+1)
			if len(rec.statements) != 0 {
				t.Errorf("%d statements ran; want 0", len(rec.statements))
			}
		})
	}
}
