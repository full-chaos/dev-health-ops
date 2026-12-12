package compoundingrisk

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/graphqldate"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/teamscope"
)

// CHAOS-15259: a teamIds list of only blank ids reads no rows and never
// widens to the whole org; blank ids beside real ids are dropped.

type teamIdsArm struct {
	name     string
	breakout model.CompoundingRiskScope
	repoIDs  []string
	day      bool
}

func teamIdsArms() []teamIdsArm {
	var arms []teamIdsArm
	for _, a := range []teamIdsArm{
		{name: "REPO", breakout: model.CompoundingRiskScopeRepo},
		{name: "REPO-repo-named", breakout: model.CompoundingRiskScopeRepo, repoIDs: []string{bigRepoID(0)}},
		{name: "TEAM", breakout: model.CompoundingRiskScopeTeam},
		{name: "TEAM-repo-named", breakout: model.CompoundingRiskScopeTeam, repoIDs: []string{bigRepoID(0)}},
	} {
		arms = append(arms, a)
		a.name += "-day-given"
		a.day = true
		arms = append(arms, a)
	}
	return arms
}

func (a teamIdsArm) filter(teamIDs []string) *model.CompoundingRiskFilterInput {
	f := &model.CompoundingRiskFilterInput{Breakout: a.breakout, TeamIds: teamIDs, RepoIds: a.repoIDs, TrendDays: 30}
	if a.day {
		d := graphqldate.New(time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC))
		f.Day = &d
	}
	return f
}

func TestBlankOnlyTeamIdsReadNoRowsAndSendNoStatement(t *testing.T) {
	now := sweepNow()
	lists := map[string][]string{
		"empty-string":    {""},
		"spaces":          {"  "},
		"tab":             {"\t"},
		"no-break-space":  {noBreakSpace},
		"empty-and-space": {"", " "},
	}
	for name, ids := range lists {
		for _, a := range teamIdsArms() {
			t.Run(name+"/"+a.name, func(t *testing.T) {
				rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
				got, err := Resolve(context.Background(), rec, sweepOrg, a.filter(ids), now)
				if err != nil {
					t.Fatalf("blank-only teamIds %q: %v", ids, err)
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

func TestMixedBlankAndRealTeamIdsBindOnlyTheRealIds(t *testing.T) {
	now := sweepNow()
	lists := map[string][]string{
		"empty-and-real":          {"", "big"},
		"no-break-space-and-real": {noBreakSpace, "big", "  "},
	}
	for name, ids := range lists {
		for _, a := range teamIdsArms() {
			t.Run(name+"/"+a.name, func(t *testing.T) {
				rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
				if _, err := Resolve(context.Background(), rec, sweepOrg, a.filter(ids), now); err != nil {
					t.Fatal(err)
				}
				bound := 0
				for i, b := range rec.bindings {
					for _, x := range b {
						if list, ok := x.Value.([]string); ok && containsBlank(list) {
							t.Errorf("statement %d binds %s %q holding a blank id", i, x.Name, list)
						}
					}
					v := bindingOf(b, teamscope.BindingTeamIDs)
					if v == nil {
						continue
					}
					bound++
					if !reflect.DeepEqual(v, []string{"big"}) {
						t.Errorf("statement %d binds %s %q; want [big]", i, teamscope.BindingTeamIDs, v)
					}
				}
				if a.breakout == model.CompoundingRiskScopeTeam && bound == 0 {
					t.Errorf("no statement binds %s; want the real team bound", teamscope.BindingTeamIDs)
				}
			})
		}
	}
}

func TestAbsentNilAndEmptyTeamIdsStayWholeOrg(t *testing.T) {
	now := sweepNow()
	run := func(f *model.CompoundingRiskFilterInput) *sweepRecorder {
		rec := &sweepRecorder{sweepStore: &sweepStore{world: bigTeamWorld(now, false)}}
		if _, err := Resolve(context.Background(), rec, sweepOrg, f, now); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	absent := run(nil)
	if len(absent.statements) == 0 {
		t.Fatalf("absent filter sent no statement; want a whole-org read")
	}
	for _, b := range absent.bindings {
		if bindingOf(b, teamscope.BindingTeamIDs) != nil {
			t.Fatalf("absent filter binds %s; want a whole-org read", teamscope.BindingTeamIDs)
		}
	}
	for name, ids := range map[string][]string{"nil-teamIds": nil, "empty-teamIds": {}} {
		t.Run(name, func(t *testing.T) {
			rec := run(&model.CompoundingRiskFilterInput{Breakout: model.CompoundingRiskScopeRepo, TeamIds: ids, TrendDays: 30})
			if !reflect.DeepEqual(rec.statements, absent.statements) || !reflect.DeepEqual(rec.bindings, absent.bindings) {
				t.Errorf("statements or bindings differ from the absent-filter read (%d vs %d statements)", len(rec.statements), len(absent.statements))
			}
		})
	}
}

func TestBlankTeamIdsWithOver500RepoIdsAreStillRefused(t *testing.T) {
	ids := make([]string, maxRows+1)
	for i := range ids {
		ids[i] = bigRepoID(i)
	}
	for _, br := range []model.CompoundingRiskScope{model.CompoundingRiskScopeRepo, model.CompoundingRiskScopeTeam} {
		t.Run(string(br), func(t *testing.T) {
			rec := &recordClient{}
			f := &model.CompoundingRiskFilterInput{Breakout: br, TeamIds: []string{""}, RepoIds: ids, TrendDays: 30}
			got, err := Resolve(context.Background(), rec, sweepOrg, f, sweepNow())
			wantRepoIdsRefused(t, got, err, maxRows+1)
			if len(rec.statements) != 0 {
				t.Errorf("%d statements ran; want 0", len(rec.statements))
			}
		})
	}
}

func containsBlank(ids []string) bool {
	for _, id := range ids {
		if strings.TrimSpace(id) == "" {
			return true
		}
	}
	return false
}
