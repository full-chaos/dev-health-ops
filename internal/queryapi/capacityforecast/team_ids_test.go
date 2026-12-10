package capacityforecast

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/vektah/gqlparser/v2/gqlerror"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

// CHAOS-7964: capacityForecast reads EVERY selected team. Before, only the
// single teamId reached ClickHouse and the list of teams the web sends was
// reduced to its first element.

func strPtr(value string) *string { return &value }

func TestSelectedTeams(t *testing.T) {
	cases := []struct {
		name      string
		input     model.CapacityForecastInput
		wantIDs   []string
		wantLabel *string
	}{
		{"nothing is org-wide", model.CapacityForecastInput{}, nil, nil},
		{"deprecated teamId is a one-item list", model.CapacityForecastInput{TeamID: strPtr("a")}, []string{"a"}, strPtr("a")},
		{"deprecated empty teamId is org-wide and echoed as sent", model.CapacityForecastInput{TeamID: strPtr("")}, nil, strPtr("")},
		{"one teamIds item is labelled", model.CapacityForecastInput{TeamIds: []string{"a"}}, []string{"a"}, strPtr("a")},
		{"two teams carry no label", model.CapacityForecastInput{TeamIds: []string{"a", "b"}}, []string{"a", "b"}, nil},
		{"teamIds wins over teamId", model.CapacityForecastInput{TeamID: strPtr("z"), TeamIds: []string{"a", "b"}}, []string{"a", "b"}, nil},
		{"repeats and empties collapse, order kept", model.CapacityForecastInput{TeamIds: []string{"b", "", "a", "b"}}, []string{"b", "a"}, nil},
		{"whitespace-only ids are dropped beside a real id", model.CapacityForecastInput{TeamIds: []string{"  ", "a"}}, []string{"a"}, strPtr("a")},
		{"repeats of one team are that team", model.CapacityForecastInput{TeamIds: []string{"a", "a"}}, []string{"a"}, strPtr("a")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, label := selectedTeams(&tc.input)
			if !reflect.DeepEqual(ids, tc.wantIDs) {
				t.Errorf("ids: got %v, want %v", ids, tc.wantIDs)
			}
			switch {
			case label == nil && tc.wantLabel != nil, label != nil && tc.wantLabel == nil:
				t.Errorf("label: got %v, want %v", label, tc.wantLabel)
			case label != nil && *label != *tc.wantLabel:
				t.Errorf("label: got %q, want %q", *label, *tc.wantLabel)
			}
		})
	}
}

func runWith(t *testing.T, input *model.CapacityForecastInput) (*model.CapacityForecast, *fakeClient) {
	t.Helper()
	input.HistoryDays, input.Simulations = 30, 50
	history := throughputRows(t, 2, 4, 6, 8, 10)
	if ids, _ := selectedTeams(input); len(ids) > 1 {
		history = teamSetThroughputRows(t, 2, 4, 6, 8, 10)
	}
	client := &fakeClient{responses: []*fakeRowScanner{history, backlogRows(30)}}
	got, err := ResolveForecast(context.Background(), client, "org-7", input, day(t, "2026-09-01"))
	if err != nil {
		t.Fatalf("ResolveForecast: %v", err)
	}
	if got == nil {
		t.Fatal("got nil, want a forecast")
	}
	return got, client
}

func TestResolveForecastBindsEverySelectedTeamUnderIN(t *testing.T) {
	got, client := runWith(t, &model.CapacityForecastInput{TeamIds: []string{"team-a", "team-b"}})

	if len(client.statements) != 2 {
		t.Fatalf("queries: got %d, want throughput and backlog", len(client.statements))
	}
	for index, statement := range client.statements {
		if !strings.Contains(statement, "team_id IN {team_ids:Array(String)}") {
			t.Errorf("statement %d has no typed IN predicate:\n%s", index, statement)
		}
		if strings.Contains(statement, "team_id = {team_id:String}") {
			t.Errorf("statement %d still filters on one team:\n%s", index, statement)
		}
		if strings.Contains(statement, "team-a") || strings.Contains(statement, "team-b") {
			t.Errorf("statement %d carries a team id in its text; ids must be bound:\n%s", index, statement)
		}
		value, ok := bindingValue(client.bindings[index], "team_ids")
		if !ok {
			t.Fatalf("statement %d binds no team_ids", index)
		}
		if want := []string{"team-a", "team-b"}; !reflect.DeepEqual(value, want) {
			t.Errorf("statement %d team_ids: got %#v, want a typed []string %v", index, value, want)
		}
	}
	// Each source is the team-set view (CHAOS-10665): the set is its own predicate, in the org form's IN, and the
	// outer WHERE holds none. The throughput statement holds it once; the backlog statement repeats the source in the
	// max(day) subquery.
	if n := strings.Count(client.statements[0], "team_id IN {team_ids:Array(String)}"); n != 1 {
		t.Errorf("throughput: the IN predicate appears %d times, want 1 (the team-set source)", n)
	}
	if n := strings.Count(client.statements[1], "team_id IN {team_ids:Array(String)}"); n != 2 {
		t.Errorf("backlog: the IN predicate appears %d times, want 2 (the team-set source, in the statement and in the max(day) subquery)", n)
	}
	if got.TeamID != nil {
		t.Errorf("teamId: got %q, want null for several teams (no invented first team)", *got.TeamID)
	}
}

func TestResolveForecastOneTeamKeepsTheSingleBind(t *testing.T) {
	for name, input := range map[string]*model.CapacityForecastInput{
		"teamIds one item":     {TeamIds: []string{"team-a"}},
		"deprecated teamId":    {TeamID: strPtr("team-a")},
		"teamIds beats teamId": {TeamID: strPtr("team-z"), TeamIds: []string{"team-a"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, client := runWith(t, input)
			for index := range client.statements {
				if !strings.Contains(client.statements[index], "team_id = {team_id:String}") {
					t.Errorf("statement %d: single-team text changed:\n%s", index, client.statements[index])
				}
				if value, _ := bindingValue(client.bindings[index], "team_id"); value != "team-a" {
					t.Errorf("statement %d team_id: got %v, want team-a", index, value)
				}
			}
			if got.TeamID == nil || *got.TeamID != "team-a" {
				t.Errorf("teamId: got %v, want team-a", got.TeamID)
			}
		})
	}
}

func TestResolveForecastBlankOnlyTeamIDsReadNothing(t *testing.T) {
	for name, input := range map[string]*model.CapacityForecastInput{
		"empty strings":      {TeamIds: []string{"", ""}},
		"one empty string":   {TeamIds: []string{""}},
		"whitespace only":    {TeamIds: []string{"", " ", "\t"}},
		"blank beats teamId": {TeamID: strPtr("team-z"), TeamIds: []string{""}},
	} {
		t.Run(name, func(t *testing.T) {
			input.HistoryDays, input.Simulations = 30, 50
			client := &fakeClient{responses: []*fakeRowScanner{throughputRows(t, 2, 4, 6, 8, 10), backlogRows(30)}}
			got, err := ResolveForecast(context.Background(), client, "org-7", input, day(t, "2026-09-01"))
			if err != nil {
				t.Fatalf("ResolveForecast: %v", err)
			}
			if got != nil {
				t.Errorf("got a forecast %+v, want null: a blank-only selection names no team", got)
			}
			if len(client.statements) != 0 {
				t.Errorf("a blank-only selection ran %d queries, want none:\n%v", len(client.statements), client.statements)
			}
		})
	}
}

func TestResolveForecastBlankOnlyTeamIDsStillValidateSimulations(t *testing.T) {
	scopes := map[string][]string{
		"empty string":    {""},
		"whitespace only": {"\t", " "},
	}
	for scopeName, teamIDs := range scopes {
		for _, withTeamID := range []bool{false, true} {
			for _, simulations := range []int{0, -1, maxSimulations + 1} {
				name := fmt.Sprintf("%s teamId=%v simulations=%d", scopeName, withTeamID, simulations)
				t.Run(name, func(t *testing.T) {
					input := &model.CapacityForecastInput{TeamIds: teamIDs, HistoryDays: 30, Simulations: simulations}
					if withTeamID {
						input.TeamID = strPtr("team-z")
					}
					client := &fakeClient{responses: []*fakeRowScanner{throughputRows(t, 2, 4, 6, 8, 10), backlogRows(30)}}
					got, err := ResolveForecast(context.Background(), client, "org-7", input, day(t, "2026-09-01"))
					if got != nil {
						t.Errorf("got a forecast %+v, want a rejection", got)
					}
					gqlErr, ok := err.(*gqlerror.Error)
					if !ok {
						t.Fatalf("error is %T (%v), want *gqlerror.Error", err, err)
					}
					if code, _ := gqlErr.Extensions["code"].(string); code != "BAD_USER_INPUT" {
						t.Errorf("extensions.code = %v, want BAD_USER_INPUT", gqlErr.Extensions["code"])
					}
					if field, _ := gqlErr.Extensions["field"].(string); field != "simulations" {
						t.Errorf("extensions.field = %v, want simulations", gqlErr.Extensions["field"])
					}
					if len(client.statements) != 0 {
						t.Errorf("ran %d queries, want none:\n%v", len(client.statements), client.statements)
					}
				})
			}
		}
	}
}

func TestResolveForecastNoTeamIsOrgWide(t *testing.T) {
	for name, input := range map[string]*model.CapacityForecastInput{
		"absent":    {},
		"null":      {TeamIds: nil},
		"empty":     {TeamIds: []string{}},
		"blank mix": {TeamIds: []string{"", "team-a"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, client := runWith(t, input)
			wantTeam := name == "blank mix"
			for index, statement := range client.statements {
				if got := strings.Contains(statement, "{team_id"); got != wantTeam {
					t.Errorf("statement %d filters on a team: got %v, want %v:\n%s", index, got, wantTeam, statement)
				}
			}
		})
	}
}

// The table holds one pre-aggregated row per (org, provider, day, work_scope,
// team) with no item key (chmigrate/baseline/head.json: ORDER BY org_id,
// provider, day, work_scope_id, team_id). So the only double-count risk under
// IN is a join or a second source multiplying rows; pin that the read stays a
// single-table SUM over the newest version of each key (capacityOrgNewest).
func TestMultiTeamReadsAreASingleTableSumWithoutAJoin(t *testing.T) {
	_, client := runWith(t, &model.CapacityForecastInput{TeamIds: []string{"team-a", "team-b"}})
	for index, statement := range client.statements {
		if strings.Contains(strings.ToUpper(statement), "JOIN") {
			t.Errorf("statement %d joins; a join could count a row once per team:\n%s", index, statement)
		}
		if got := strings.Count(statement, "FROM work_item_metrics_daily WHERE work_item_metrics_daily.org_id = {org_id:String}"); got < 1 {
			t.Errorf("statement %d does not read the newest version of each key of work_item_metrics_daily:\n%s", index, statement)
		}
	}
	if !strings.Contains(client.statements[0], "GROUP BY day") || strings.Contains(client.statements[0], "GROUP BY day,") {
		t.Errorf("throughput must group by day alone so teams add up per day:\n%s", client.statements[0])
	}
}
