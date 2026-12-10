package throughputforecast

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
)

var blankOnlyTeamIDs = map[string][]string{
	"empty string":         {""},
	"two empty strings":    {"", ""},
	"space":                {" "},
	"tab and newline":      {"\t\n"},
	"empty and whitespace": {"", "  "},
}

// A list that names teams but holds only blank ids selects no team: the no-history payload, no read, never the org.
func TestResolveBlankOnlyTeamIDsReadNothing(t *testing.T) {
	for name, ids := range blankOnlyTeamIDs {
		for _, backlog := range []*int{nil, intPointer(7)} {
			t.Run(name, func(t *testing.T) {
				client := &fakeClient{responses: fullResponseSet(t, 120, 7)}
				got, err := Resolve(context.Background(), client, "org-1",
					model.ThroughputForecastInput{TeamIds: ids, BacklogSize: backlog, HistoryWeeks: 12}, mustDay(t, "2026-09-01"))
				if err != nil {
					t.Fatalf("Resolve: %v", err)
				}
				if client.calls != 0 {
					t.Fatalf("a blank-only selection ran %d queries, want none:\n%v", client.calls, client.statements)
				}
				if got == nil || got.ForecastID != noHistoryForecastID || !got.InsufficientHistory {
					t.Fatalf("got %+v, want the structured no-history payload", got)
				}
				if got.TeamID != nil {
					t.Errorf("teamId = %q, want null", *got.TeamID)
				}
				wantState, wantSize := model.ThroughputBacklogStateNoRows, 0
				if backlog != nil {
					wantState, wantSize = model.ThroughputBacklogStateSupplied, *backlog
				}
				if got.BacklogState != wantState || got.BacklogSize != wantSize {
					t.Errorf("backlog = %d %s, want %d %s", got.BacklogSize, got.BacklogState, wantSize, wantState)
				}
				assertZeroCoverage(t, got.EstimateCoverage)
			})
		}
	}
}

func TestResolveBlankOnlyTeamIDsStillRejectsANegativeSuppliedBacklog(t *testing.T) {
	client := &fakeClient{}
	_, err := Resolve(context.Background(), client, "org-1",
		model.ThroughputForecastInput{TeamIds: []string{" "}, BacklogSize: intPointer(-1), HistoryWeeks: 12}, mustDay(t, "2026-09-01"))
	if err == nil {
		t.Fatal("got nil error, want a rejection for a negative backlog")
	}
}

// A blank id beside a real id drops out: the real id scopes every read, main and overlay, and labels the result.
func TestResolveBlankIDsBesideARealIDAreDropped(t *testing.T) {
	cases := map[string]struct {
		ids       []string
		wantLabel string
		wantTeams []string
	}{
		"one team":  {[]string{"", "team-a", " "}, "team-a", []string{"team-a"}},
		"two teams": {[]string{" ", "team-a", "", "team-b"}, "", []string{"team-a", "team-b"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client := &fakeClient{responses: responsesFor(t, tc.ids, 120, 7)}
			got, err := Resolve(context.Background(), client, "org-1",
				model.ThroughputForecastInput{TeamIds: tc.ids, HistoryWeeks: 12}, mustDay(t, "2026-09-01"))
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if tc.wantLabel == "" && got.TeamID != nil || tc.wantLabel != "" && (got.TeamID == nil || *got.TeamID != tc.wantLabel) {
				t.Errorf("teamId = %v, want %q", got.TeamID, tc.wantLabel)
			}
			if client.calls != 7 {
				t.Fatalf("issued %d queries, want 7", client.calls)
			}
			seen := 0
			for index, bindings := range client.bindings {
				for _, binding := range bindings {
					switch binding.Name {
					case "team_id":
						seen++
						if binding.Value != tc.wantTeams[0] || len(tc.wantTeams) != 1 {
							t.Errorf("statement %d binds team_id = %v, want %q", index, binding.Value, tc.wantTeams)
						}
					case "team_ids", "team_scope_ids":
						seen++
						if !reflect.DeepEqual(binding.Value, tc.wantTeams) {
							t.Errorf("statement %d binds %s = %v, want %q", index, binding.Name, binding.Value, tc.wantTeams)
						}
					}
				}
			}
			if seen == 0 {
				t.Error("no read carries a team binding")
			}
		})
	}
}

func TestDistinctTeamIDsDropsBlankIDs(t *testing.T) {
	if got, want := distinctTeamIDs([]string{"", "b", " ", "a", "b"}), []string{"b", "a"}; !reflect.DeepEqual(got, want) {
		t.Errorf("distinctTeamIDs = %q, want %q", got, want)
	}
}

// No list, null and [] are no scope: the whole org, unchanged.
func TestResolveAbsentNullAndEmptyTeamIDsAreOrgWide(t *testing.T) {
	for name, ids := range map[string][]string{"absent": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			client := &fakeClient{responses: fullResponseSet(t, 120, 7)}
			got, err := Resolve(context.Background(), client, "org-1",
				model.ThroughputForecastInput{TeamIds: ids, HistoryWeeks: 12}, mustDay(t, "2026-09-01"))
			if err != nil {
				t.Fatalf("Resolve: %v", err)
			}
			if client.calls != 7 || got.TeamID != nil || got.InsufficientHistory {
				t.Fatalf("calls = %d, teamId = %v, insufficientHistory = %v; want the 7-read org forecast", client.calls, got.TeamID, got.InsufficientHistory)
			}
			for index, statement := range client.statements {
				if strings.Contains(statement, "{team_id") || strings.Contains(statement, "{team_scope_ids") {
					t.Errorf("statement %d filters on a team for no scope", index)
				}
			}
		})
	}
}
