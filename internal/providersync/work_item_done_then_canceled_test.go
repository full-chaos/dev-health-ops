package providersync

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

var (
	doneThenCanceledNow        = time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)
	doneThenCanceledDoneAt     = time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	doneThenCanceledCanceledAt = time.Date(2026, 3, 6, 10, 0, 0, 0, time.UTC)
)

type doneThenCanceledNormalized struct {
	status                string
	createdAt             time.Time
	startedAt             *time.Time
	completedAt, closedAt *time.Time
}

func doneThenCanceledLinear(t *testing.T, history string) doneThenCanceledNormalized {
	t.Helper()
	var payload linearWorkItemPayload
	if err := json.Unmarshal([]byte(`{"id":"id-ENG-14","identifier":"ENG-14","title":"T",
		"createdAt":"2026-02-27T00:00:00Z","updatedAt":"2026-03-06T10:00:00Z",
		"startedAt":"2026-02-28T10:00:00Z","completedAt":null,"canceledAt":"2026-03-06T10:00:00Z",
		"state":{"name":"Canceled","type":"canceled"},
		"history":{"nodes":`+history+`,"pageInfo":{"hasNextPage":false,"endCursor":""}}}`), &payload); err != nil {
		t.Fatal(err)
	}
	row, _, err := normalizeLinearWorkItem(nativeTestClaim("linear", "work-items"), payload, doneThenCanceledNow)
	if err != nil {
		t.Fatal(err)
	}
	return doneThenCanceledNormalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
}

func doneThenCanceledGitHub(t *testing.T) doneThenCanceledNormalized {
	t.Helper()
	rows, err := normalizeGitHubIssueBundle(
		githubWorkItemOracleClaim(), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("c7198fbc-1945-3717-05d8-eb78866b4e79"),
		json.RawMessage(`{"number":14,"title":"T","state":"closed","closed_at":"2026-03-02T10:00:00Z",
			"created_at":"2026-02-27T00:00:00Z","updated_at":"2026-03-06T10:00:00Z","labels":[{"name":"wontfix"}],"assignees":[]}`),
		[]json.RawMessage{
			json.RawMessage(`{"event":"closed","created_at":"2026-03-02T10:00:00Z"}`),
			json.RawMessage(`{"event":"labeled","created_at":"2026-03-06T10:00:00Z","label":{"name":"wontfix"}}`),
		}, nil, nil, doneThenCanceledNow,
	)
	if err != nil || len(rows.WorkItems) != 1 {
		t.Fatalf("rows=%d err=%v", len(rows.WorkItems), err)
	}
	row := rows.WorkItems[0]
	return doneThenCanceledNormalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
}

func doneThenCanceledGitLab(t *testing.T) doneThenCanceledNormalized {
	t.Helper()
	var payload gitlabIssueWorkItemPayload
	if err := json.Unmarshal([]byte(`{"iid":14,"title":"T","state":"closed",
		"created_at":"2026-02-27T00:00:00Z","updated_at":"2026-03-06T10:00:00Z","closed_at":"2026-03-02T10:00:00Z",
		"labels":["wontfix"]}`), &payload); err != nil {
		t.Fatal(err)
	}
	var labelEvents []gitlabLabelEventPayload
	if err := json.Unmarshal([]byte(`[
		{"action":"add","created_at":"2026-03-02T10:00:00Z","label":{"name":"done"}},
		{"action":"remove","created_at":"2026-03-06T10:00:00Z","label":{"name":"done"}},
		{"action":"add","created_at":"2026-03-06T10:00:00Z","label":{"name":"wontfix"}}]`), &labelEvents); err != nil {
		t.Fatal(err)
	}
	var stateEvents []gitlabStateEventPayload
	if err := json.Unmarshal([]byte(`[{"state":"closed","created_at":"2026-03-02T10:00:00Z"}]`), &stateEvents); err != nil {
		t.Fatal(err)
	}
	row, _, err := normalizeGitLabIssueWorkItem(nativeTestClaim("gitlab", "work-items"), "acme/api", "acme/api", "org:gitlab:1",
		uuid.MustParse("c7198fbc-1945-3717-05d8-eb78866b4e79"), payload, labelEvents, stateEvents,
		loadRealStatusMapping(t), nil, doneThenCanceledNow)
	if err != nil {
		t.Fatal(err)
	}
	return doneThenCanceledNormalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
}

func doneThenCanceledJira(t *testing.T) doneThenCanceledNormalized {
	t.Helper()
	raw := map[string]any{
		"key": "OPS-14", "id": "10014", "self": "https://jira.example/rest/api/3/issue/OPS-14",
		"fields": map[string]any{
			"project":        map[string]any{"key": "OPS", "id": "10001", "name": "Operations"},
			"summary":        "Canceled after done",
			"status":         map[string]any{"name": "Cancelled", "statusCategory": map[string]any{"key": "done"}},
			"issuetype":      map[string]any{"name": "Task"},
			"labels":         []any{},
			"created":        "2026-02-27T00:00:00.000+0000",
			"updated":        "2026-03-06T10:00:00.000+0000",
			"resolutiondate": "2026-03-06T10:00:00.000+0000",
		},
		"changelog": map[string]any{"histories": []any{
			map[string]any{"id": "1", "created": "2026-03-02T10:00:00.000+0000",
				"items": []any{map[string]any{"field": "status", "fromString": "In Progress", "toString": "Done"}}},
			map[string]any{"id": "2", "created": "2026-03-06T10:00:00.000+0000",
				"items": []any{map[string]any{"field": "status", "fromString": "Done", "toString": "Cancelled"}}},
		}},
	}
	row, _, err := normalizeJiraWorkItem(nativeTestClaim("jira", "work-items"),
		jiraWorkItemFixtureInput{Raw: raw, AtlassianShape: true}, loadRealStatusMapping(t), jiraOracleIdentity, doneThenCanceledNow)
	if err != nil {
		t.Fatal(err)
	}
	return doneThenCanceledNormalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
}

const doneThenCanceledLinearHistory = `[
	{"id":"h1","createdAt":"2026-03-02T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Done","type":"completed"}},
	{"id":"h2","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"Canceled","type":"canceled"}}]`

// doneThenCanceledServed is what the daily compute serves for the item on its done day and on its cancel day.
func doneThenCanceledServed(t *testing.T, provider string, row doneThenCanceledNormalized) (doneCount, cancelCount int, doneCycles, cancelCycles []string) {
	t.Helper()
	items := []workitemmetrics.Item{{
		WorkItemID: provider + ":14856", Provider: provider, Type: "task", Status: row.status,
		CreatedAt: row.createdAt, StartedAt: row.startedAt, CompletedAt: row.completedAt, ClosedAt: row.closedAt,
	}}
	resolve := func(int) workitemmetrics.Attribution {
		return workitemmetrics.Attribution{WorkScopeID: "scope-14856", TeamID: "unassigned", TeamName: "Unassigned"}
	}
	served := func(day time.Time) (completed int, cycleDays []string) {
		triplet := workitemmetrics.ComputeDailyTriplet(day, items, nil, resolve)
		for _, daily := range triplet.MetricsDaily {
			completed += daily.ItemsCompleted
		}
		for _, cycle := range triplet.CycleTimes {
			cycleDays = append(cycleDays, cycle.Day.Format("2006-01-02")+"/"+cycle.Status)
		}
		return completed, cycleDays
	}
	doneCount, doneCycles = served(workitemmetrics.UTCDay(doneThenCanceledDoneAt))
	cancelCount, cancelCycles = served(workitemmetrics.UTCDay(doneThenCanceledCanceledAt))
	return doneCount, cancelCount, doneCycles, cancelCycles
}

// An item that is done on one day and canceled on a later day counts once, on its done day, with cycle status
// canceled, for every provider.
func TestDoneThenCanceledCountsOnTheDoneDayPerProvider(t *testing.T) {
	cases := []struct {
		provider  string
		normalize func(*testing.T) doneThenCanceledNormalized
	}{
		{"github", doneThenCanceledGitHub},
		{"gitlab", doneThenCanceledGitLab},
		{"jira", doneThenCanceledJira},
		{"linear", func(t *testing.T) doneThenCanceledNormalized {
			return doneThenCanceledLinear(t, doneThenCanceledLinearHistory)
		}},
	}
	wantDoneCycle := doneThenCanceledDoneAt.Format("2006-01-02") + "/canceled"
	for _, tc := range cases {
		t.Run(tc.provider, func(t *testing.T) {
			row := tc.normalize(t)
			if row.status != "canceled" {
				t.Fatalf("normalized status=%q, want canceled", row.status)
			}
			if row.completedAt == nil || !row.completedAt.Equal(doneThenCanceledDoneAt) {
				t.Fatalf("normalized completed_at=%v, want the done time %v (closed_at=%v)", row.completedAt, doneThenCanceledDoneAt, row.closedAt)
			}
			doneCount, cancelCount, doneCycles, cancelCycles := doneThenCanceledServed(t, tc.provider, row)
			if doneCount != 1 || cancelCount != 0 {
				t.Fatalf("served items_completed: done day %d, cancel day %d; want 1 and 0", doneCount, cancelCount)
			}
			if len(doneCycles) != 1 || doneCycles[0] != wantDoneCycle || len(cancelCycles) != 0 {
				t.Fatalf("cycle rows: done day %v, cancel day %v; want [%s] and none", doneCycles, cancelCycles, wantDoneCycle)
			}
		})
	}
}

// The Linear done time of a canceled item is the start of its last done run that the cancel ended.
func TestDoneThenCanceledLinearCanceledItemTakesTheDoneRunTheCancelEnded(t *testing.T) {
	cases := []struct {
		name    string
		history string
		want    *time.Time
	}{
		{"reopened_before_cancel_counts_on_no_day", `[
			{"id":"h1","createdAt":"2026-03-02T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Done","type":"completed"}},
			{"id":"h2","createdAt":"2026-03-04T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"In Progress","type":"started"}},
			{"id":"h3","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Canceled","type":"canceled"}}]`, nil},
		{"done_to_done_keeps_the_first_done", `[
			{"id":"h1","createdAt":"2026-03-02T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Done","type":"completed"}},
			{"id":"h2","createdAt":"2026-03-03T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"Shipped","type":"completed"}},
			{"id":"h3","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"Shipped","type":"completed"},"toState":{"name":"Canceled","type":"canceled"}}]`, &doneThenCanceledDoneAt},
		{"done_again_after_a_cancel_takes_the_later_done", `[
			{"id":"h1","createdAt":"2026-02-28T12:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Done","type":"completed"}},
			{"id":"h2","createdAt":"2026-03-01T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"Canceled","type":"canceled"}},
			{"id":"h3","createdAt":"2026-03-02T10:00:00Z","fromState":{"name":"Canceled","type":"canceled"},"toState":{"name":"Done","type":"completed"}},
			{"id":"h4","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"Canceled","type":"canceled"}}]`, &doneThenCanceledDoneAt},
		{"canceled_never_done_counts_on_no_day", `[
			{"id":"h1","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Canceled","type":"canceled"}}]`, nil},
		{"no_history_counts_on_no_day", `[]`, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := doneThenCanceledLinear(t, tc.history)
			if (row.completedAt == nil) != (tc.want == nil) || (row.completedAt != nil && !row.completedAt.Equal(*tc.want)) {
				t.Fatalf("completed_at=%v, want %v", row.completedAt, tc.want)
			}
			if row.closedAt == nil || !row.closedAt.Equal(doneThenCanceledCanceledAt) {
				t.Fatalf("closed_at=%v, want canceledAt %v", row.closedAt, doneThenCanceledCanceledAt)
			}
			wantDone := 0
			if tc.want != nil {
				wantDone = 1
			}
			doneCount, cancelCount, _, _ := doneThenCanceledServed(t, "linear", row)
			if doneCount != wantDone || cancelCount != 0 {
				t.Fatalf("served items_completed: done day %d, cancel day %d; want %d and 0", doneCount, cancelCount, wantDone)
			}
		})
	}
}
