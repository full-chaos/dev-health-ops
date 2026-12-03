package providersync

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
)

// CHAOS-13916 pin: what the daily job serves today for an item that is done on one day and canceled on a later day,
// per provider. Each provider row comes from its production normalizer; the served count is the daily compute
// (workitemmetrics.ComputeDailyTriplet) of the done day and of the cancel day.
func TestChaos13916ServedDoneThenCanceledPerProvider(t *testing.T) {
	now := time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)
	doneAt := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	canceledAt := time.Date(2026, 3, 6, 10, 0, 0, 0, time.UTC)
	doneDay, cancelDay := workitemmetrics.UTCDay(doneAt), workitemmetrics.UTCDay(canceledAt)

	type normalized struct {
		status                string
		createdAt             time.Time
		startedAt             *time.Time
		completedAt, closedAt *time.Time
	}
	linear := func(t *testing.T) normalized {
		var payload linearWorkItemPayload
		if err := json.Unmarshal([]byte(`{"id":"id-ENG-13","identifier":"ENG-13","title":"T",
			"createdAt":"2026-02-27T00:00:00Z","updatedAt":"2026-03-06T10:00:00Z",
			"startedAt":"2026-02-28T10:00:00Z","completedAt":null,"canceledAt":"2026-03-06T10:00:00Z",
			"state":{"name":"Canceled","type":"canceled"},
			"history":{"nodes":[
				{"id":"h1","createdAt":"2026-03-02T10:00:00Z","fromState":{"name":"In Progress","type":"started"},"toState":{"name":"Done","type":"completed"}},
				{"id":"h2","createdAt":"2026-03-06T10:00:00Z","fromState":{"name":"Done","type":"completed"},"toState":{"name":"Canceled","type":"canceled"}}],
				"pageInfo":{"hasNextPage":false,"endCursor":""}}}`), &payload); err != nil {
			t.Fatal(err)
		}
		row, _, err := normalizeLinearWorkItem(nativeTestClaim("linear", "work-items"), payload, now)
		if err != nil {
			t.Fatal(err)
		}
		return normalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
	}
	github := func(t *testing.T) normalized {
		rows, err := normalizeGitHubIssueBundle(
			githubWorkItemOracleClaim(), sameGitHubRepoNames("acme/api"),
			uuid.MustParse("c7198fbc-1945-3717-05d8-eb78866b4e79"),
			json.RawMessage(`{"number":13,"title":"T","state":"closed","closed_at":"2026-03-02T10:00:00Z",
				"created_at":"2026-02-27T00:00:00Z","updated_at":"2026-03-06T10:00:00Z","labels":[{"name":"wontfix"}],"assignees":[]}`),
			[]json.RawMessage{
				json.RawMessage(`{"event":"closed","created_at":"2026-03-02T10:00:00Z"}`),
				json.RawMessage(`{"event":"labeled","created_at":"2026-03-06T10:00:00Z","label":{"name":"wontfix"}}`),
			}, nil, nil, now,
		)
		if err != nil || len(rows.WorkItems) != 1 {
			t.Fatalf("rows=%d err=%v", len(rows.WorkItems), err)
		}
		row := rows.WorkItems[0]
		return normalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
	}
	jira := func(t *testing.T) normalized {
		raw := map[string]any{
			"key": "OPS-13", "id": "10013", "self": "https://jira.example/rest/api/3/issue/OPS-13",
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
			jiraWorkItemFixtureInput{Raw: raw, AtlassianShape: true}, loadRealStatusMapping(t), jiraOracleIdentity, now)
		if err != nil {
			t.Fatal(err)
		}
		return normalized{row.Status, row.CreatedAt, row.StartedAt, row.CompletedAt, row.ClosedAt}
	}

	cases := []struct {
		provider      string
		normalize     func(*testing.T) normalized
		wantCompleted *time.Time
		wantDone      int
		wantCancel    int
	}{
		// Linear clears completedAt on the move to Canceled; canceledAt goes to closed_at only.
		{"linear", linear, nil, 0, 0},
		// GitHub and Jira keep the first terminal event as completed_at, and canceled is terminal.
		{"github", github, &doneAt, 1, 0},
		{"jira", jira, &doneAt, 1, 0},
	}
	for _, tc := range cases {
		t.Run(tc.provider, func(t *testing.T) {
			row := tc.normalize(t)
			if row.status != "canceled" {
				t.Fatalf("normalized status=%q, want canceled", row.status)
			}
			if (row.completedAt == nil) != (tc.wantCompleted == nil) ||
				(row.completedAt != nil && !row.completedAt.Equal(*tc.wantCompleted)) {
				t.Fatalf("normalized completed_at=%v, want %v (closed_at=%v)", row.completedAt, tc.wantCompleted, row.closedAt)
			}
			items := []workitemmetrics.Item{{
				WorkItemID: tc.provider + ":13916", Provider: tc.provider, Type: "task", Status: row.status,
				CreatedAt: row.createdAt, StartedAt: row.startedAt, CompletedAt: row.completedAt, ClosedAt: row.closedAt,
			}}
			resolve := func(int) workitemmetrics.Attribution {
				return workitemmetrics.Attribution{WorkScopeID: "scope-13916", TeamID: "unassigned", TeamName: "Unassigned"}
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
			doneCount, doneCycles := served(doneDay)
			cancelCount, cancelCycles := served(cancelDay)
			if doneCount != tc.wantDone || cancelCount != tc.wantCancel {
				t.Fatalf("served items_completed: done day %d (cycle %v), cancel day %d (cycle %v); want %d and %d",
					doneCount, doneCycles, cancelCount, cancelCycles, tc.wantDone, tc.wantCancel)
			}
			if wantCycles := tc.wantDone; len(doneCycles) != wantCycles ||
				(wantCycles == 1 && doneCycles[0] != doneDay.Format("2006-01-02")+"/canceled") || len(cancelCycles) != 0 {
				t.Fatalf("cycle rows: done day %v, cancel day %v; want %d row(s) on the done day with status canceled",
					doneCycles, cancelCycles, wantCycles)
			}
		})
	}
}
