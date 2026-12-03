package providersync

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

const jiraDevStatusReadMarkerSearch = `{"issues":[` +
	`{"id":"20001","key":"OPS-301","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-301","fields":{"project":{"key":"OPS"},"summary":"First","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}},` +
	`{"id":"20002","key":"OPS-302","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-302","fields":{"project":{"key":"OPS"},"summary":"Second","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}}` +
	`],"isLast":true}`

// collectJiraDevStatusReadMarkerRun syncs OPS-301 and OPS-302 with fetch_dev_status and a request cap of maxRequests.
// devStatus answers one dev-status request (issue id, application type) with a status and a body.
func collectJiraDevStatusReadMarkerRun(
	t *testing.T, maxRequests int, normalizedAt time.Time, devStatus func(issueID, applicationType string) (int, string),
) CompleteRouteBatch {
	t.Helper()
	doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
		respond := func(status int, body string) (*http.Response, error) {
			return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		}
		switch request.URL.Path {
		case "/rest/api/3/search/jql":
			return respond(http.StatusOK, jiraDevStatusReadMarkerSearch)
		case "/rest/api/3/changelog/bulkfetch":
			return respond(http.StatusOK, `{"issueChangeLogs":[],"nextPageToken":null}`)
		case "/rest/api/3/field":
			return respond(http.StatusOK, `[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)
		case "/rest/dev-status/1.0/issue/detail":
			query := request.URL.Query()
			return respond(devStatus(query.Get("issueId"), query.Get("applicationType")))
		}
		t.Fatalf("unexpected request %s", request.URL.String())
		return nil, nil
	})
	claim := jiraFixtureWindow(nativeTestClaim("jira", "work-items"))
	claim.SourceExternalID = "OPS"
	claim.DatasetOptions = map[string]any{
		"fetch_dev_status": true, "dev_status_max_requests": maxRequests, "fetch_comments": false,
	}
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 1)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client, normalizedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

// jiraDevStatusReadEvidence is, per work item, the time a reader can take as "dev status was read": the
// work_item_link_reads marker of link kind jira_dev_status when the batch writes that destination, else the
// work_items row's last_synced, the only per-item read time a reader had before the marker.
func jiraDevStatusReadEvidence(t *testing.T, batch CompleteRouteBatch) map[string]time.Time {
	t.Helper()
	evidence := map[string]time.Time{}
	rowsOf := func(destination string) ([]map[string]any, bool) {
		for _, effect := range batch.Effects {
			if effect.Destination != destination {
				continue
			}
			rows := make([]map[string]any, 0, len(effect.Rows))
			for _, raw := range effect.Rows {
				var row map[string]any
				if err := json.Unmarshal(raw, &row); err != nil {
					t.Fatal(err)
				}
				rows = append(rows, row)
			}
			return rows, true
		}
		return nil, false
	}
	at := func(row map[string]any, column string) time.Time {
		value, _ := row[column].(string)
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			t.Fatalf("%s=%v: %v", column, row[column], err)
		}
		return parsed.UTC()
	}
	if markers, written := rowsOf("work_item_link_reads"); written {
		for _, row := range markers {
			if row["link_kind"] == "jira_dev_status" {
				evidence[row["work_item_id"].(string)] = at(row, "read_at")
			}
		}
		return evidence
	}
	items, _ := rowsOf("work_items")
	for _, row := range items {
		evidence[row["work_item_id"].(string)] = at(row, "last_synced")
	}
	return evidence
}

// A capped run reads OPS-301's dev status and skips OPS-302 (cap_skipped). OPS-302 still writes its work_items row,
// so without a per-issue marker it reads as re-read: a later reader would end its stored dev-status links.
func TestJiraAtlassianRouteDevStatusCapSkippedIssueHasNoReadMarker(t *testing.T) {
	normalizedAt := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	batch := collectJiraDevStatusReadMarkerRun(t, 2, normalizedAt, func(issueID, applicationType string) (int, string) {
		if issueID == "20001" && applicationType == "GitHub" {
			return http.StatusOK, `{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/7"}]}]}`
		}
		return http.StatusOK, `{"detail":[]}`
	})
	if got := batch.Result["dev_status_cap_skipped"]; got != 1 {
		t.Fatalf("result=%v (OPS-302 must be cap-skipped)", batch.Result)
	}
	evidence := jiraDevStatusReadEvidence(t, batch)
	if read, ok := evidence["jira:OPS-301"]; !ok || !read.Equal(normalizedAt) {
		t.Errorf("read issue jira:OPS-301: dev-status read time %v (present %v), want %v", read, ok, normalizedAt)
	}
	if read, ok := evidence["jira:OPS-302"]; ok {
		t.Errorf("cap-skipped issue jira:OPS-302 reads as dev-status re-read at %v", read)
	}
}

// The marker's read_at is the last_synced of the dev-status links the same run wrote. A reader ends a stored link only
// when max(read_at) > its last_synced, so a link the run still reported (equal) is kept.
func TestJiraDevStatusReadMarkerAtIsTheLinksLastSynced(t *testing.T) {
	normalizedAt := time.Date(2026, 8, 10, 12, 0, 0, 123456789, time.UTC)
	batch := collectJiraDevStatusReadMarkerRun(t, 10, normalizedAt, func(issueID, applicationType string) (int, string) {
		if applicationType == "GitHub" {
			return http.StatusOK, `{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/` + issueID + `"}]}]}`
		}
		return http.StatusOK, `{"detail":[]}`
	})
	links := map[string]time.Time{}
	for _, effect := range batch.Effects {
		if effect.Destination != "work_item_dependencies" {
			continue
		}
		for _, raw := range effect.Rows {
			var row jiraWorkItemDependencyRow
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			if row.RelationshipTypeRaw == jiraDevStatusLinkKind {
				links[row.TargetWorkItemID] = row.LastSynced
			}
		}
	}
	evidence := jiraDevStatusReadEvidence(t, batch)
	for _, item := range []string{"jira:OPS-301", "jira:OPS-302"} {
		link, linked := links[item]
		read, marked := evidence[item]
		if !linked || !marked || !read.Equal(link) {
			t.Errorf("%s: marker read_at %v (present %v), link last_synced %v (present %v): want equal", item, read, marked, link, linked)
		}
	}
}

// A type that failed leaves the read incomplete: no marker. Two clean 404s (no dev-status app) are a full read.
func TestJiraAtlassianRouteDevStatusFailedTypeWritesNoReadMarker(t *testing.T) {
	normalizedAt := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	batch := collectJiraDevStatusReadMarkerRun(t, 10, normalizedAt, func(issueID, applicationType string) (int, string) {
		if issueID == "20001" {
			if applicationType == "GitLab" {
				return http.StatusInternalServerError, `{"errorMessages":["boom"]}`
			}
			return http.StatusOK, `{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/7"}]}]}`
		}
		return http.StatusNotFound, `{"errorMessages":["no dev status"]}`
	})
	evidence := jiraDevStatusReadEvidence(t, batch)
	if read, ok := evidence["jira:OPS-301"]; ok {
		t.Errorf("jira:OPS-301 (GitLab failed) has a read marker at %v", read)
	}
	if read, ok := evidence["jira:OPS-302"]; !ok || !read.Equal(normalizedAt) {
		t.Errorf("jira:OPS-302 (both clean 404): marker %v (present %v), want %v", read, ok, normalizedAt)
	}
	if got := batch.Result["dev_status_read_marked"]; got != 1 {
		t.Errorf("dev_status_read_marked=%v want 1", got)
	}
}

func TestJiraDevStatusReadCompleteNeedsEveryApplicationTypeAnswered(t *testing.T) {
	outcome := func(applicationType, result string) jiraDevStatusTypeOutcome {
		return jiraDevStatusTypeOutcome{ApplicationType: applicationType, Outcome: result}
	}
	cases := map[string]struct {
		outcomes []jiraDevStatusTypeOutcome
		want     bool
	}{
		"both synced":                   {[]jiraDevStatusTypeOutcome{outcome("GitHub", "synced"), outcome("GitLab", "synced")}, true},
		"empty and unavailable":         {[]jiraDevStatusTypeOutcome{outcome("GitHub", "empty"), outcome("GitLab", jiraDevStatusUnavailableCause)}, true},
		"second type cap skipped":       {[]jiraDevStatusTypeOutcome{outcome("GitHub", "synced"), outcome("GitLab", "cap_skipped")}, false},
		"first type failed":             {[]jiraDevStatusTypeOutcome{outcome("GitHub", "failed"), outcome("GitLab", "synced")}, false},
		"a type has no outcome":         {[]jiraDevStatusTypeOutcome{outcome("GitHub", "synced")}, false},
		"no outcome at all":             {nil, false},
		"an unknown outcome is no read": {[]jiraDevStatusTypeOutcome{outcome("GitHub", "synced"), outcome("GitLab", "later")}, false},
	}
	for name, testCase := range cases {
		if got := jiraDevStatusReadComplete(testCase.outcomes); got != testCase.want {
			t.Errorf("%s: complete=%v want %v", name, got, testCase.want)
		}
	}
}
