package providersync

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

type jiraAtlassianDoer struct {
	t      *testing.T
	mu     sync.Mutex
	paths  []string
	boards int
	// devStatus/devStatusStatuses/devStatusBodies let a test control the
	// dev-status response, including a sequence of statuses (for retry
	// tests) -- zero-value (unset) means "this test does not expect a
	// dev-status call": the default handler below fails loudly if hit
	// unexpectedly.
	devStatus         int
	devStatusStatuses []int
	devStatusBody     string
	// searchStatus, when set, is the status of every search request (a failing search).
	searchStatus int
	// searchBody, when set, replaces the search answer.
	searchBody string
}

func (doer *jiraAtlassianDoer) Do(request *http.Request) (*http.Response, error) {
	doer.t.Helper()
	doer.mu.Lock()
	doer.paths = append(doer.paths, request.URL.String())
	doer.mu.Unlock()

	var body string
	status := http.StatusOK
	switch {
	case request.URL.Path == "/rest/api/3/search/jql" && doer.searchStatus != 0:
		status = doer.searchStatus
		body = `{"errorMessages":["bad request"]}`
	case request.URL.Path == "/rest/api/3/search/jql" && doer.searchBody != "":
		body = doer.searchBody
	case request.URL.Path == "/rest/api/3/search/jql":
		body = `{"issues":[{"id":"10060","key":"OPS-201","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-201","fields":{"project":{"key":"OPS","id":"10001","name":"Operations"},"summary":"Atlassian path","status":{"name":"Done","statusCategory":{"key":"done"}},"issuetype":{"name":"Task"},"labels":["support"],"priority":{"name":"Highest"},"assignee":{"accountId":"assignee-201","displayName":"Assignee"},"reporter":{"emailAddress":"reporter@example.com","accountId":"reporter-201","displayName":"Reporter"},"created":"2026-08-01T08:00:00Z","updated":"2026-08-02T09:00:00Z","resolutiondate":"2026-08-02T08:30:00Z","customfield_10020":[{"id":9001,"name":"August"}],"issuelinks":[{"type":{"outward":"blocks","inward":"is blocked by"},"outwardIssue":{"key":"OPS-202"}}]}}],"isLast":true}`
	case request.URL.Path == "/rest/api/3/changelog/bulkfetch" && !jiraBulkAsksFor(request, "10060"):
		body = `{"issueChangeLogs":[],"nextPageToken":null}`
	case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
		body = `{"issueChangeLogs":[{"issueId":"10060","changeHistories":[{"created":"2026-08-01T09:00:00Z","author":{"accountId":"account-1"},"items":[{"field":"status","fromString":"To Do","toString":"Done"}]}]}],"nextPageToken":null}`
	case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/comment"):
		body = `{"comments":[{"id":"10002","created":"2026-08-02T10:00:00Z","author":{"accountId":"commenter"},"body":"verified"}],"isLast":true}`
	case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/worklog"):
		body = `{"startAt":0,"maxResults":100,"total":1,"worklogs":[{"id":"wl-201","author":{"accountId":"worker","displayName":"Worker"},"started":"2026-08-01T10:00:00.123456Z","timeSpentSeconds":2700,"created":"2026-08-01T10:01:00.123456Z","updated":"2026-08-01T10:02:00.123456Z"}]}`
	case request.URL.Path == "/rest/agile/1.0/board":
		doer.boards++
		body = `{"values":[{"id":77,"name":"Operations"}],"isLast":true}`
	case request.URL.Path == "/rest/agile/1.0/board/77/sprint":
		body = `{"values":[{"id":9001,"name":"August","state":"active","startDate":"2026-08-01T00:00:00Z","endDate":"2026-08-31T00:00:00Z"}],"isLast":true}`
	case request.URL.Path == "/rest/dev-status/1.0/issue/detail":
		index := doer.devStatus
		doer.devStatus++
		if len(doer.devStatusStatuses) == 0 {
			doer.t.Fatalf("unexpected dev-status request %s (test did not configure devStatusStatuses)", request.URL.String())
		}
		if index < len(doer.devStatusStatuses) {
			status = doer.devStatusStatuses[index]
		} else {
			status = doer.devStatusStatuses[len(doer.devStatusStatuses)-1]
		}
		body = doer.devStatusBody
	case request.URL.Path == "/rest/api/3/field":
		body = `[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`
	default:
		doer.t.Fatalf("unexpected Atlassian request %s", request.URL.String())
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
}

func jiraAtlassianClaim() Claim {
	claim := jiraFixtureWindow(nativeTestClaim("jira", "work-items"))
	claim.SourceExternalID = "OPS"
	claim.DatasetOptions = map[string]any{
		"fetch_worklogs":      true,
		"fetch_board_sprints": true,
		"fetch_comments":      true,
		"comments_limit":      10,
		"sprint_field":        "customfield_10020",
	}
	return claim
}

func jiraAtlassianCompleteHandler(t *testing.T) JiraAtlassianRouteHandler {
	t.Helper()
	statusMapping := loadRealStatusMapping(t)
	return JiraAtlassianRouteHandler{
		StatusMapping: statusMapping,
		Identity:      jiraRouteIdentity,
	}
}

// jiraAtlassianRawOnlyDestinations is the effect set of one Jira work-items
// unit: the six canonical facts, worklogs, the two project-membership tables,
// the dev-status read markers and the evaluated-empty ai_attribution effect.
var jiraAtlassianRawOnlyDestinations = []string{
	"ai_attribution", "project_membership_transitions", "projects", "sprints",
	"work_item_dependencies", "work_item_interactions", "work_item_link_reads", "work_item_reopen_events",
	"work_item_transitions", "work_items", "worklogs",
}

// assertJiraAtlassianRawOnlyEffects fails unless the batch holds exactly the
// raw effect set: an optional-fetch failure must not drop a recoverable
// effect, and no table the daily job computes from stored rows has an effect.
func assertJiraAtlassianRawOnlyEffects(t *testing.T, batch CompleteRouteBatch) {
	t.Helper()
	got := make([]string, 0, len(batch.Effects))
	for _, effect := range batch.Effects {
		got = append(got, effect.Destination)
		if slices.Contains(githubWorkItemDerivedDestinations, effect.Destination) {
			t.Fatalf("the unit built an effect for the derived table %q", effect.Destination)
		}
		if effect.Destination == "ai_attribution" && len(effect.Rows) != 0 {
			t.Fatalf("jira ai_attribution rows=%d want the evaluated-empty effect", len(effect.Rows))
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, jiraAtlassianRawOnlyDestinations) {
		t.Fatalf("effect destinations=%v want=%v", got, jiraAtlassianRawOnlyDestinations)
	}
}

func TestJiraAtlassianRouteCollectsWorklogsBoardsAndCanonicalEdges(t *testing.T) {
	claim := jiraAtlassianClaim()
	doer := &jiraAtlassianDoer{t: t}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermark == nil || !batch.Watermark.Equal(*claim.BeforeAt) {
		t.Fatalf("watermark=%v want=%v", batch.Watermark, claim.BeforeAt)
	}
	assertJiraAtlassianRawOnlyEffects(t, batch)
	if batch.Result["blocker_links_synced"] != 1 || batch.Result["blocker_links_without_start"] != 1 {
		t.Fatalf("blocker link counts %v / %v, want 1 link without a start (the changelog names none)", batch.Result["blocker_links_synced"], batch.Result["blocker_links_without_start"])
	}
	if batch.Result["worklogs_synced"] != 1 || batch.Result["sprints_synced"] != 1 || batch.Result["dependencies_synced"] != 1 || batch.Result["interactions_synced"] != 1 {
		t.Fatalf("result=%#v", batch.Result)
	}
	if batch.Evidence.Requests != 7 || batch.Evidence.Pages != 1 {
		t.Fatalf("evidence=%+v", batch.Evidence)
	}
	var worklog jiraWorklogRow
	var workItem jiraWorkItemRow
	for _, effect := range batch.Effects {
		if effect.Destination == "work_items" && len(effect.Rows) == 1 {
			if err := json.Unmarshal(effect.Rows[0], &workItem); err != nil {
				t.Fatal(err)
			}
		}
		if effect.Destination == "worklogs" && len(effect.Rows) == 1 {
			if err := json.Unmarshal(effect.Rows[0], &worklog); err != nil {
				t.Fatal(err)
			}
		}
	}
	if worklog.WorklogID != "wl-201" || worklog.TimeSpentSeconds != 2700 || worklog.Author == nil || *worklog.Author != "jira:accountid:worker" {
		t.Fatalf("worklog=%+v", worklog)
	}
	if len(workItem.Assignees) != 1 || workItem.Assignees[0] != "jira:accountid:assignee-201" || workItem.Reporter == nil || *workItem.Reporter != "reporter@example.com" {
		t.Fatalf("Atlassian identity breadth lost: work_item=%+v", workItem)
	}
	for _, raw := range doer.paths {
		parsed, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.Path == "/rest/api/3/search/jql" && parsed.Query().Get("expand") != "" {
			// CHAOS-4585 review: this route fetches each issue's changelog
			// in bulk (collectJiraAtlassianChangelogs) and overwrites
			// issue["changelog"] with it, so an inlined search-response
			// changelog is unread bytes that can trip the 2MiB per-object cap.
			t.Fatalf("Atlassian route's search requested expand=%s -- changelog is fetched separately, not from the search response", parsed.Query().Get("expand"))
		}
		if parsed.Path == "/rest/api/3/search/jql" && parsed.Query().Get("startAt") != "0" {
			t.Fatalf("search pagination=%s", raw)
		}
	}
}

// TestJiraAtlassianRouteCountsFailedAndRetriedAttemptsAcrossPaths verifies
// that FetchEvidence.Requests has a single source -- the counting Doer at
// the HTTP boundary -- covering two distinct paths in one Collect run: the
// changelog fetch fails its first wire attempt and succeeds on retry (proving
// a retry inside one logical fetch is counted), and the boards fetch fails
// every attempt through to the retry policy's exhaustion (proving a failed
// final attempt is counted, and that the now-skipped board-sprints call
// contributes nothing). Search, comments and worklogs each succeed on their
// first attempt. A double count (from any leftover per-loop accumulation)
// or a dropped count would make the exact assertion below go red.
func TestJiraAtlassianRouteCountsFailedAndRetriedAttemptsAcrossPaths(t *testing.T) {
	changelogAttempts := 0
	boardAttempts := 0
	doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
		switch {
		case request.URL.Path == "/rest/api/3/search/jql":
			body := `{"issues":[{"id":"10060","key":"OPS-201","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-201","fields":{"project":{"key":"OPS"},"summary":"Atlassian path","status":{"name":"Done","statusCategory":{"key":"done"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T08:00:00Z","updated":"2026-08-02T09:00:00Z"}}],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
			changelogAttempts++
			if changelogAttempts == 1 {
				return nil, errors.New("simulated transient transport failure")
			}
			body := `{"issueChangeLogs":[],"nextPageToken":null}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/comment"):
			body := `{"comments":[],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/worklog"):
			body := `{"startAt":0,"maxResults":100,"total":0,"worklogs":[]}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/agile/1.0/board":
			boardAttempts++
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"errorMessages":["temporarily unavailable"]}`)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/field":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)), Request: request}, nil
		default:
			t.Fatalf("unexpected Atlassian request %s", request.URL.String())
			return nil, nil
		}
	})
	claim := jiraAtlassianClaim()
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 2)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if changelogAttempts != 2 {
		t.Fatalf("changelog attempts=%d want 2 (one failed, one retried)", changelogAttempts)
	}
	if boardAttempts != 2 {
		t.Fatalf("board attempts=%d want 2 (both exhausted by the retry policy)", boardAttempts)
	}
	if batch.Result["sprints_synced"] != 0 {
		t.Fatalf("result=%#v: a failed boards fetch must skip the board-sprints call entirely", batch.Result)
	}
	// 1 search + 1 field list + 2 changelog + 1 comments + 1 worklog + 2 boards = 8. Board
	// sprints never fires because the boards fetch never returns any boards.
	if batch.Evidence.Requests != 8 {
		t.Fatalf("evidence=%+v want Requests=8 (every physical attempt, from one source)", batch.Evidence)
	}
}

// TestJiraAtlassianRouteCountsFailedAndRetriedWorklogAndSprintAttempts is the
// same single-source-of-truth proof as
// TestJiraAtlassianRouteCountsFailedAndRetriedAttemptsAcrossPaths, rotated
// onto the two paths that test leaves at baseline: the worklog fetch fails
// its first wire attempt and succeeds on retry, and the per-board sprint
// fetch fails every attempt through to the retry policy's exhaustion (a
// best-effort failure that skips only that board's sprints, not the run).
func TestJiraAtlassianRouteCountsFailedAndRetriedWorklogAndSprintAttempts(t *testing.T) {
	worklogAttempts := 0
	sprintAttempts := 0
	doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
		switch {
		case request.URL.Path == "/rest/api/3/search/jql":
			body := `{"issues":[{"id":"10060","key":"OPS-201","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-201","fields":{"project":{"key":"OPS"},"summary":"Atlassian path","status":{"name":"Done","statusCategory":{"key":"done"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T08:00:00Z","updated":"2026-08-02T09:00:00Z"}}],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
			body := `{"issueChangeLogs":[],"nextPageToken":null}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/comment"):
			body := `{"comments":[],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/worklog"):
			worklogAttempts++
			if worklogAttempts == 1 {
				return nil, errors.New("simulated transient transport failure")
			}
			body := `{"startAt":0,"maxResults":100,"total":0,"worklogs":[]}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/agile/1.0/board":
			body := `{"values":[{"id":77,"name":"Operations"}],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/agile/1.0/board/77/sprint":
			sprintAttempts++
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"errorMessages":["temporarily unavailable"]}`)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/field":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)), Request: request}, nil
		default:
			t.Fatalf("unexpected Atlassian request %s", request.URL.String())
			return nil, nil
		}
	})
	claim := jiraAtlassianClaim()
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 2)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if worklogAttempts != 2 {
		t.Fatalf("worklog attempts=%d want 2 (one failed, one retried)", worklogAttempts)
	}
	if sprintAttempts != 2 {
		t.Fatalf("sprint attempts=%d want 2 (both exhausted by the retry policy)", sprintAttempts)
	}
	if batch.Result["sprints_synced"] != 0 {
		t.Fatalf("result=%#v: a failed board-sprints fetch must not synthesize a sprint", batch.Result)
	}
	// 1 search + 1 field list + 1 changelog + 1 comments + 2 worklog + 1 board + 2 sprint = 9.
	if batch.Evidence.Requests != 9 {
		t.Fatalf("evidence=%+v want Requests=9 (every physical attempt, from one source)", batch.Evidence)
	}
}

// TestJiraAtlassianRouteDevStatusSyncsPrimaryDependencyRow is red on
// origin/main -- the fetch_dev_status option does not exist on
// JiraAtlassianRouteHandler there. codex round 1 (P1) found the first
// implementation wired this into JiraWorkItemsRouteHandler instead, which
// the worker (internal/workerservice/provider_sync.go) never constructs for
// Jira work-items -- JiraAtlassianRouteHandler is the actually-active route.
func TestJiraAtlassianRouteDevStatusSyncsPrimaryDependencyRow(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["fetch_dev_status"] = true
	doer := &jiraAtlassianDoer{
		t: t, devStatusStatuses: []int{http.StatusOK},
		devStatusBody: `{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/968"}]}]}`,
	}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermark == nil {
		t.Fatalf("expected the watermark to advance (dev-status success is not incompleteness): batch=%+v", batch)
	}
	if doer.devStatus != 2 {
		t.Fatalf("dev-status requests=%d want=2 (GitHub, then GitLab; CHAOS-8526)", doer.devStatus)
	}
	if got := batch.Result["dev_status_pull_requests_synced"]; got != 1 {
		t.Fatalf("result=%v", batch.Result)
	}
	if got := batch.Result["dev_status_unavailable_count"]; got != 0 {
		t.Fatalf("result=%v", batch.Result)
	}
	var devStatusDependency jiraWorkItemDependencyRow
	found := false
	for _, effect := range batch.Effects {
		if effect.Destination != "work_item_dependencies" {
			continue
		}
		for _, raw := range effect.Rows {
			var row jiraWorkItemDependencyRow
			if err := json.Unmarshal(raw, &row); err != nil {
				t.Fatal(err)
			}
			if row.RelationshipTypeRaw == "jira_dev_status" {
				devStatusDependency, found = row, true
			}
		}
	}
	if !found {
		t.Fatalf("no jira_dev_status dependency row in effects")
	}
	if devStatusDependency.SourceWorkItemID != "ghpr:acme/api#968" ||
		devStatusDependency.TargetWorkItemID != "jira:OPS-201" ||
		devStatusDependency.RelationshipType != "relates_to" {
		t.Fatalf("dev-status dependency=%+v", devStatusDependency)
	}
}

// TestJiraAtlassianRouteDevStatusUnavailableIsCleanNoOp is the red-first test
// for the ruling (chris via team-lead, 2026-09-01): an org with no
// GitHub-for-Jira app configured (400/404) must never fail the sync or
// suppress the watermark -- a typed, counted no-op only.
func TestJiraAtlassianRouteDevStatusUnavailableIsCleanNoOp(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusNotFound} {
		status := status
		t.Run(http.StatusText(status), func(t *testing.T) {
			claim := jiraAtlassianClaim()
			claim.DatasetOptions["fetch_dev_status"] = true
			doer := &jiraAtlassianDoer{
				t: t, devStatusStatuses: []int{status}, devStatusBody: `{"errorMessages":["no dev-status data"]}`,
			}
			client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
			batch, err := jiraAtlassianCompleteHandler(t).Collect(
				context.Background(), claim, providerfoundation.Credential{}, client,
				time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
			)
			if err != nil {
				t.Fatal(err)
			}
			if batch.Watermark == nil {
				t.Fatalf("a clean no-op must not suppress the watermark: batch=%+v", batch)
			}
			if incomplete, ok := batch.Result["incomplete"]; ok {
				t.Fatalf("a clean no-op must not be recorded as incompleteness: incomplete=%v", incomplete)
			}
			if got := batch.Result["dev_status_unavailable_count"]; got != 1 {
				t.Fatalf("result=%v", batch.Result)
			}
			if got := batch.Result["dev_status_pull_requests_synced"]; got != 0 {
				t.Fatalf("result=%v", batch.Result)
			}
		})
	}
}

// TestJiraAtlassianRouteDevStatusCapCountsRealWireAttempts is the red-first
// test for codex round 1's P2 finding: dev_status_max_requests must bound
// actual wire requests (including HTTPClient.Do's internal retries), not
// just logical fetch calls, or a transient outage can cost up to
// RetryPolicy.MaxAttempts times the configured budget with no signal.
// TestJiraAtlassianRouteDevStatusCapLimitsRealWireAttempts is the red-first
// test for codex round 2's P2 finding: counting real wire attempts AFTER
// the fact (round 1's fix) still let a single issue's own retries exceed
// dev_status_max_requests -- a budget of 1 permitted 3 real requests under
// sustained 503s, because nothing capped HTTPClient.Do's own retry policy
// for that call. The budget must cap the retry policy itself.
func TestJiraAtlassianRouteDevStatusCapLimitsRealWireAttempts(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["fetch_dev_status"] = true
	claim.DatasetOptions["dev_status_max_requests"] = 1
	doer := &jiraAtlassianDoer{
		t: t,
		// The client's own RetryPolicy allows 3 attempts, but only 1 remains
		// in the budget -- the fixed code must limit THIS call to 1 real
		// wire request, not exhaust all 3 retries and only notice after.
		devStatusStatuses: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusServiceUnavailable},
		devStatusBody:     `{"errorMessages":["temporarily unavailable"]}`,
	}
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 3)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if doer.devStatus != 1 {
		t.Fatalf("dev-status wire requests=%d want=1 (dev_status_max_requests must cap the retry policy, not just count after the fact)", doer.devStatus)
	}
	// The failed fetch is recorded as optional incompleteness (a genuine
	// error, not the clean no-op), so the watermark is withheld.
	if batch.Watermark != nil {
		t.Fatalf("a genuine dev-status fetch failure must withhold the watermark: batch=%+v", batch)
	}
	// 6 baseline requests (search, changelog, comments, worklog, board,
	// board-sprint) plus the 1 capped dev-status attempt: the counting Doer
	// at the HTTP boundary is the only source, so the cap that limited the
	// real wire attempts is exactly what FetchEvidence.Requests reports too.
	if batch.Evidence.Requests != 8 {
		t.Fatalf("evidence=%+v want Requests=8 (every physical attempt, from one source)", batch.Evidence)
	}
}

// TestJiraAtlassianRouteDevStatusBudgetIsSharedAcrossIssues is EXECUTED
// coverage for the cross-issue invariant codex round 3 verified only
// statically ("Tests: only single-issue cap coverage exists; no dedicated
// multi-issue exhaustion test... unverified by execution"): two issues, a
// budget of 2, and the first issue alone (via retries on a transient
// failure) exhausts it -- the second issue must be skipped via
// dev_status_cap_skipped, not attempt any wire call, and the running
// devStatusRequestsIssued total must carry forward correctly between issues
// in one Collect call.
func TestJiraAtlassianRouteDevStatusBudgetIsSharedAcrossIssues(t *testing.T) {
	devStatusCalls := 0
	doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
		switch {
		case request.URL.Path == "/rest/api/3/search/jql":
			body := `{"issues":[` +
				`{"id":"20001","key":"OPS-301","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-301","fields":{"project":{"key":"OPS"},"summary":"First","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}},` +
				`{"id":"20002","key":"OPS-302","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-302","fields":{"project":{"key":"OPS"},"summary":"Second","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}}` +
				`],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"issueChangeLogs":[],"nextPageToken":null}`)), Request: request}, nil
		case request.URL.Path == "/rest/dev-status/1.0/issue/detail":
			devStatusCalls++
			// Every wire attempt is a transient 503: with a budget of 2 and a
			// retrying client (MaxAttempts=3), OPS-301 alone should consume
			// exactly the remaining budget (2), leaving 0 for OPS-302.
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"errorMessages":["temporarily unavailable"]}`)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/field":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)), Request: request}, nil
		default:
			t.Fatalf("unexpected request %s", request.URL.String())
			return nil, nil
		}
	})
	claim := jiraFixtureWindow(nativeTestClaim("jira", "work-items"))
	claim.SourceExternalID = "OPS"
	claim.DatasetOptions = map[string]any{
		"fetch_dev_status": true, "dev_status_max_requests": 2, "fetch_comments": false,
	}
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 3)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if devStatusCalls != 2 {
		t.Fatalf("dev-status wire calls=%d want=2 (OPS-301 alone must exhaust the shared budget of 2, leaving none for OPS-302)", devStatusCalls)
	}
	if got := batch.Result["dev_status_cap_skipped"]; got != 1 {
		t.Fatalf("result=%v (OPS-302 must be skipped via the cap, not attempted)", batch.Result)
	}
	if got := batch.Result["dev_status_unavailable_count"]; got != 0 {
		t.Fatalf("result=%v (these are genuine 503 failures, not the clean 400/404 no-op)", batch.Result)
	}
	if batch.Watermark != nil {
		t.Fatalf("a genuine dev-status fetch failure must withhold the watermark: batch=%+v", batch)
	}
}

// TestJiraAtlassianRouteDevStatusCleanNoOpStillDebitsSharedBudget is the
// red-first regression oracle for codex round 4's P3 finding: the previous
// multi-issue test covered only all-transient-503 exhaustion, so it would
// still pass even if a future regression stopped debiting the shared budget
// for the clean 400/404 no-op path specifically. Budget 2: issue A returns a
// clean 404 no-op (1 wire call, must still debit), issue B then has only 1
// of the budget left and gets a 503 -- if the no-op wrongly didn't debit,
// issue B would instead see its full undebited share and this test's wire
// counts would diverge from the asserted 1-and-1 split.
func TestJiraAtlassianRouteDevStatusCleanNoOpStillDebitsSharedBudget(t *testing.T) {
	var devStatusIssueIDs []string
	doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
		switch {
		case request.URL.Path == "/rest/api/3/search/jql":
			body := `{"issues":[` +
				`{"id":"20001","key":"OPS-401","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-401","fields":{"project":{"key":"OPS"},"summary":"First","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}},` +
				`{"id":"20002","key":"OPS-402","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-402","fields":{"project":{"key":"OPS"},"summary":"Second","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}}` +
				`],"isLast":true}`
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"issueChangeLogs":[],"nextPageToken":null}`)), Request: request}, nil
		case request.URL.Path == "/rest/dev-status/1.0/issue/detail":
			issueID := request.URL.Query().Get("issueId")
			devStatusIssueIDs = append(devStatusIssueIDs, issueID)
			if issueID == "20001" {
				// The clean no-op: not retryable, exactly one wire call.
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"errorMessages":["not found"]}`)), Request: request}, nil
			}
			// Transient: retryable, but only 1 of the shared budget of 2
			// should remain after OPS-401's single no-op call.
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"errorMessages":["temporarily unavailable"]}`)), Request: request}, nil
		case request.URL.Path == "/rest/api/3/field":
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)), Request: request}, nil
		default:
			t.Fatalf("unexpected request %s", request.URL.String())
			return nil, nil
		}
	})
	claim := jiraFixtureWindow(nativeTestClaim("jira", "work-items"))
	claim.SourceExternalID = "OPS"
	claim.DatasetOptions = map[string]any{
		"fetch_dev_status": true, "dev_status_max_requests": 3, "fetch_comments": false,
	}
	client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 3)
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	// CHAOS-8526: each issue asks GitHub then GitLab. OPS-401: two clean 404 no-ops (2 wire calls, both debited);
	// OPS-402: 1 of the budget of 3 remains, so one capped 503 attempt on GitHub and no GitLab request.
	want := []string{"20001", "20001", "20002"}
	if !reflect.DeepEqual(devStatusIssueIDs, want) {
		t.Fatalf("dev-status issue sequence=%v want=%v (the 404 no-op must debit the shared budget; "+
			"if it didn't, OPS-402 would retry its full undebited share and this sequence would diverge)",
			devStatusIssueIDs, want)
	}
	if got := batch.Result["dev_status_unavailable_count"]; got != 1 {
		t.Fatalf("result=%v", batch.Result)
	}
	if got := batch.Result["dev_status_cap_skipped"]; got != 0 {
		t.Fatalf("result=%v (both issues got exactly their share, neither was skipped outright)", batch.Result)
	}
}

func TestJiraAtlassianRouteReferenceCacheSkipsBoardEnumeration(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["fetch_worklogs"] = false
	doer := &jiraAtlassianDoer{t: t}
	normalizedAt := time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC)
	refName, refState := "August", "active"
	refs := []jiraSprintRow{{Provider: "jira", SprintID: "9001", Name: &refName, State: &refState, LastSynced: normalizedAt, OrgID: claim.OrgID}}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	handler := jiraAtlassianCompleteHandler(t)
	handler.ReferenceSprints = refs
	batch, err := handler.Collect(
		context.Background(), claim, providerfoundation.Credential{}, client, normalizedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	if doer.boards != 0 {
		t.Fatalf("board enumeration ignored reference cache: %d", doer.boards)
	}
	if batch.Watermark == nil || batch.Result["sprints_synced"] != 1 {
		t.Fatalf("batch=%+v", batch)
	}
}

func TestJiraAtlassianRouteWorklogFailureIsTypedAndWithholdsWatermark(t *testing.T) {
	claim := jiraAtlassianClaim()
	doer := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		if strings.HasPrefix(request.URL.Path, "/rest/api/3/issue/OPS-201/worklog") {
			return nil, context.DeadlineExceeded
		}
		return (&jiraAtlassianDoer{t: t}).Do(request)
	})
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	batch, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client, time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermark != nil {
		t.Fatalf("optional worklog failure advanced watermark: %v", batch.Watermark)
	}
	assertJiraAtlassianRawOnlyEffects(t, batch)
	incomplete, ok := batch.Result["incomplete"].([]string)
	if !ok || len(incomplete) != 1 || incomplete[0] != "worklogs:jira:OPS-201" {
		t.Fatalf("incomplete=%#v", batch.Result["incomplete"])
	}
}

func TestJiraAtlassianReferenceSinkFailureLandsEffectsAndWithholdsWatermark(t *testing.T) {
	claim := jiraAtlassianClaim()
	client := jiraWorkItemsTestClient(
		t,
		fakehttp.Client(&jiraAtlassianDoer{t: t}),
		providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }),
	)
	handler := jiraAtlassianCompleteHandler(t)
	handler.ReferenceSink = func([]jiraSprintRow) error { return errors.New("reference unavailable") }
	batch, err := handler.Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermark != nil {
		t.Fatalf("reference sink failure advanced watermark: %v", batch.Watermark)
	}
	assertJiraAtlassianRawOnlyEffects(t, batch)
	incomplete, ok := batch.Result["incomplete"].([]string)
	if !ok || len(incomplete) != 1 || incomplete[0] != "reference_sink" {
		t.Fatalf("incomplete=%#v", batch.Result["incomplete"])
	}
}

func TestJiraAtlassianGraphQLWorklogPreservesNameIdentity(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["atlassian_gql_enabled"] = true
	rest := &jiraAtlassianDoer{t: t}
	graphql := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != "/graphql" {
			t.Fatalf("unexpected GraphQL request %s", request.URL.String())
		}
		body := `{"data":{"issue":{"worklogs":{"pageInfo":{"hasNextPage":false,"endCursor":""},"edges":[{"node":{"worklogId":"wl-gql","author":{"name":"GraphQL Worker"},"timeSpent":{"timeInSeconds":1800},"created":"2026-08-01T10:01:00.123456Z","updated":"2026-08-01T10:02:00.123456Z","startDate":"2026-08-01T10:00:00.123456Z"}}]}}}}`
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)), Request: request,
		}, nil
	})
	client := jiraWorkItemsTestClient(t, fakehttp.Client(rest), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	graphqlClient := jiraWorkItemsTestClient(t, fakehttp.Client(graphql), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	handler := jiraAtlassianCompleteHandler(t)
	handler.CloudID, handler.GraphQLClient = "cloud-301", graphqlClient
	batch, err := handler.Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.WorklogObservations) != 1 {
		t.Fatalf("worklog observations=%+v", batch.WorklogObservations)
	}
	observation := batch.WorklogObservations[0]
	if !observation.GraphQLAttempted || !observation.GraphQLSucceeded || observation.RESTFallbackUsed || observation.GraphQLRequests != 1 || observation.RESTRequests != 0 {
		t.Fatalf("GraphQL observation=%+v", observation)
	}
	assertJiraAtlassianRawOnlyEffects(t, batch)
	var worklog jiraWorklogRow
	for _, effect := range batch.Effects {
		if effect.Destination != "worklogs" || len(effect.Rows) != 1 {
			continue
		}
		if err := json.Unmarshal(effect.Rows[0], &worklog); err != nil {
			t.Fatal(err)
		}
	}
	if worklog.Author == nil || *worklog.Author != "GraphQL Worker" {
		t.Fatalf("GraphQL name identity=%v want GraphQL Worker", worklog.Author)
	}
}

func TestJiraAtlassianGraphQLFailureRecordsRESTFallbackObservation(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["atlassian_gql_enabled"] = true
	rest := &jiraAtlassianDoer{t: t}
	graphql := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != "/graphql" {
			t.Fatalf("unexpected GraphQL request %s", request.URL.String())
		}
		return &http.Response{
			StatusCode: http.StatusBadGateway,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"errors":[{"message":"temporary"}]}`)), Request: request,
		}, nil
	})
	client := jiraWorkItemsTestClient(t, fakehttp.Client(rest), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	graphqlClient := jiraWorkItemsTestClient(t, fakehttp.Client(graphql), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	handler := jiraAtlassianCompleteHandler(t)
	handler.CloudID, handler.GraphQLClient = "cloud-301", graphqlClient
	batch, err := handler.Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.WorklogObservations) != 1 {
		t.Fatalf("worklog observations=%+v", batch.WorklogObservations)
	}
	observation := batch.WorklogObservations[0]
	if !observation.GraphQLAttempted || observation.GraphQLSucceeded || !observation.RESTFallbackUsed || observation.GraphQLRequests != 1 || observation.RESTRequests != 1 {
		t.Fatalf("fallback observation=%+v", observation)
	}
}

type jiraAtlassianDoerFunc func(*http.Request) (*http.Response, error)

func (doer jiraAtlassianDoerFunc) Do(request *http.Request) (*http.Response, error) {
	return doer(request)
}

// CHAOS-8526: the route-level behaviour when one dev-status application type answers and the other does not. The rows of
// the type that answered are kept; a failing type holds the watermark and marks the issue incomplete and is counted under
// its own outcome; a type that is not configured (404) or answers empty is counted too (a loud zero), and does not hold it.
func TestJiraAtlassianRouteDevStatusOneApplicationTypeDown(t *testing.T) {
	github := `{"detail":[{"pullRequests":[{"url":"https://github.com/acme/api/pull/968"}]}]}`
	for name, c := range map[string]struct {
		gitlabStatus   int
		gitlabBody     string
		wantWatermark  bool
		wantIncomplete bool
		wantMetrics    []string
	}{
		"gitlab failing":         {http.StatusInternalServerError, `{}`, false, true, []string{`outcome="github_synced"} 1`, `outcome="gitlab_failed"} 1`, `outcome="failed"} 1`, `!outcome="synced"}`}},
		"gitlab not configured":  {http.StatusNotFound, `{}`, true, false, []string{`outcome="github_synced"} 1`, `outcome="gitlab_dev_status_unavailable"} 1`, `outcome="synced"} 1`}},
		"gitlab answers nothing": {http.StatusOK, `{"detail":[]}`, true, false, []string{`outcome="github_synced"} 1`, `outcome="gitlab_empty"} 1`, `outcome="synced"} 1`}},
	} {
		t.Run(name, func(t *testing.T) {
			doer := jiraWorkItemsDoerFunc(func(request *http.Request) (*http.Response, error) {
				respond := func(status int, body string) (*http.Response, error) {
					return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
				}
				switch {
				case request.URL.Path == "/rest/api/3/search/jql":
					return respond(http.StatusOK, `{"issues":[{"id":"20001","key":"OPS-501","self":"https://acme.atlassian.net/rest/api/3/issue/OPS-501","fields":{"project":{"key":"OPS"},"summary":"First","status":{"name":"Open","statusCategory":{"key":"new"}},"issuetype":{"name":"Task"},"labels":[],"created":"2026-08-01T00:00:00Z","updated":"2026-08-01T00:00:00Z"},"changelog":{"histories":[]}}],"isLast":true}`)
				case request.URL.Path == "/rest/api/3/changelog/bulkfetch":
					return respond(http.StatusOK, `{"issueChangeLogs":[],"nextPageToken":null}`)
				case request.URL.Path == "/rest/dev-status/1.0/issue/detail":
					if request.URL.Query().Get("applicationType") == "GitLab" {
						return respond(c.gitlabStatus, c.gitlabBody)
					}
					return respond(http.StatusOK, github)
				case request.URL.Path == "/rest/api/3/field":
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"id":"summary","name":"Summary","custom":false,"schema":{"type":"string"}}]`)), Request: request}, nil
				default:
					t.Fatalf("unexpected request %s", request.URL.String())
					return nil, nil
				}
			})
			claim := jiraFixtureWindow(nativeTestClaim("jira", "work-items"))
			claim.SourceExternalID = "OPS"
			claim.DatasetOptions = map[string]any{"fetch_dev_status": true, "fetch_comments": false}
			client := jiraDevStatusTestClientWithRetries(t, fakehttp.Client(doer), 1)
			client.Metrics = providerfoundation.NewMetrics()
			batch, err := jiraAtlassianCompleteHandler(t).Collect(context.Background(), claim, providerfoundation.Credential{}, client, time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC))
			if err != nil {
				t.Fatal(err)
			}
			if (batch.Watermark != nil) != c.wantWatermark {
				t.Fatalf("watermark=%v want present=%v", batch.Watermark, c.wantWatermark)
			}
			_, incomplete := batch.Result["incomplete"]
			if incomplete != c.wantIncomplete {
				t.Fatalf("result=%v want incomplete=%v", batch.Result, c.wantIncomplete)
			}
			if got := batch.Result["dev_status_pull_requests_synced"]; got != 1 {
				t.Fatalf("the GitHub row must be kept whatever GitLab answered: result=%v", batch.Result)
			}
			var exposition strings.Builder
			if err := client.Metrics.WritePrometheus(&exposition); err != nil {
				t.Fatal(err)
			}
			for _, want := range c.wantMetrics {
				if absent, isAbsent := strings.CutPrefix(want, "!"); isAbsent {
					if strings.Contains(exposition.String(), "dev_health_jira_dev_status_total{"+absent) {
						t.Errorf("metrics must not carry %s (a partial failure is not a synced issue):\n%s", absent, exposition.String())
					}
					continue
				}
				if !strings.Contains(exposition.String(), "dev_health_jira_dev_status_total{"+want) {
					t.Errorf("metrics lack %s:\n%s", want, exposition.String())
				}
			}
			byType, _ := batch.Result["dev_status_by_application_type"].(map[string]map[string]int)
			if byType["GitHub"]["synced"] != 1 || len(byType["GitLab"]) != 1 {
				t.Fatalf("by application type=%v", byType)
			}
		})
	}
}

// CHAOS-8805, review round 1: the route the selector constructs for Jira (this
// one) emits the window line, with the bounded JQL, so a regression in the bound
// is visible at Info on the active route.
func TestJiraAtlassianRouteLogsItsFetchWindowAtInfo(t *testing.T) {
	var logged lockedLogBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	claim := jiraAtlassianClaim()
	doer := &jiraAtlassianDoer{t: t}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	if _, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	); err != nil {
		t.Fatal(err)
	}
	line := logged.String()
	if !strings.Contains(line, "msg=jira_work_items_window") || !strings.Contains(line, "issues=1") ||
		!strings.Contains(line, "updated >= '2026-06-30' AND updated < '2026-09-02'") || strings.Contains(line, "statusCategory") {
		t.Fatalf("the active Jira route did not log its bounded window: %q", line)
	}
}

// A failed search still emits the window line (search_failed=true, the error
// class, never its text): a planned unit that read nothing is not silent at Info.
func TestJiraAtlassianRouteLogsItsFetchWindowWhenTheSearchFails(t *testing.T) {
	var logged lockedLogBuffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	claim := jiraAtlassianClaim()
	doer := &jiraAtlassianDoer{t: t, searchStatus: http.StatusBadRequest}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	if _, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	); err == nil {
		t.Fatal("the failed search returned no error")
	}
	line := logged.String()
	if !strings.Contains(line, "msg=jira_work_items_window") || !strings.Contains(line, "search_failed=true") || !strings.Contains(line, "issues=0") {
		t.Fatalf("a failed search emitted no window line: %q", line)
	}
}

// The Atlassian route accounts its search, changelog, board and sprint reads to
// jira_jql / jira_issue_enrichment and the worklog reads to jira_worklogs, the
// families the dispatch estimate names; none is left unlabelled.
func TestJiraAtlassianRouteLabelsEveryRequestWithTheEstimatesFamilies(t *testing.T) {
	claim := jiraAtlassianClaim()
	doer := &jiraAtlassianDoer{t: t}
	client := jiraWorkItemsTestClient(t, fakehttp.Client(doer), providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil }))
	client.Ledger = providerfoundation.NewRequestLedger()
	if _, err := jiraAtlassianCompleteHandler(t).Collect(
		context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC),
	); err != nil {
		t.Fatal(err)
	}
	assertRouteRequestsAreLabelled(t, "jira", claim.Dataset, client.Ledger, "jira_jql", "jira_issue_enrichment", "jira_worklogs")
}

// The GraphQL client of the route is a second client; its wire requests are
// part of the unit and are counted in the unit's ledger with the REST ones.
func TestJiraAtlassianRouteCountsTheGraphQLClientsRequestsInTheUnitLedger(t *testing.T) {
	claim := jiraAtlassianClaim()
	claim.DatasetOptions["atlassian_gql_enabled"] = true
	rest := &jiraAtlassianDoer{t: t}
	restHits, graphqlHits := 0, 0
	restCounting := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		restHits++
		return rest.Do(request)
	})
	graphql := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		graphqlHits++
		body := `{"data":{"issue":{"worklogs":{"pageInfo":{"hasNextPage":false,"endCursor":""},"edges":[]}}}}`
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)), Request: request,
		}, nil
	})
	lease := providerfoundation.LeaseGuardFunc(func(context.Context) error { return nil })
	client := jiraWorkItemsTestClient(t, fakehttp.Client(restCounting), lease)
	client.Ledger = providerfoundation.NewRequestLedger()
	handler := jiraAtlassianCompleteHandler(t)
	handler.CloudID, handler.GraphQLClient = "cloud-301", jiraWorkItemsTestClient(t, fakehttp.Client(graphql), lease)
	if _, err := handler.Collect(context.Background(), claim, providerfoundation.Credential{}, client,
		time.Date(2026, 8, 10, 12, 0, 0, 123456000, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if graphqlHits == 0 {
		t.Fatal("the route sent no GraphQL request, so nothing below tests anything")
	}
	entries, dropped := client.Ledger.Snapshot()
	counted := 0
	for _, entry := range entries {
		counted += entry.Requests
	}
	if counted != restHits+graphqlHits || dropped != 0 {
		t.Fatalf("ledger counted %d (dropped %d), want %d REST + %d GraphQL wire requests: %v", counted, dropped, restHits, graphqlHits, entries)
	}
}

func jiraBulkAsksFor(request *http.Request, id string) bool {
	raw, err := io.ReadAll(request.Body)
	if err != nil {
		return false
	}
	return strings.Contains(string(raw), `"`+id+`"`)
}
