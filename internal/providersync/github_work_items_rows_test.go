package providersync

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNormalizeGitHubIssueWorkItemMatchesProductionBoundary(t *testing.T) {
	t.Parallel()
	normalizedAt := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	repoID := uuid.MustParse("c7198fbc-1945-3717-05d8-eb78866b4e79")
	claim := githubWorkItemOracleClaim()
	body := json.RawMessage(`{
      "number": 42,
      "title": "Repair delivery path",
      "body": "Closes CHAOS-42",
      "state": "open",
      "created_at": "2026-08-01T08:00:00.123456Z",
      "updated_at": "2026-08-03T09:30:00.654321Z",
      "labels": [
        {"name":"doing"},
        {"name":"bug"},
        {"name":"p1"}
      ],
      "assignees": [
        {"email":"DEV@EXAMPLE.COM","login":"dev"},
        {"login":"octocat"},
        {"name":"Unknown User"}
      ],
      "user": {"login":"reporter"},
      "html_url": "https://github.com/acme/api/issues/42"
    }`)
	row, err := normalizeGitHubIssueWorkItem(
		claim, sameGitHubRepoNames("acme/api"), repoID, body, nil, normalizedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	wantAssignees := []string{"dev@example.com", "github:octocat", "Unknown User"}
	if row.WorkItemID != "gh:acme/api#42" || row.Type != "bug" ||
		row.Status != "in_progress" || row.StatusRaw == nil || *row.StatusRaw != "open" ||
		row.ProjectID == nil || *row.ProjectID != "acme/api" ||
		row.Reporter == nil || *row.Reporter != "github:reporter" ||
		!reflect.DeepEqual(row.Assignees, wantAssignees) ||
		row.PriorityRaw == nil || *row.PriorityRaw != "high" ||
		row.ServiceClass == nil || *row.ServiceClass != "fixed_date" ||
		row.CreatedAt.Nanosecond() != 123456000 || row.UpdatedAt.Nanosecond() != 654321000 ||
		row.CompletedAt != nil || row.ClosedAt != nil || row.OrgID != claim.OrgID {
		t.Fatalf("row=%+v", row)
	}
}

func TestNormalizeGitHubIssueWorkItemFallsBackLikePython(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 4, 12, 0, 0, 123456000, time.UTC)
	claim := githubWorkItemOracleClaim()
	repoID := uuid.MustParse("c7198fbc-1945-3717-05d8-eb78866b4e79")
	row, err := normalizeGitHubIssueWorkItem(
		claim, sameGitHubRepoNames("acme/api"), repoID,
		json.RawMessage(`{"number":7,"title":"Closed","state":"closed","closed_at":"2026-08-03T10:00:00Z"}`),
		nil, now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != "done" || !row.CreatedAt.Equal(now) || !row.UpdatedAt.Equal(now) ||
		row.CompletedAt == nil || row.ClosedAt == nil || !row.CompletedAt.Equal(*row.ClosedAt) ||
		row.Assignees == nil || row.Labels == nil {
		t.Fatalf("row=%+v", row)
	}
}

func TestNormalizeGitHubSprintMatchesProductionBoundary(t *testing.T) {
	t.Parallel()
	claim := githubWorkItemOracleClaim()
	now := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	row, err := normalizeGitHubSprint(
		claim, "acme/api",
		json.RawMessage(`{
          "id":9007199254740993,
          "number":7,
          "title":"August",
          "state":"closed",
          "created_at":"2026-08-01T00:00:00Z",
          "due_on":"2026-08-31T23:59:59.987654Z"
        }`),
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if row.SprintID != "ghms:acme/api:9007199254740993" || row.Name == nil ||
		*row.Name != "August" || row.State == nil || *row.State != "closed" ||
		row.CompletedAt == nil || row.EndedAt == nil || !row.CompletedAt.Equal(*row.EndedAt) ||
		row.EndedAt.Nanosecond() != 987654000 ||
		!row.LastSynced.Equal(now) || row.OrgID != claim.OrgID {
		t.Fatalf("row=%+v", row)
	}
}

// TestGitHubWorkItemCompositeDeclaresEveryPythonBatchFamily pins the seven
// families Python's GitHubProvider._ingest_with_client emits, IN ORDER, plus
// the Go-only families declared separately below.
//
// The split is the point. Anything in the first list is a parity claim: adding
// to it silently would assert Python emits a family it does not. Anything in
// the second is a deliberate divergence of record -- Go emits it and Python
// never did -- so it has to be named here rather than merged into the parity
// list where it would read as ported behaviour.
func TestGitHubWorkItemCompositeDeclaresEveryPythonBatchFamily(t *testing.T) {
	t.Parallel()
	typeOf := reflect.TypeOf(githubWorkItemRows{})
	pythonFamilies := []string{
		"WorkItems", "StatusTransitions", "Dependencies", "ReopenEvents",
		"Interactions", "Sprints", "AIAttributions",
	}
	// CHAOS-4194: board membership and the `projects` catalogue row. Python's
	// normalizer drops PR board items outright (normalize.py:514) and writes no
	// projects row for a Projects v2 target at all, so neither family has a
	// Python counterpart to be at parity with.
	goOnlyFamilies := []string{"ProjectMemberships", "Projects"}
	want := append(append([]string{}, pythonFamilies...), goOnlyFamilies...)
	got := make([]string, 0, typeOf.NumField())
	for index := 0; index < typeOf.NumField(); index++ {
		got = append(got, typeOf.Field(index).Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("batch families=%v want=%v", got, want)
	}
}

// CHAOS-4757: closingIssuesReferences is GitHub's own PRIMARY provider-
// attached PR-issue link mechanism (as opposed to extractGitHubWorkItemDependencies'
// FALLBACK text-parse, covered by TestNormalizeGitHubPullRequestBundlePreservesPythonPRSemantics).
// This is red on origin/main: extractGitHubClosingIssueReferences does not
// exist there, so this test does not compile against that tree.
func TestExtractGitHubClosingIssueReferencesEmitsDedupedCrossRepoEdges(t *testing.T) {
	t.Parallel()
	claim := githubWorkItemOracleClaim()
	normalizedAt := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	workItemID := "ghpr:acme/api#42"
	raw := []json.RawMessage{
		json.RawMessage(`{"number":501,"repository":{"nameWithOwner":"acme/api"}}`),
		// Duplicate target must not produce a second row.
		json.RawMessage(`{"number":501,"repository":{"nameWithOwner":"acme/api"}}`),
		// Cross-repo closing reference (a PR in one repo closing an issue in
		// another) must resolve to the OTHER repo, not the PR's own.
		json.RawMessage(`{"number":9,"repository":{"nameWithOwner":"acme/docs"}}`),
		// Zero/missing number or repository must be skipped, not error.
		json.RawMessage(`{"number":0,"repository":{"nameWithOwner":"acme/api"}}`),
		json.RawMessage(`{"number":7,"repository":{"nameWithOwner":""}}`),
	}
	rows, err := extractGitHubClosingIssueReferences(claim, sameGitHubRepoNames("acme/api"), workItemID, raw, normalizedAt)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(rows))
	for _, row := range rows {
		got = append(got, row.SourceWorkItemID+"|"+row.TargetWorkItemID+"|"+row.RelationshipType+"|"+row.RelationshipTypeRaw)
		if row.OrgID != claim.OrgID || !row.LastSynced.Equal(normalizedAt) ||
			row.RelationshipSemanticsVersion != "canonical-blocks.v2" {
			t.Fatalf("row=%+v", row)
		}
	}
	want := []string{
		"ghpr:acme/api#42|gh:acme/api#501|relates_to|github_closing_reference",
		"ghpr:acme/api#42|gh:acme/docs#9|relates_to|github_closing_reference",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("closing-reference rows=%v want=%v", got, want)
	}
}

func TestExtractGitHubClosingIssueReferencesRejectsMalformedNode(t *testing.T) {
	t.Parallel()
	claim := githubWorkItemOracleClaim()
	normalizedAt := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	_, err := extractGitHubClosingIssueReferences(
		claim, sameGitHubRepoNames("acme/api"), "ghpr:acme/api#42", []json.RawMessage{json.RawMessage(`not-json`)}, normalizedAt,
	)
	if err == nil {
		t.Fatal("expected a normalization error for a malformed node")
	}
}

func githubWorkItemOracleClaim() Claim {
	return Claim{Unit: Unit{
		ID:        "11111111-1111-4111-8111-111111111111",
		SyncRunID: "22222222-2222-4222-8222-222222222222", OrgID: "org-acme",
		IntegrationID: "33333333-3333-4333-8333-333333333333",
		SourceID:      "44444444-4444-4444-8444-444444444444",
		Provider:      "github", Dataset: "work-items", CostClass: "medium",
		Mode: "incremental", SourceExternalID: "acme/api",
		CredentialID: "55555555-5555-4555-8555-555555555555",
		AuthSource:   "database",
	}, Owner: "66666666-6666-4666-8666-666666666666", Attempt: 1,
		LeaseExpiresAt: time.Date(2026, 8, 4, 13, 0, 0, 0, time.UTC)}
}

// CHAOS-9856: GitHub issue and Projects v2 parents.
var githubParentTestNow = time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)

func githubIssueParentOf(t *testing.T, names githubRepoNames, parentField string) *string {
	t.Helper()
	row, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), names,
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[]`+parentField+`}`),
		nil, githubParentTestNow)
	if err != nil {
		t.Fatal(err)
	}
	return row.ParentID
}

func githubBoardRowWith(t *testing.T, content string) githubWorkItemRow {
	t.Helper()
	var payload gitHubProjectV2ItemPayload
	if err := json.Unmarshal([]byte(`{"id":"PVTI_1","createdAt":"2026-10-01T00:00:00Z","content":{"__typename":"Issue","id":"I_1","number":7,
		"title":"Board child","state":"OPEN","createdAt":"2026-10-01T00:00:00Z","updatedAt":"2026-10-02T00:00:00Z",
		"repository":{"nameWithOwner":"acme/api"},"labels":{"nodes":[]},"assignees":{"nodes":[]}`+content+`},"fieldValues":{"nodes":[]}}`), &payload); err != nil {
		t.Fatal(err)
	}
	row, kept, err := normalizeGitHubProjectV2Item(nativeTestClaim("github", "work-items"), payload, "ghprojv2:acme/1", nil, githubParentTestNow)
	if err != nil || !kept {
		t.Fatalf("kept=%v err=%v", kept, err)
	}
	return row
}

func wantParentID(t *testing.T, label string, got *string, want string) {
	t.Helper()
	switch {
	case want == "" && got != nil:
		t.Errorf("%s: parent_id=%q want none", label, *got)
	case want != "" && (got == nil || *got != want):
		t.Errorf("%s: parent_id=%q want %q", label, valueOrNil(got), want)
	}
}

func TestGitHubIssueParent(t *testing.T) {
	same := sameGitHubRepoNames("acme/api")
	wantParentID(t, "same repository", githubIssueParentOf(t, same, `,"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"`), "gh:acme/api#1")
	wantParentID(t, "renamed repository keys the minted identity", githubIssueParentOf(t,
		githubRepoNames{Current: "acme/new", Identity: "acme/old"}, `,"parent_issue_url":"https://api.github.com/repos/Acme/New/issues/1"`), "gh:acme/old#1")
	wantParentID(t, "other repository keeps its stated name", githubIssueParentOf(t, same, `,"parent_issue_url":"https://api.github.com/repos/acme/lib/issues/3"`), "gh:acme/lib#3")
	wantParentID(t, "null parent", githubIssueParentOf(t, same, `,"parent_issue_url":null`), "")
	wantParentID(t, "no parent key", githubIssueParentOf(t, same, ``), "")
	for _, bad := range []string{"", "https://api.github.com/repos/acme/api/issues/0", "https://api.github.com/repos/acme/api/pulls/1", "https://api.github.com/acme/api/issues/x"} {
		wantParentID(t, "unusable url "+bad, githubIssueParentOf(t, same, `,"parent_issue_url":"`+bad+`"`), "")
	}
}

func TestGitHubPullRequestKeepsNoParent(t *testing.T) {
	rows, err := normalizeGitHubPullRequestBundle(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":8,"title":"Change","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, nil, nil, nil, githubParentTestNow)
	if err != nil || len(rows.WorkItems) != 1 {
		t.Fatalf("rows=%d err=%v", len(rows.WorkItems), err)
	}
	wantParentID(t, "pull request", rows.WorkItems[0].ParentID, "")
}

func TestGitHubProjectsV2IssueParent(t *testing.T) {
	wantParentID(t, "same repository", githubBoardRowWith(t, `,"parent":{"number":1,"repository":{"nameWithOwner":"acme/api"}}`).ParentID, "gh:acme/api#1")
	wantParentID(t, "other repository", githubBoardRowWith(t, `,"parent":{"number":3,"repository":{"nameWithOwner":"acme/lib"}}`).ParentID, "gh:acme/lib#3")
	wantParentID(t, "null parent", githubBoardRowWith(t, `,"parent":null`).ParentID, "")
	wantParentID(t, "no parent key", githubBoardRowWith(t, ``).ParentID, "")
	wantParentID(t, "blank parent repository", githubBoardRowWith(t, `,"parent":{"number":3,"repository":{"nameWithOwner":""}}`).ParentID, "")
}

func TestGitHubParentSurvivesRestThenBoard(t *testing.T) {
	rest, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, githubParentTestNow)
	if err != nil {
		t.Fatal(err)
	}
	board := githubBoardRowWith(t, `,"parent":{"number":1,"repository":{"nameWithOwner":"acme/api"}}`)
	if rest.WorkItemID != board.WorkItemID {
		t.Fatalf("ids differ: %s %s", rest.WorkItemID, board.WorkItemID)
	}
	merged := mergeGitHubProjectV2Rows(githubWorkItemRows{WorkItems: []githubWorkItemRow{rest}}, githubWorkItemRows{WorkItems: []githubWorkItemRow{board}})
	if len(merged.WorkItems) != 1 {
		t.Fatalf("rows=%d", len(merged.WorkItems))
	}
	wantParentID(t, "after the board row replaced the REST row", merged.WorkItems[0].ParentID, "gh:acme/api#1")
}

func TestGitHubBoardRowWithoutParentKeepsRestParent(t *testing.T) {
	rest, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, githubParentTestNow)
	if err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"no parent key":   ``,
		"unusable parent": `,"parent":{"number":0,"repository":{"nameWithOwner":""}}`,
		"null parent":     `,"parent":null`,
	} {
		board := githubBoardRowWith(t, content)
		merged := mergeGitHubProjectV2Rows(githubWorkItemRows{WorkItems: []githubWorkItemRow{rest}}, githubWorkItemRows{WorkItems: []githubWorkItemRow{board}})
		if len(merged.WorkItems) != 1 {
			t.Fatalf("%s: rows=%d", name, len(merged.WorkItems))
		}
		wantParentID(t, name, merged.WorkItems[0].ParentID, "gh:acme/api#1")
	}
}
