package providersync

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

var chaos9856Now = time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)

func chaos9856IssueParent(t *testing.T, names githubRepoNames, parentField string) *string {
	t.Helper()
	row, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), names,
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[]`+parentField+`}`),
		nil, chaos9856Now)
	if err != nil {
		t.Fatal(err)
	}
	return row.ParentID
}

func chaos9856BoardRow(t *testing.T, content string) githubWorkItemRow {
	t.Helper()
	var payload gitHubProjectV2ItemPayload
	if err := json.Unmarshal([]byte(`{"id":"PVTI_1","createdAt":"2026-10-01T00:00:00Z","content":{"__typename":"Issue","id":"I_1","number":7,
		"title":"Board child","state":"OPEN","createdAt":"2026-10-01T00:00:00Z","updatedAt":"2026-10-02T00:00:00Z",
		"repository":{"nameWithOwner":"acme/api"},"labels":{"nodes":[]},"assignees":{"nodes":[]}`+content+`},"fieldValues":{"nodes":[]}}`), &payload); err != nil {
		t.Fatal(err)
	}
	row, kept, err := normalizeGitHubProjectV2Item(nativeTestClaim("github", "work-items"), payload, "ghprojv2:acme/1", nil, chaos9856Now)
	if err != nil || !kept {
		t.Fatalf("kept=%v err=%v", kept, err)
	}
	return row
}

func chaos9856Want(t *testing.T, label string, got *string, want string) {
	t.Helper()
	switch {
	case want == "" && got != nil:
		t.Errorf("%s: parent_id=%q want none", label, *got)
	case want != "" && (got == nil || *got != want):
		t.Errorf("%s: parent_id=%q want %q", label, valueOrNil(got), want)
	}
}

func TestChaos9856RedGitHubIssueParent(t *testing.T) {
	same := sameGitHubRepoNames("acme/api")
	chaos9856Want(t, "same repository", chaos9856IssueParent(t, same, `,"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"`), "gh:acme/api#1")
	chaos9856Want(t, "renamed repository keys the minted identity", chaos9856IssueParent(t,
		githubRepoNames{Current: "acme/new", Identity: "acme/old"}, `,"parent_issue_url":"https://api.github.com/repos/Acme/New/issues/1"`), "gh:acme/old#1")
	chaos9856Want(t, "other repository keeps its stated name", chaos9856IssueParent(t, same, `,"parent_issue_url":"https://api.github.com/repos/acme/lib/issues/3"`), "gh:acme/lib#3")
	chaos9856Want(t, "null parent", chaos9856IssueParent(t, same, `,"parent_issue_url":null`), "")
	chaos9856Want(t, "no parent key", chaos9856IssueParent(t, same, ``), "")
	for _, bad := range []string{"", "https://api.github.com/repos/acme/api/issues/0", "https://api.github.com/repos/acme/api/pulls/1", "https://api.github.com/acme/api/issues/x"} {
		chaos9856Want(t, "unusable url "+bad, chaos9856IssueParent(t, same, `,"parent_issue_url":"`+bad+`"`), "")
	}
}

func TestChaos9856RedGitHubPullRequestKeepsNoParent(t *testing.T) {
	rows, err := normalizeGitHubPullRequestBundle(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":8,"title":"Change","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, nil, nil, nil, chaos9856Now)
	if err != nil || len(rows.WorkItems) != 1 {
		t.Fatalf("rows=%d err=%v", len(rows.WorkItems), err)
	}
	chaos9856Want(t, "pull request", rows.WorkItems[0].ParentID, "")
}

func TestChaos9856RedGitHubProjectsV2IssueParent(t *testing.T) {
	chaos9856Want(t, "same repository", chaos9856BoardRow(t, `,"parent":{"number":1,"repository":{"nameWithOwner":"acme/api"}}`).ParentID, "gh:acme/api#1")
	chaos9856Want(t, "other repository", chaos9856BoardRow(t, `,"parent":{"number":3,"repository":{"nameWithOwner":"acme/lib"}}`).ParentID, "gh:acme/lib#3")
	chaos9856Want(t, "null parent", chaos9856BoardRow(t, `,"parent":null`).ParentID, "")
	chaos9856Want(t, "no parent key", chaos9856BoardRow(t, ``).ParentID, "")
	chaos9856Want(t, "blank parent repository", chaos9856BoardRow(t, `,"parent":{"number":3,"repository":{"nameWithOwner":""}}`).ParentID, "")
}

func TestChaos9856RedGitHubParentSurvivesRestThenBoard(t *testing.T) {
	rest, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, chaos9856Now)
	if err != nil {
		t.Fatal(err)
	}
	board := chaos9856BoardRow(t, `,"parent":{"number":1,"repository":{"nameWithOwner":"acme/api"}}`)
	if rest.WorkItemID != board.WorkItemID {
		t.Fatalf("ids differ: %s %s", rest.WorkItemID, board.WorkItemID)
	}
	merged := mergeGitHubProjectV2Rows(githubWorkItemRows{WorkItems: []githubWorkItemRow{rest}}, githubWorkItemRows{WorkItems: []githubWorkItemRow{board}})
	if len(merged.WorkItems) != 1 {
		t.Fatalf("rows=%d", len(merged.WorkItems))
	}
	chaos9856Want(t, "after the board row replaced the REST row", merged.WorkItems[0].ParentID, "gh:acme/api#1")
}

func TestChaos9856RedBoardRowWithoutParentKeepsRestParent(t *testing.T) {
	rest, err := normalizeGitHubIssueWorkItem(nativeTestClaim("github", "work-items"), sameGitHubRepoNames("acme/api"),
		uuid.MustParse("0b7e3d4e-1111-4222-8333-944455556666"),
		json.RawMessage(`{"number":7,"title":"Child","state":"open","created_at":"2026-10-01T00:00:00Z","labels":[],
			"parent_issue_url":"https://api.github.com/repos/acme/api/issues/1"}`), nil, chaos9856Now)
	if err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"no parent key":   ``,
		"unusable parent": `,"parent":{"number":0,"repository":{"nameWithOwner":""}}`,
		"null parent":     `,"parent":null`,
	} {
		board := chaos9856BoardRow(t, content)
		merged := mergeGitHubProjectV2Rows(githubWorkItemRows{WorkItems: []githubWorkItemRow{rest}}, githubWorkItemRows{WorkItems: []githubWorkItemRow{board}})
		if len(merged.WorkItems) != 1 {
			t.Fatalf("%s: rows=%d", name, len(merged.WorkItems))
		}
		chaos9856Want(t, name, merged.WorkItems[0].ParentID, "gh:acme/api#1")
	}
}
