package providersync

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/fakehttp"
)

// chaos9858Responses holds two issues of acme/api: 42 and its task 43.
func chaos9858Responses() map[string][]string {
	responses := gitLabWorkItemResponses()
	root := "/api/v4/projects/123"
	issues := responses[root+"/issues?page=1"]
	responses[root+"/issues?page=1"] = []string{strings.TrimSuffix(issues[0], "]") +
		`,{"iid":43,"title":"Task of 42","state":"opened","created_at":"2026-07-02T09:00:00Z","updated_at":"2026-07-03T09:00:00Z","labels":[],"assignees":[]}]`, `[]`}
	for _, nested := range []string{"resource_label_events", "resource_state_events", "links", "closed_by", "notes"} {
		responses[root+"/issues/43/"+nested+"?page=1"] = []string{`[]`}
	}
	return responses
}

func chaos9858Collect(t *testing.T, doer *gitLabWorkItemsDoer) (CompleteRouteBatch, *providerfoundation.HTTPClient, error) {
	t.Helper()
	claim := nativeTestClaim("gitlab", "work-items")
	client := gitLabWorkItemsClient(t, fakehttp.Client(doer))
	client.Ledger = providerfoundation.NewRequestLedger()
	batch, err := (GitLabWorkItemsRouteHandler{StatusMapping: loadRealStatusMapping(t), PerPage: 2, MaxPages: 10, NestedMaxPages: 10}).Collect(
		context.Background(), claim, providerfoundation.Credential{Provider: "gitlab", ID: claim.CredentialID}, client,
		time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC),
	)
	return batch, client, err
}

func chaos9858IssueRows(t *testing.T, batch CompleteRouteBatch) map[string]gitlabWorkItemRow {
	t.Helper()
	out := map[string]gitlabWorkItemRow{}
	for _, effect := range batch.Effects {
		if effect.Destination != "work_items" {
			continue
		}
		for _, raw := range effect.Rows {
			var row gitlabWorkItemRow
			if err := jsonUnmarshalEffect(raw, &row); err != nil {
				t.Fatal(err)
			}
			out[row.WorkItemID] = row
		}
	}
	return out
}

// CHAOS-9858: the route reads each issue's work-item hierarchy parent and
// writes it to parent_id as the parent's own work item id: a task under an
// issue of the same project, and an issue under an item of another project.
func TestChaos9858RedGitLabIssueTaskParent(t *testing.T) {
	doer := &gitLabWorkItemsDoer{responses: chaos9858Responses(), hierarchyParents: map[string]string{
		"42": `{"iid":"3","workItemType":{"name":"Objective"},"project":{"fullPath":"acme/web"}}`,
		"43": `{"iid":"42","workItemType":{"name":"Issue"},"project":{"fullPath":"acme/api"}}`,
	}}
	batch, client, err := chaos9858Collect(t, doer)
	if err != nil {
		t.Fatal(err)
	}
	rows := chaos9858IssueRows(t, batch)
	for id, want := range map[string]string{"gitlab:acme/api#43": "gitlab:acme/api#42", "gitlab:acme/api#42": "gitlab:acme/web#3"} {
		row, ok := rows[id]
		if !ok {
			t.Fatalf("no row for %s", id)
		}
		if row.ParentID == nil || *row.ParentID != want {
			t.Fatalf("%s parent_id=%s want %s", id, valueOrNil(row.ParentID), want)
		}
	}
	if row := rows["gitlab:acme/api!9"]; row.ParentID != nil {
		t.Fatalf("merge request parent_id=%s want none", *row.ParentID)
	}
	posts := 0
	for _, request := range doer.requests {
		if request.Method == http.MethodPost {
			posts++
		}
	}
	if posts != 1 || batch.Evidence.Requests != len(doer.requests) {
		t.Fatalf("hierarchy posts=%d requests=%d evidence=%d, want one post for two issues, all counted", posts, len(doer.requests), batch.Evidence.Requests)
	}
	assertRouteRequestsAreLabelled(t, "gitlab", "work-items", client.Ledger, "issues")
}
