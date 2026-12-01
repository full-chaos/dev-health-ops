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
	if batch.Result["hierarchy_unsupported"] != 0 {
		t.Fatalf("hierarchy_unsupported=%v on a supported schema, want 0", batch.Result["hierarchy_unsupported"])
	}
}

// An epic parent is the issue's epic: epic_id keeps it and parent_id stays
// empty. A group-level parent has no "<path>#<iid>" key and is no parent.
func TestChaos9858EpicParentIsNotWrittenToParentID(t *testing.T) {
	responses := chaos9858Responses()
	root := "/api/v4/projects/123"
	issues := responses[root+"/issues?page=1"]
	issues[0] = strings.Replace(issues[0], `"due_date":"2026-07-20"}`, `"due_date":"2026-07-20","epic":{"id":900,"iid":4,"group_id":12}}`, 1)
	doer := &gitLabWorkItemsDoer{responses: responses, hierarchyParents: map[string]string{
		"42": `{"iid":"4","workItemType":{"name":"Epic"},"project":null}`,
		"43": `{"iid":"8","workItemType":{"name":"Issue"},"project":null}`,
	}}
	batch, _, err := chaos9858Collect(t, doer)
	if err != nil {
		t.Fatal(err)
	}
	rows := chaos9858IssueRows(t, batch)
	issue, task := rows["gitlab:acme/api#42"], rows["gitlab:acme/api#43"]
	if issue.ParentID != nil || task.ParentID != nil {
		t.Fatalf("parent_id issue=%s task=%s, want none", valueOrNil(issue.ParentID), valueOrNil(task.ParentID))
	}
	if issue.EpicID == nil || *issue.EpicID != "gitlab:12:epic:4" {
		t.Fatalf("epic_id=%s want gitlab:12:epic:4", valueOrNil(issue.EpicID))
	}
}

// parent_id is a stated column: a row written without the parent clears it.
// So a hierarchy answer that failed or is incomplete fails the unit, and no
// row is written.
func TestChaos9858HierarchyPageFailureFailsTheUnit(t *testing.T) {
	page := func(hasNext string, nodes ...string) string {
		return `{"data":{"project":{"workItems":{"pageInfo":{"hasNextPage":` + hasNext + `},"nodes":[` + strings.Join(nodes, ",") + `]}}}}`
	}
	node := func(iid string) string { return `{"iid":"` + iid + `","widgets":[]}` }
	for name, doer := range map[string]*gitLabWorkItemsDoer{
		"status 502":                      {statusByPath: map[string]int{"/api/graphql": http.StatusBadGateway}},
		"graphql errors":                  {hierarchyBodies: []string{`{"data":{"project":null},"errors":[{"message":"boom"}]}`}},
		"schema error plus another error": {hierarchyBodies: []string{`{"errors":[` + chaos9858UndefinedWorkItems + `,{"message":"boom"}]}`}},
		"internal error":                  {hierarchyBodies: []string{`{"errors":[{"message":"Internal server error"}]}`}},
		"project null":                    {hierarchyBodies: []string{`{"data":{"project":null}}`}},
		"iid missing":                     {hierarchyBodies: []string{page("false", node("42"))}},
		"iid not asked":                   {hierarchyBodies: []string{page("false", node("42"), node("43"), node("44"))}},
		"iid twice":                       {hierarchyBodies: []string{page("false", node("42"), node("42"))}},
		"next page":                       {hierarchyBodies: []string{page("true", node("42"), node("43"))}},
		"page end missing":                {hierarchyBodies: []string{`{"data":{"project":{"workItems":{"nodes":[]}}}}`}},
	} {
		t.Run(name, func(t *testing.T) {
			doer.responses = chaos9858Responses()
			batch, _, err := chaos9858Collect(t, doer)
			if err == nil {
				t.Fatalf("the unit succeeded with %d effects, want it failed", len(batch.Effects))
			}
			if len(batch.Effects) != 0 {
				t.Fatalf("a failed unit returned %d effects", len(batch.Effects))
			}
		})
	}
}

const chaos9858UndefinedWorkItems = `{"message":"Field 'workItems' doesn't exist on type 'Project'","locations":[{"line":3,"column":5}],` +
	`"path":["query","project","workItems"],"extensions":{"code":"undefinedField","typeName":"Project","fieldName":"workItems"}}`

// GitLab older than 15.1 has no Project.workItems: the unit degrades instead of
// failing. Its rows carry no parent and the result counts one unsupported read.
func TestChaos9858HierarchyUnsupportedSchemaDegrades(t *testing.T) {
	for name, body := range map[string]string{
		"undefined field":    `{"errors":[` + chaos9858UndefinedWorkItems + `]}`,
		"message only":       `{"errors":[{"message":"Field 'workItems' doesn't exist on type 'Project'"}]}`,
		"no widget type":     `{"errors":[{"message":"No such type WorkItemWidgetHierarchy, so it can't be a fragment condition","extensions":{"code":"undefinedType"}}]}`,
		"argument not known": `{"errors":[{"message":"Field 'workItems' doesn't accept argument 'iids'","extensions":{"code":"argumentNotAccepted"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			doer := &gitLabWorkItemsDoer{responses: chaos9858Responses(), hierarchyBodies: []string{body}}
			batch, _, err := chaos9858Collect(t, doer)
			if err != nil {
				t.Fatalf("the unit failed on an unsupported hierarchy schema: %v", err)
			}
			rows := chaos9858IssueRows(t, batch)
			for _, id := range []string{"gitlab:acme/api#42", "gitlab:acme/api#43"} {
				row, ok := rows[id]
				if !ok || row.ParentID != nil {
					t.Fatalf("%s present=%v parent_id=%s, want a row with no parent", id, ok, valueOrNil(row.ParentID))
				}
			}
			posts := 0
			for _, request := range doer.requests {
				if request.Method == http.MethodPost {
					posts++
				}
			}
			if batch.Result["hierarchy_unsupported"] != 1 || posts != 1 {
				t.Fatalf("hierarchy_unsupported=%v posts=%d, want 1 and 1", batch.Result["hierarchy_unsupported"], posts)
			}
		})
	}
}

// One hierarchy request names at most 100 iids, and asks for one page of the
// same size: the requests of a project are bounded by its issue list.
func TestChaos9858HierarchyRequestsAreBoundedPerProject(t *testing.T) {
	var sizes []int
	doer := jiraAtlassianDoerFunc(func(request *http.Request) (*http.Response, error) {
		var query struct {
			Variables struct {
				FullPath string   `json:"fullPath"`
				IIDs     []string `json:"iids"`
				First    int      `json:"first"`
			} `json:"variables"`
		}
		if err := json.NewDecoder(request.Body).Decode(&query); err != nil {
			return nil, err
		}
		if request.URL.Path != "/api/graphql" || query.Variables.FullPath != "acme/api" || query.Variables.First != 100 {
			t.Fatalf("request %s fullPath=%q first=%d", request.URL.Path, query.Variables.FullPath, query.Variables.First)
		}
		sizes = append(sizes, len(query.Variables.IIDs))
		nodes := make([]string, 0, len(query.Variables.IIDs))
		for _, iid := range query.Variables.IIDs {
			nodes = append(nodes, `{"iid":"`+iid+`","widgets":[{"type":"HIERARCHY","parent":{"iid":"1","workItemType":{"name":"Issue"},"project":{"fullPath":"acme/api"}}}]}`)
		}
		body := `{"data":{"project":{"workItems":{"pageInfo":{"hasNextPage":false},"nodes":[` + strings.Join(nodes, ",") + `]}}}}`
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
	})
	iids := make([]int, 0, 250)
	for iid := 2; iid < 252; iid++ {
		iids = append(iids, iid)
	}
	parents, counts, requests, err := collectGitLabWorkItemParents(context.Background(), gitLabWorkItemsClient(t, doer), "acme/api", iids)
	if err != nil {
		t.Fatal(err)
	}
	if requests != 3 || len(sizes) != 3 || sizes[0] != 100 || sizes[1] != 100 || sizes[2] != 50 {
		t.Fatalf("requests=%d sizes=%v, want 3 requests of 100, 100 and 50 iids", requests, sizes)
	}
	if len(parents) != 250 || counts.withParent != 250 || parents[251] != (gitLabStatedParent{Path: "acme/api", IID: "1"}) {
		t.Fatalf("parents=%d counts=%+v last=%+v", len(parents), counts, parents[251])
	}
}
