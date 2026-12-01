package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// gitLabWorkItemHierarchyChunk is the most iids one hierarchy request names:
// Project.workItems takes at most 100 iids, and first is the same bound, so
// one page holds the whole answer.
const gitLabWorkItemHierarchyChunk = 100

const gitLabWorkItemHierarchyQuery = `query($fullPath: ID!, $iids: [String!], $first: Int) {
  project(fullPath: $fullPath) {
    workItems(iids: $iids, first: $first) {
      pageInfo { hasNextPage }
      nodes {
        iid
        widgets {
          ... on WorkItemWidgetHierarchy {
            type
            parent { iid workItemType { name } project { fullPath } }
          }
        }
      }
    }
  }
}`

type gitLabHierarchyParentNode struct {
	IID          string `json:"iid"`
	WorkItemType *struct {
		Name string `json:"name"`
	} `json:"workItemType"`
	Project *struct {
		FullPath string `json:"fullPath"`
	} `json:"project"`
}

type gitLabHierarchyNode struct {
	IID     string `json:"iid"`
	Widgets []struct {
		Type   string                     `json:"type"`
		Parent *gitLabHierarchyParentNode `json:"parent"`
	} `json:"widgets"`
}

// gitLabStatedParent is a hierarchy parent as GitLab names it: the current
// full path of its project and its iid.
type gitLabStatedParent struct {
	Path string
	IID  string
}

type gitLabHierarchyCounts struct {
	withParent, epicParent, unkeyable int
	// unsupported: the server's GraphQL schema has no work-item hierarchy read.
	unsupported bool
}

// errGitLabHierarchyUnsupported is a hierarchy answer whose only errors say the
// schema lacks a field, type or argument the query names: GitLab older than
// 15.1 has no Project.workItems. The unit then writes its rows with no parent.
var errGitLabHierarchyUnsupported = errors.New("providersync: gitlab work-item hierarchy is not in the GraphQL schema")

var gitLabGraphQLSchemaErrorCodes = map[string]bool{
	"undefinedField": true, "undefinedType": true, "argumentNotAccepted": true,
}

var gitLabGraphQLSchemaErrorMessage = regexp.MustCompile(
	`^(Field '[A-Za-z]+' doesn't exist on type '[A-Za-z]+'|No such type [A-Za-z]+, so it can't be a fragment condition|Field '[A-Za-z]+' doesn't accept argument '[A-Za-z]+')$`)

// gitLabGraphQLSchemaUnsupported reports whether every GraphQL error says the
// schema lacks what the query names. Any other error keeps the unit failing.
func gitLabGraphQLSchemaUnsupported(raw json.RawMessage) bool {
	var graphQLErrors []struct {
		Message    string `json:"message"`
		Extensions struct {
			Code string `json:"code"`
		} `json:"extensions"`
	}
	if json.Unmarshal(raw, &graphQLErrors) != nil || len(graphQLErrors) == 0 {
		return false
	}
	for _, graphQLError := range graphQLErrors {
		if !gitLabGraphQLSchemaErrorCodes[graphQLError.Extensions.Code] && !gitLabGraphQLSchemaErrorMessage.MatchString(graphQLError.Message) {
			return false
		}
	}
	return true
}

// collectGitLabWorkItemParents reads the work-item hierarchy parent of every
// issue iid of one project through GraphQL, 100 iids per request, on the
// issues budget family and the rest_core dimension the GitLab files GraphQL
// read also draws from. Any failed or incomplete answer fails the unit:
// parent_id is a stated column, so a row written without its parent would
// clear it.
func collectGitLabWorkItemParents(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	projectFullPath string,
	iids []int,
) (map[int]gitLabStatedParent, gitLabHierarchyCounts, int, error) {
	parents := make(map[int]gitLabStatedParent)
	var counts gitLabHierarchyCounts
	requests := 0
	for start := 0; start < len(iids); start += gitLabWorkItemHierarchyChunk {
		chunk := iids[start:min(start+gitLabWorkItemHierarchyChunk, len(iids))]
		nodes, err := fetchGitLabWorkItemHierarchy(ctx, client, projectFullPath, chunk)
		requests++
		if errors.Is(err, errGitLabHierarchyUnsupported) {
			counts.unsupported = true
			return parents, counts, requests, nil
		}
		if err != nil {
			return nil, counts, requests, err
		}
		for iid, node := range nodes {
			parent := gitLabHierarchyParentOf(node)
			switch {
			case parent == nil:
			case parent.WorkItemType != nil && strings.EqualFold(strings.TrimSpace(parent.WorkItemType.Name), "epic"):
				// An epic parent is the issue's epic: epic_id owns it.
				counts.epicParent++
			case parent.Project == nil || strings.TrimSpace(parent.Project.FullPath) == "" || !gitLabPositiveIID(parent.IID):
				// A group-level parent has no "<path>#<iid>" key.
				counts.unkeyable++
			default:
				parents[iid] = gitLabStatedParent{Path: strings.TrimSpace(parent.Project.FullPath), IID: strings.TrimSpace(parent.IID)}
				counts.withParent++
			}
		}
	}
	return parents, counts, requests, nil
}

func gitLabHierarchyParentOf(node gitLabHierarchyNode) *gitLabHierarchyParentNode {
	for _, widget := range node.Widgets {
		if widget.Type == "HIERARCHY" {
			return widget.Parent
		}
	}
	return nil
}

func gitLabPositiveIID(value string) bool {
	iid, err := strconv.Atoi(strings.TrimSpace(value))
	return err == nil && iid > 0
}

// fetchGitLabWorkItemHierarchy answers one chunk of iids: the node of every
// requested iid, each exactly once, on one page.
func fetchGitLabWorkItemHierarchy(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	projectFullPath string,
	iids []int,
) (map[int]gitLabHierarchyNode, error) {
	names := make([]string, 0, len(iids))
	for _, iid := range iids {
		names = append(names, strconv.Itoa(iid))
	}
	body, err := json.Marshal(map[string]any{
		"query": gitLabWorkItemHierarchyQuery,
		"variables": map[string]any{
			"fullPath": projectFullPath, "iids": names, "first": gitLabWorkItemHierarchyChunk,
		},
	})
	if err != nil {
		return nil, providerfoundation.ErrNormalizationInvalid
	}
	response, err := client.DoRoute(providerfoundation.WithBudgetDimension(ctx, BudgetRESTCore), http.MethodPost, graphQLRoute, gitLabGraphQLURL(client), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if response == nil || response.Body == nil {
		return nil, providerfoundation.ErrNormalizationInvalid
	}
	defer response.Body.Close()
	payload, err := providerfoundation.ReadResponseBody(response, gitLabGraphQLResponseLimit)
	if err != nil {
		return nil, err
	}
	if len(payload) > gitLabGraphQLResponseLimit {
		return nil, providerfoundation.ResponseInvalid(response, providerfoundation.ReasonBodyTooLarge)
	}
	var envelope struct {
		Data struct {
			Project *struct {
				WorkItems *struct {
					PageInfo *struct {
						HasNextPage *bool `json:"hasNextPage"`
					} `json:"pageInfo"`
					Nodes []*gitLabHierarchyNode `json:"nodes"`
				} `json:"workItems"`
			} `json:"project"`
		} `json:"data"`
		Errors json.RawMessage `json:"errors"`
	}
	if err := providerfoundation.DecodeResponseJSON(response, payload, &envelope, providerfoundation.DecodeStrict); err != nil {
		return nil, err
	}
	trimmedErrors := bytes.TrimSpace(envelope.Errors)
	if len(trimmedErrors) > 0 && !bytes.Equal(trimmedErrors, []byte("null")) && !bytes.Equal(trimmedErrors, []byte("[]")) {
		if gitLabGraphQLSchemaUnsupported(trimmedErrors) {
			return nil, errGitLabHierarchyUnsupported
		}
		return nil, providerfoundation.ResponseGraphQL(response, providerfoundation.ErrGraphQLResponse)
	}
	project := envelope.Data.Project
	if project == nil || project.WorkItems == nil || project.WorkItems.PageInfo == nil ||
		project.WorkItems.PageInfo.HasNextPage == nil || *project.WorkItems.PageInfo.HasNextPage {
		return nil, providerfoundation.ResponseShape(response, providerfoundation.ErrGraphQLResponse)
	}
	wanted := make(map[int]bool, len(iids))
	for _, iid := range iids {
		wanted[iid] = true
	}
	nodes := make(map[int]gitLabHierarchyNode, len(iids))
	for _, node := range project.WorkItems.Nodes {
		if node == nil {
			return nil, providerfoundation.ResponseShape(response, providerfoundation.ErrGraphQLResponse)
		}
		iid, err := strconv.Atoi(node.IID)
		if _, seen := nodes[iid]; err != nil || !wanted[iid] || seen {
			return nil, providerfoundation.ResponseShape(response, providerfoundation.ErrGraphQLResponse)
		}
		nodes[iid] = *node
	}
	if len(nodes) != len(wanted) {
		return nil, providerfoundation.ResponseShape(response, providerfoundation.ErrGraphQLResponse)
	}
	return nodes, nil
}

// gitLabIssueParentKeys keys each issue's parent by the path its project's
// repository identity was minted from, as a work item id is (CHAOS-3383); a
// parent in a project with no stored identity keeps the stated path.
func (handler GitLabWorkItemsRouteHandler) gitLabIssueParentKeys(
	ctx context.Context,
	claim Claim,
	client *providerfoundation.HTTPClient,
	fullName string,
	own GitLabRepoIdentity,
	issues []gitlabIssueWorkItemPayload,
) (map[int]string, int, bool, error) {
	if len(issues) == 0 {
		return map[int]string{}, 0, false, nil
	}
	iids := make([]int, 0, len(issues))
	seen := make(map[int]bool, len(issues))
	for _, issue := range issues {
		if !seen[issue.IID] {
			seen[issue.IID] = true
			iids = append(iids, issue.IID)
		}
	}
	parents, counts, requests, err := collectGitLabWorkItemParents(budgetAccount(ctx, "issues"), client, fullName, iids)
	if err != nil {
		return nil, requests, false, err
	}
	if counts.unsupported {
		slog.Default().WarnContext(ctx, "providersync.gitlab.work_item_hierarchy_unsupported",
			"org_id", claim.OrgID, "unit_id", claim.ID, "issues", len(iids), "requests", requests)
	}
	paths := make([]string, 0, len(parents))
	for _, parent := range parents {
		paths = append(paths, parent.Path)
	}
	sort.Strings(paths)
	identityPaths, err := resolveGitLabIdentityPaths(ctx, handler.RepoIdentity, claim, fullName, own, paths)
	if err != nil {
		return nil, requests, false, err
	}
	keys := make(map[int]string, len(parents))
	for iid, parent := range parents {
		keys[iid] = identityPaths[strings.ToLower(parent.Path)] + "#" + parent.IID
	}
	slog.Default().DebugContext(ctx, "gitlab_work_items_hierarchy",
		"org_id", claim.OrgID, "unit_id", claim.ID, "issues", len(iids), "requests", requests,
		"with_parent", counts.withParent, "epic_parent", counts.epicParent, "unkeyable_parent", counts.unkeyable)
	return keys, requests, counts.unsupported, nil
}
