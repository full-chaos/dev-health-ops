package providersync

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/projectmembership"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/google/uuid"
)

// linearWorkItemsCountingDoer observes actual wire attempts, including
// transport failures and retries the wrapped HTTPClient makes internally --
// unlike a decoded-page tally, it increments once per Doer.Do call
// regardless of whether that call ever produced a usable response.
type linearWorkItemsCountingDoer struct {
	delegate providerfoundation.HTTPDoer
	attempts *int
}

func (doer linearWorkItemsCountingDoer) Do(request *http.Request) (*http.Response, error) {
	*doer.attempts++
	return doer.delegate.Do(request)
}

const (
	linearWorkItemsDefaultPerPage  = 50
	linearWorkItemsMaxPerPage      = 100
	linearWorkItemsDefaultPages    = 100
	linearWorkItemsCommentsPerPage = 50
	linearWorkItemsHistoryPerPage  = 50
	// linearNestedHardMaxPages is the per-issue (cycles: per-team), per-field
	// runaway guard for a nested connection that is paged to its own end
	// (CHAOS-8767). 50 pages is 5000 rows at 100/page (2500 at 50/page): far
	// above any real Linear issue, low enough to stop a cursor that never
	// ends. Past it the unit fails loudly naming the issue and field; nothing
	// is truncated.
	linearNestedHardMaxPages = 50
)

// linearWorkItemsQuery deliberately follows the fields selected by
// LinearClient. The provider boundary owns the raw GraphQL response; the
// normalizer below owns the semantic row and transition contract.
const linearWorkItemsQuery = `
query LinearWorkItems($first: Int!, $after: String, $filter: IssueFilter) {
  issues(first: $first, after: $after, filter: $filter, orderBy: updatedAt) {
    nodes {
      id identifier title description priority estimate createdAt updatedAt startedAt completedAt canceledAt dueDate url archivedAt
      state { name type }
      assignee { name email }
      creator { name email }
      labels(first: 50) { nodes { id name } pageInfo { hasNextPage endCursor } }
      parent { identifier }
      project { id name }
      cycle { id number name }
      team { id key name }
      history(first: 50) {
        nodes {
          id
          createdAt
          fromState { name type }
          toState { name type }
          relationChanges { identifier type }
          fromProjectId
          toProjectId
          actor { name email }
        }
        pageInfo { hasNextPage endCursor }
      }
      comments(first: 50) {
        nodes {
          id
          body
          createdAt
          user { name email }
        }
        pageInfo { hasNextPage endCursor }
      }
      attachments(first: 50) {
        nodes { id url sourceType }
        pageInfo { hasNextPage endCursor }
      }
      relations(first: 50) {
        nodes {
          id
          type
          createdAt
          issue { identifier }
          relatedIssue { identifier }
        }
        pageInfo { hasNextPage endCursor }
      }
      inverseRelations(first: 50) {
        nodes {
          id
          type
          createdAt
          issue { identifier }
          relatedIssue { identifier }
        }
        pageInfo { hasNextPage endCursor }
      }
    }
    pageInfo { hasNextPage endCursor }
  }
}`

const linearWorkItemsTeamQuery = `
query LinearWorkItemsTeam($first: Int!, $after: String, $filter: TeamFilter) {
  teams(first: $first, after: $after, filter: $filter) {
    nodes { id key name }
    pageInfo { hasNextPage endCursor }
  }
}`

const linearWorkItemsCyclesQuery = `
query LinearWorkItemsCycles($first: Int!, $after: String, $filter: CycleFilter) {
  cycles(first: $first, after: $after, filter: $filter) {
    nodes {
      id number name startsAt endsAt completedAt progress
      team { id key name }
    }
    pageInfo { hasNextPage endCursor }
  }
}`

const linearWorkItemsLabelsQuery = `
query LinearWorkItemsLabels($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    labels(first: $first, after: $after) {
      nodes { id name }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

const linearWorkItemsAttachmentsQuery = `
query LinearWorkItemsAttachments($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    attachments(first: $first, after: $after) {
      nodes { id url sourceType }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

const linearWorkItemsRelationsQuery = `
query LinearWorkItemsRelations($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    relations(first: $first, after: $after) {
      nodes { id type createdAt issue { identifier } relatedIssue { identifier } }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

const linearWorkItemsCommentsQuery = `
query LinearWorkItemsComments($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    comments(first: $first, after: $after) {
      nodes {
        id
        body
        createdAt
        user { name email }
      }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

const linearWorkItemsHistoryQuery = `
query LinearWorkItemsHistory($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    history(first: $first, after: $after) {
      nodes {
        id
        createdAt
        fromState { name type }
        toState { name type }
        relationChanges { identifier type }
        fromProjectId
        toProjectId
        actor { name email }
      }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

const linearWorkItemsInverseRelationsQuery = `
query LinearWorkItemsInverseRelations($first: Int!, $after: String, $issueId: String!) {
  issue(id: $issueId) {
    inverseRelations(first: $first, after: $after) {
      nodes { id type createdAt issue { identifier } relatedIssue { identifier } }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

func (payload *linearWorkItemPayload) UnmarshalJSON(raw []byte) error {
	type plain linearWorkItemPayload
	if err := json.Unmarshal(raw, (*plain)(payload)); err != nil {
		return err
	}
	payload.DescriptionStated = jsonKeyPresent(raw, "description")
	return nil
}

type linearWorkItemPayload struct {
	ID                string                   `json:"id"`
	Identifier        string                   `json:"identifier"`
	Title             string                   `json:"title"`
	Description       *string                  `json:"description"`
	DescriptionStated bool                     `json:"-"`
	Priority          *int                     `json:"priority"`
	Estimate          *float64                 `json:"estimate"`
	CreatedAt         string                   `json:"createdAt"`
	UpdatedAt         string                   `json:"updatedAt"`
	StartedAt         *string                  `json:"startedAt"`
	CompletedAt       *string                  `json:"completedAt"`
	CanceledAt        *string                  `json:"canceledAt"`
	DueDate           *string                  `json:"dueDate"`
	URL               *string                  `json:"url"`
	ArchivedAt        *string                  `json:"archivedAt"`
	State             *linearStatePayload      `json:"state"`
	Assignee          *linearIdentityPayload   `json:"assignee"`
	Creator           *linearIdentityPayload   `json:"creator"`
	Labels            linearLabelsPayload      `json:"labels"`
	Parent            *linearParentPayload     `json:"parent"`
	Project           *linearProjectPayload    `json:"project"`
	Cycle             *linearCyclePayload      `json:"cycle"`
	Team              *linearTeamPayload       `json:"team"`
	History           linearHistoryPayload     `json:"history"`
	Comments          linearCommentsPayload    `json:"comments"`
	Attachments       linearAttachmentsPayload `json:"attachments"`
	Relations         linearRelationsPayload   `json:"relations"`
	InverseRelations  linearRelationsPayload   `json:"inverseRelations"`
}

type linearStatePayload struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type linearIdentityPayload struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

type linearLabelPayload struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type linearLabelsPayload struct {
	Nodes    []linearLabelPayload  `json:"nodes"`
	PageInfo linearPageInfoPayload `json:"pageInfo"`
}

type linearParentPayload struct {
	Identifier string `json:"identifier"`
}

type linearProjectPayload struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type linearCyclePayload struct {
	ID          string             `json:"id"`
	Number      *int               `json:"number"`
	Name        string             `json:"name"`
	StartsAt    *string            `json:"startsAt"`
	EndsAt      *string            `json:"endsAt"`
	CompletedAt *string            `json:"completedAt"`
	Progress    *float64           `json:"progress"`
	Team        *linearTeamPayload `json:"team"`
}

type linearTeamPayload struct {
	ID   string `json:"id"`
	Key  string `json:"key"`
	Name string `json:"name"`
}

type linearTeamsPayload struct {
	Nodes    []linearTeamPayload   `json:"nodes"`
	PageInfo linearPageInfoPayload `json:"pageInfo"`
}

type linearCyclesPayload struct {
	Nodes    []linearCyclePayload  `json:"nodes"`
	PageInfo linearPageInfoPayload `json:"pageInfo"`
}

type linearHistoryPayload struct {
	Nodes    []linearHistoryEntry  `json:"nodes"`
	PageInfo linearPageInfoPayload `json:"pageInfo"`
}

type linearPageInfoPayload struct {
	HasNextPage bool   `json:"hasNextPage"`
	EndCursor   string `json:"endCursor"`
}

type linearCommentPayload struct {
	ID        string                 `json:"id"`
	Body      string                 `json:"body"`
	CreatedAt string                 `json:"createdAt"`
	User      *linearIdentityPayload `json:"user"`
}

type linearCommentsPayload struct {
	Nodes    []linearCommentPayload `json:"nodes"`
	PageInfo linearPageInfoPayload  `json:"pageInfo"`
}

type linearAttachmentPayload struct {
	ID         string `json:"id"`
	URL        string `json:"url"`
	SourceType string `json:"sourceType"`
}

type linearAttachmentsPayload struct {
	Nodes    []linearAttachmentPayload `json:"nodes"`
	PageInfo linearPageInfoPayload     `json:"pageInfo"`
}

type linearRelationIssuePayload struct {
	Identifier string `json:"identifier"`
}

type linearRelationPayload struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	// CreatedAt is when the relation was made at linear: the relation's
	// start (CHAOS-8578).
	CreatedAt    *string                     `json:"createdAt"`
	Issue        *linearRelationIssuePayload `json:"issue"`
	RelatedIssue *linearRelationIssuePayload `json:"relatedIssue"`
}

type linearRelationsPayload struct {
	Nodes    []linearRelationPayload `json:"nodes"`
	PageInfo linearPageInfoPayload   `json:"pageInfo"`
}

type linearRelationChangePayload struct {
	Identifier string `json:"identifier"`
	Type       string `json:"type"`
}

type linearHistoryEntry struct {
	ID              string                        `json:"id"`
	CreatedAt       string                        `json:"createdAt"`
	FromState       *linearStatePayload           `json:"fromState"`
	ToState         *linearStatePayload           `json:"toState"`
	RelationChanges []linearRelationChangePayload `json:"relationChanges"`
	FromProjectID   *string                       `json:"fromProjectId"`
	ToProjectID     *string                       `json:"toProjectId"`
	Actor           *linearIdentityPayload        `json:"actor"`
}

// linearWorkItemRow is the complete normalized WorkItem field set plus the
// unit-owned persistence stamp. The latter two fields are intentionally
// excluded by the generic Python oracle because Python's normalizer does not
// own tenant stamping or retry-stable last_synced values.
type linearWorkItemRow struct {
	WorkItemID    string     `json:"work_item_id"`
	Provider      string     `json:"provider"`
	Title         string     `json:"title"`
	Type          string     `json:"type"`
	Status        string     `json:"status"`
	StatusRaw     *string    `json:"status_raw"`
	Description   *string    `json:"description"`
	RepoID        *string    `json:"repo_id"`
	NativeTeamKey *string    `json:"native_team_key"`
	ProjectKey    *string    `json:"project_key"`
	ProjectID     *string    `json:"project_id"`
	ProjectName   *string    `json:"project_name"`
	Assignees     []string   `json:"assignees"`
	Reporter      *string    `json:"reporter"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
	StartedAt     *time.Time `json:"started_at"`
	CompletedAt   *time.Time `json:"completed_at"`
	ClosedAt      *time.Time `json:"closed_at"`
	Labels        []string   `json:"labels"`
	StoryPoints   *float64   `json:"story_points"`
	SprintID      *string    `json:"sprint_id"`
	SprintName    *string    `json:"sprint_name"`
	ParentID      *string    `json:"parent_id"`
	EpicID        *string    `json:"epic_id"`
	URL           *string    `json:"url"`
	PriorityRaw   *string    `json:"priority_raw"`
	ServiceClass  *string    `json:"service_class"`
	DueAt         *time.Time `json:"due_at"`
	// DueAtAbsent marks a row decoded from an effect that has no due_at key
	// (a prepared snapshot written before the key was projected).
	DueAtAbsent bool      `json:"-"`
	OrgID       string    `json:"org_id"`
	LastSynced  time.Time `json:"last_synced"`
}

type linearWorkItemTransitionRow struct {
	// BoardSlot is the shared sink-read key of work_item_transitions (githubWorkItemTransitionRow.BoardSlot). Linear has
	// no board events: it is always 0 here, and the Linear sink ranks every row by content.
	BoardSlot     int       `json:"board_slot,omitempty"`
	WorkItemID    string    `json:"work_item_id"`
	Provider      string    `json:"provider"`
	OccurredAt    time.Time `json:"occurred_at"`
	FromStatusRaw *string   `json:"from_status_raw"`
	ToStatusRaw   *string   `json:"to_status_raw"`
	FromStatus    string    `json:"from_status"`
	ToStatus      string    `json:"to_status"`
	Actor         *string   `json:"actor"`
	OrgID         string    `json:"org_id"`
	LastSynced    time.Time `json:"last_synced"`
}

// These rows reuse the provider-neutral direct sink contracts already proven
// against the ClickHouse schema. Linear owns collection/normalization; the
// direct adapters own the exact Python sink projection.
type linearWorkItemDependencyRow = githubWorkItemDependencyRow
type linearWorkItemReopenRow = githubWorkItemReopenRow
type linearWorkItemInteractionRow = githubWorkItemInteractionRow
type linearSprintRow = githubSprintRow

type linearWorkItemRows struct {
	WorkItems          []linearWorkItemRow
	StatusTransitions  []linearWorkItemTransitionRow
	Dependencies       []linearWorkItemDependencyRow
	ReopenEvents       []linearWorkItemReopenRow
	Interactions       []linearWorkItemInteractionRow
	Sprints            []linearSprintRow
	ProjectMemberships []projectmembership.Row
	Projects           []projectmembership.CatalogRow
	// MembershipCreation counts the CHAOS-7361 creation-time ADD decisions.
	MembershipCreation membershipCreationStats
}

// LinearWorkItemsRouteHandler is the canonical work-items vertical slice, and
// it is WIRED -- reached as a FIELD, not by direct assignment, which is why a
// grep for `routeHandler = .*LinearWorkItemsRouteHandler` finds nothing and
// appears to confirm the superseded comment below.
//
// WIRING: internal/workerservice/provider_sync.go's
// `provider == "linear" && dataset == "work-items"` case constructs
// LinearWorkItemFamilyRouteHandler and passes this type as its `Direct` field
// (linear_work_items_composition.go:28-31 declares
// `Direct LinearWorkItemsRouteHandler`). That field is not inert: the family
// handler's own Collect reads Direct.FetchComments / FetchHistory / FetchCycles
// and refuses the claim when any is unset, so this type is on the production
// collect path.
//
// WIRED IS NOT EXECUTING, and this comment claims only the former. Planning
// admits a canonical work-items unit only when the descriptor satisfies
// RouteReady AND Plannable AND ExecutedProofSatisfied. The canonical
// work-items claim carries the one work-item family executed-proof waiver
// (workItemFamilyExecutedProofWaiver, ruling D7011), so an
// attempted-but-unproven ledger row no longer vetoes it the way it vetoed
// github/work-items for two months under CHAOS-4060/CHAOS-4731.
//
// SUPERSEDED: "It is intentionally not registered or activated here; the
// SUPERSEDED: family planner and route gate remain separate work."
//
// Kept visible as a correction rather than deleted (CHAOS-4848).
type LinearWorkItemsRouteHandler struct {
	PerPage       int
	MaxPages      int
	FetchComments *bool
	FetchHistory  *bool
	FetchCycles   *bool
	// GlobalDiscovery forces Python's repo=None mode for every claim. The claim
	// still carries a non-empty source identity for lease/watermark fencing,
	// but the route discovers every Linear team and applies the same bounded
	// issue crawl to each team. Production leaves it false: only the org-wide
	// placeholder source (linearOrgWidePlaceholder) discovers every team, and
	// every other source crawls its own team, so N sources write each row once.
	// It is provider-local and intentionally not a registry switch.
	GlobalDiscovery bool
	// ReferenceTeams and ReferenceSprints model the reference dimensions that
	// Python receives through IngestionContext.  They are deliberately inputs
	// to this provider-owned route only; no registry, planner, or sink wiring is
	// implied by their presence here.
	ReferenceTeams   []LinearReferenceTeam
	ReferenceSprints []linearSprintRow
}

// LinearReferenceTeam is the small reference projection used to resolve a
// team-scoped Linear unit before the issue crawl.  The Python resolver accepts
// id, name, native_team_key, and project_keys as candidates, and treats a
// blank provider as provider-agnostic; the native resolver below preserves
// those semantics exactly.
type LinearReferenceTeam struct {
	// OrgID is populated by the reference catalog.  Existing callers that pass
	// a provider-only cache may leave it blank; the legacy resolver below keeps
	// that behavior, while tenant-aware catalog resolution requires an exact
	// match through linearReferenceTeamPayloadForOrg.
	OrgID         string
	Provider      string
	ID            string
	Name          string
	NativeTeamKey string
	ProjectKeys   []string
}

func linearWorkItemsFlag(value *bool) bool {
	return value == nil || *value
}

func linearConnectionCursor(pageInfo linearPageInfoPayload) (string, error) {
	if !pageInfo.HasNextPage {
		return "", nil
	}
	cursor := strings.TrimSpace(pageInfo.EndCursor)
	if cursor == "" {
		return "", providerfoundation.ErrPaginationInvalid
	}
	return cursor, nil
}

// appendLinearUniqueByID appends the rows of extra whose id is not already
// present. Identity is the provider's own id, never a digest of the selected
// fields: two distinct rows may carry identical fields (CHAOS-8770). A row
// without an id cannot be identified, so it is always kept.
func appendLinearUniqueByID[T any](id func(T) string, existing []T, extra ...[]T) []T {
	seen := make(map[string]struct{}, len(existing))
	for _, value := range existing {
		if key := id(value); key != "" {
			seen[key] = struct{}{}
		}
	}
	for _, values := range extra {
		for _, value := range values {
			if key := id(value); key != "" {
				if _, duplicate := seen[key]; duplicate {
					continue
				}
				seen[key] = struct{}{}
			}
			existing = append(existing, value)
		}
	}
	return existing
}

func linearLabelID(row linearLabelPayload) string           { return row.ID }
func linearAttachmentID(row linearAttachmentPayload) string { return row.ID }
func linearHistoryID(row linearHistoryEntry) string         { return row.ID }
func linearCommentID(row linearCommentPayload) string       { return row.ID }
func linearRelationID(row linearRelationPayload) string     { return row.ID }

// linearNestedBudget is the page budget of one nested connection. A follow-up
// that starts after a cursor continues a connection whose first page was
// embedded in the issue query: that page counts against the hard bound too, so
// the connection holds linearNestedHardMaxPages pages in total, not one more.
func linearNestedBudget(after string) (maxPages, embeddedPages int) {
	if strings.TrimSpace(after) != "" {
		return linearNestedHardMaxPages - 1, 1
	}
	return linearNestedHardMaxPages, 0
}

func linearNestedPageLimit() int { return linearNestedHardMaxPages }

// linearNestedBoundExceeded reports a nested connection that still had a next
// page after the hard bound. It names the owner and field, logs at ERROR, and
// wraps ErrPaginationCapExceeded so the unit fails permanently and loudly.
func linearNestedBoundExceeded(owner, field string, pages, items int) error {
	slog.Error("providersync.linear.nested_connection_bound_exceeded",
		"owner", logging.ProviderText(owner), "field", field, "pages", pages, "items", items,
		"max_pages", linearNestedHardMaxPages)
	return fmt.Errorf(
		"%w: linear %s of %s still had a next page after %d pages (%d items, max %d pages)",
		ErrPaginationCapExceeded, field, owner, pages, items, linearNestedHardMaxPages,
	)
}

func linearReferenceTeamPayload(
	rows []LinearReferenceTeam,
	teamKey string,
) (linearTeamPayload, bool) {
	teamKey = strings.TrimSpace(teamKey)
	if teamKey == "" {
		return linearTeamPayload{}, false
	}
	for _, row := range rows {
		provider := strings.TrimSpace(row.Provider)
		if provider != "" && provider != "linear" {
			continue
		}
		id := strings.TrimSpace(row.ID)
		name := strings.TrimSpace(row.Name)
		nativeKey := strings.TrimSpace(row.NativeTeamKey)
		candidates := map[string]struct{}{}
		for _, candidate := range append([]string{id, name, nativeKey}, row.ProjectKeys...) {
			if candidate = strings.TrimSpace(candidate); candidate != "" {
				candidates[candidate] = struct{}{}
			}
		}
		if _, ok := candidates[teamKey]; !ok {
			continue
		}
		if id == "" {
			id = teamKey
		}
		if nativeKey == "" {
			nativeKey = teamKey
		}
		if name == "" {
			name = teamKey
		}
		return linearTeamPayload{ID: id, Key: nativeKey, Name: name}, true
	}
	return linearTeamPayload{}, false
}

func (handler LinearWorkItemsRouteHandler) resolveLinearTeam(
	ctx context.Context,
	claim Claim,
	client *providerfoundation.HTTPClient,
	teamKey string,
) (linearTeamPayload, int, error) {
	tenantScoped := false
	for _, reference := range handler.ReferenceTeams {
		if strings.TrimSpace(reference.OrgID) != "" {
			tenantScoped = true
			break
		}
	}
	if tenantScoped {
		if team, ok := linearReferenceTeamPayloadForOrg(handler.ReferenceTeams, claim.OrgID, teamKey); ok {
			return team, 0, nil
		}
	} else if team, ok := linearReferenceTeamPayload(handler.ReferenceTeams, teamKey); ok {
		return team, 0, nil
	}
	return collectLinearTeam(budgetAccount(ctx, "teams"), client, teamKey)
}

func linearReferenceTeamPayloads(rows []LinearReferenceTeam) []linearTeamPayload {
	teams := make([]linearTeamPayload, 0, len(rows))
	seen := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		provider := strings.TrimSpace(row.Provider)
		if provider != "" && provider != "linear" {
			continue
		}
		id := strings.TrimSpace(row.ID)
		key := strings.TrimSpace(row.NativeTeamKey)
		name := strings.TrimSpace(row.Name)
		if key == "" {
			for _, candidate := range row.ProjectKeys {
				if candidate = strings.TrimSpace(candidate); candidate != "" {
					key = candidate
					break
				}
			}
		}
		if key == "" {
			continue
		}
		if id == "" {
			id = key
		}
		if name == "" {
			name = key
		}
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		teams = append(teams, linearTeamPayload{ID: id, Key: key, Name: name})
	}
	return teams
}

func collectLinearTeams(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	maxPages int,
) ([]linearTeamPayload, int, error) {
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          linearWorkItemsTeamQuery,
			Variables:      map[string]any{},
			ConnectionPath: []string{"teams"},
			PerPage:        linearWorkItemsMaxPerPage,
			MaxPages:       maxPages,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, page.Pages, ErrPaginationCapExceeded
	}
	teams := make([]linearTeamPayload, 0, len(page.Items))
	seen := make(map[string]struct{}, len(page.Items))
	for _, raw := range page.Items {
		team, err := decodeLinearTeamItem(raw)
		if err != nil {
			return nil, page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		if strings.TrimSpace(team.ID) == "" || strings.TrimSpace(team.Key) == "" {
			return nil, page.Pages, providerfoundation.ErrNormalizationInvalid
		}
		if _, duplicate := seen[team.Key]; duplicate {
			continue
		}
		seen[team.Key] = struct{}{}
		teams = append(teams, team)
	}
	return teams, page.Pages, nil
}

func linearReferenceSprints(
	claim Claim,
	rows []linearSprintRow,
) ([]linearSprintRow, error) {
	result := make([]linearSprintRow, 0, len(rows))
	for _, row := range rows {
		if row.Provider != "linear" || row.OrgID != claim.OrgID || row.NativeTeamKey == nil ||
			*row.NativeTeamKey != claim.SourceExternalID {
			continue
		}
		if err := validateLinearSprint(row, claim); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, nil
}

func collectLinearTeam(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	teamKey string,
) (linearTeamPayload, int, error) {
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query: linearWorkItemsTeamQuery,
			Variables: map[string]any{
				"filter": map[string]any{"key": map[string]any{"eq": teamKey}},
			},
			ConnectionPath: []string{"teams"}, PerPage: 2, MaxPages: 1,
		},
	)
	if err != nil {
		return linearTeamPayload{}, 0, err
	}
	if page.PageBudgetExhausted {
		return linearTeamPayload{}, page.Pages, ErrPaginationCapExceeded
	}
	for _, raw := range page.Items {
		team, err := decodeLinearTeamItem(raw)
		if err != nil {
			return linearTeamPayload{}, page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		if team.Key == teamKey || team.Name == teamKey {
			return team, page.Pages, nil
		}
	}
	return linearTeamPayload{}, page.Pages, providerfoundation.ErrNormalizationInvalid
}

func collectLinearCycles(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	teamID string,
) ([]linearCyclePayload, int, error) {
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query: linearWorkItemsCyclesQuery,
			Variables: map[string]any{
				"filter": map[string]any{"team": map[string]any{
					"id": map[string]any{"eq": teamID},
				}},
			},
			ConnectionPath: []string{"cycles"}, PerPage: 100, MaxPages: linearNestedPageLimit(),
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, page.Pages, linearNestedBoundExceeded("team "+teamID, "cycles", page.Pages, len(page.Items))
	}
	cycles := make([]linearCyclePayload, 0, len(page.Items))
	for _, raw := range page.Items {
		cycle, err := decodeLinearCycleItem(raw)
		if err != nil {
			return nil, page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		cycles = append(cycles, cycle)
	}
	return cycles, page.Pages, nil
}

func collectLinearIssueLabels(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	issueID string,
	after string,
	embeddedItems int,
) ([]linearLabelPayload, int, error) {
	maxPages, embeddedPages := linearNestedBudget(after)
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          linearWorkItemsLabelsQuery,
			Variables:      map[string]any{"issueId": issueID},
			ConnectionPath: []string{"issue", "labels"},
			PerPage:        50,
			MaxPages:       maxPages,
			InitialCursor:  after,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, embeddedPages + page.Pages, linearNestedBoundExceeded("issue "+issueID, "labels", embeddedPages+page.Pages, len(page.Items)+embeddedItems)
	}
	items := make([]linearLabelPayload, 0, len(page.Items)+embeddedItems)
	for _, raw := range page.Items {
		item, err := decodeLinearLabelItem(raw)
		if err != nil {
			return nil, embeddedPages + page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		items = append(items, item)
	}
	return items, embeddedPages + page.Pages, nil
}

func collectLinearIssueAttachments(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	issueID string,
	after string,
	embeddedItems int,
) ([]linearAttachmentPayload, int, error) {
	maxPages, embeddedPages := linearNestedBudget(after)
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          linearWorkItemsAttachmentsQuery,
			Variables:      map[string]any{"issueId": issueID},
			ConnectionPath: []string{"issue", "attachments"},
			PerPage:        100, MaxPages: maxPages,
			InitialCursor: after,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, embeddedPages + page.Pages, linearNestedBoundExceeded("issue "+issueID, "attachments", embeddedPages+page.Pages, len(page.Items)+embeddedItems)
	}
	items := make([]linearAttachmentPayload, 0, len(page.Items)+embeddedItems)
	for _, raw := range page.Items {
		item, err := decodeLinearAttachmentItem(raw)
		if err != nil {
			return nil, embeddedPages + page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		items = append(items, item)
	}
	return items, embeddedPages + page.Pages, nil
}

func collectLinearIssueHistory(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	issueID string,
	after string,
	embeddedItems int,
) ([]linearHistoryEntry, int, error) {
	maxPages, embeddedPages := linearNestedBudget(after)
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          linearWorkItemsHistoryQuery,
			Variables:      map[string]any{"issueId": issueID},
			ConnectionPath: []string{"issue", "history"},
			PerPage:        linearWorkItemsHistoryPerPage,
			MaxPages:       maxPages,
			InitialCursor:  after,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, embeddedPages + page.Pages, linearNestedBoundExceeded("issue "+issueID, "history", embeddedPages+page.Pages, len(page.Items)+embeddedItems)
	}
	items := make([]linearHistoryEntry, 0, len(page.Items)+embeddedItems)
	for _, raw := range page.Items {
		item, err := decodeLinearHistoryItem(raw)
		if err != nil {
			return nil, embeddedPages + page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		items = append(items, item)
	}
	return items, embeddedPages + page.Pages, nil
}

func collectLinearIssueComments(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	issueID string,
	after string,
	embeddedItems int,
) ([]linearCommentPayload, int, error) {
	maxPages, embeddedPages := linearNestedBudget(after)
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          linearWorkItemsCommentsQuery,
			Variables:      map[string]any{"issueId": issueID},
			ConnectionPath: []string{"issue", "comments"},
			PerPage:        linearWorkItemsCommentsPerPage,
			MaxPages:       maxPages,
			InitialCursor:  after,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, embeddedPages + page.Pages, linearNestedBoundExceeded("issue "+issueID, "comments", embeddedPages+page.Pages, len(page.Items)+embeddedItems)
	}
	comments := make([]linearCommentPayload, 0, len(page.Items)+embeddedItems)
	for _, raw := range page.Items {
		comment, err := decodeLinearCommentItem(raw)
		if err != nil {
			return nil, embeddedPages + page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		comments = append(comments, comment)
	}
	return comments, embeddedPages + page.Pages, nil
}

func collectLinearIssueRelations(
	ctx context.Context,
	client *providerfoundation.HTTPClient,
	issueID string,
	inverse bool,
	after string,
	embeddedItems int,
) ([]linearRelationPayload, int, error) {
	query := linearWorkItemsRelationsQuery
	connection := "relations"
	if inverse {
		query = linearWorkItemsInverseRelationsQuery
		connection = "inverseRelations"
	}
	maxPages, embeddedPages := linearNestedBudget(after)
	page, err := providerfoundation.CollectLinearGraphQLPages(
		ctx, client, providerfoundation.LinearPageOptions{
			Query:          query,
			Variables:      map[string]any{"issueId": issueID},
			ConnectionPath: []string{"issue", connection},
			PerPage:        100, MaxPages: maxPages,
			InitialCursor: after,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	if page.PageBudgetExhausted {
		return nil, embeddedPages + page.Pages, linearNestedBoundExceeded("issue "+issueID, connection, embeddedPages+page.Pages, len(page.Items)+embeddedItems)
	}
	items := make([]linearRelationPayload, 0, len(page.Items)+embeddedItems)
	for _, raw := range page.Items {
		item, err := decodeLinearRelationItem(raw)
		if err != nil {
			return nil, embeddedPages + page.Pages, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, err)
		}
		items = append(items, item)
	}
	return items, embeddedPages + page.Pages, nil
}

func normalizeLinearSprint(
	claim Claim,
	cycle linearCyclePayload,
	normalizedAt time.Time,
) (linearSprintRow, error) {
	if strings.TrimSpace(cycle.ID) == "" {
		return linearSprintRow{}, providerfoundation.ErrNormalizationInvalid
	}
	name := strings.TrimSpace(cycle.Name)
	if name == "" && cycle.Number != nil {
		name = "Cycle " + strconv.Itoa(*cycle.Number)
	}
	if name == "" {
		return linearSprintRow{}, providerfoundation.ErrNormalizationInvalid
	}
	state := "future"
	if cycle.CompletedAt != nil && parseLinearTimePtr(cycle.CompletedAt) != nil {
		state = "closed"
	} else if cycle.Progress != nil && *cycle.Progress > 0 {
		state = "active"
	}
	nativeTeamKey := claim.SourceExternalID
	row := linearSprintRow{
		Provider: "linear", SprintID: "linear:cycle:" + cycle.ID,
		Name: nullableLinearString(name), State: nullableLinearString(state),
		StartedAt: parseLinearTimePtr(cycle.StartsAt), EndedAt: parseLinearTimePtr(cycle.EndsAt),
		CompletedAt: parseLinearTimePtr(cycle.CompletedAt), NativeTeamKey: nullableLinearString(nativeTeamKey),
		LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID,
	}
	if err := validateLinearSprint(row, claim); err != nil {
		return linearSprintRow{}, err
	}
	return row, nil
}

func validateLinearSprint(row linearSprintRow, claim Claim) error {
	if row.Provider != "linear" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.SprintID == "" || row.Name == nil || row.State == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func linearTrustedSCMHosts() map[string]struct{} {
	hosts, _ := linearTrustedSCMHostsAndRoots()
	return hosts
}

func linearTrustedSCMHostsAndRoots() (map[string]struct{}, map[string][][]string) {
	return parseTrustedSCMHostEntries(os.Getenv("LINEAR_TRUSTED_SCM_HOSTS"),
		"github.com", "www.github.com", "gitlab.com", "www.gitlab.com")
}

func linearAttachmentWorkItemID(attachment linearAttachmentPayload) string {
	source, _ := linearAttachmentSource(attachment)
	return source
}

// linearAttachmentSource is linearAttachmentWorkItemID that also reports a GitLab merge-request URL whose project path or
// number fails parseGitLabReference (rejected): not written, not counted as synced.
func linearAttachmentSource(attachment linearAttachmentPayload) (source string, rejected bool) {
	sourceType := strings.ToLower(attachment.SourceType)
	if !strings.Contains(sourceType, "github") && !strings.Contains(sourceType, "gitlab") {
		return "", false
	}
	parsed, err := url.Parse(attachment.URL)
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return "", false
	}
	// Python's `_trusted_scm_hosts` compares urlsplit(...).netloc exactly.  Use
	// URL.Host (including an explicit port) and reject userinfo so a URL that
	// merely has a trusted hostname does not widen the Python allowlist.
	hosts, roots := linearTrustedSCMHostsAndRoots()
	if _, ok := hosts[strings.ToLower(parsed.Host)]; !ok {
		return "", false
	}
	all := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	parts, ok := stripSCMURLRoot(roots, parsed.Host, all)
	if !ok {
		return "", scmURLNamesChangeRequest(all)
	}
	if strings.Contains(sourceType, "github") && len(parts) >= 4 &&
		parts[len(parts)-2] == "pull" {
		return "ghpr:" + strings.Join(parts[:len(parts)-2], "/") + "#" + parts[len(parts)-1], false
	}
	if strings.Contains(sourceType, "gitlab") && len(parts) >= 4 &&
		parts[len(parts)-2] == "merge_requests" && parts[len(parts)-3] == "-" {
		return gitlabMergeRequestSourceID(strings.Join(parts[:len(parts)-3], "/"), parts[len(parts)-1])
	}
	return "", false
}

func normalizeLinearDependencies(
	claim Claim,
	payload linearWorkItemPayload,
	workItemID string,
	normalizedAt time.Time,
) []linearWorkItemDependencyRow {
	rows := make([]linearWorkItemDependencyRow, 0)
	seen := make(map[string]struct{})
	appendRow := func(source, target, relationType, relationRaw string, startedAt *time.Time, writer *string) {
		if source == "" || target == "" || relationType == "" {
			return
		}
		key := source + "\x00" + relationType + "\x00" + target
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		rows = append(rows, linearWorkItemDependencyRow{
			SourceWorkItemID: source, TargetWorkItemID: target,
			RelationshipType: relationType, RelationshipTypeRaw: relationRaw,
			RelationshipSemanticsVersion: "canonical-blocks.v2",
			LastSynced:                   normalizedAt.UTC(), OrgID: claim.OrgID,
			RelationStartedAt: startedAt, RelationWriter: writer,
		})
	}
	for _, attachment := range payload.Attachments.Nodes {
		source, rejected := linearAttachmentSource(attachment)
		if rejected {
			slog.Warn("providersync.linear.attachment_gitlab_reference_rejected", "org_id", claim.OrgID, "issue", logging.ProviderText(workItemID))
			continue
		}
		if source != "" {
			// The attachment is on the Linear issue (the target): only its sync reads it, never the PR's.
			attachmentWriter := workitemmetrics.RelationWriterTarget
			appendRow(source, workItemID, "relates_to", "linear_attachment", nil, &attachmentWriter)
		}
	}
	for _, relations := range []linearRelationsPayload{payload.Relations, payload.InverseRelations} {
		for _, relation := range relations.Nodes {
			if relation.Issue == nil || relation.RelatedIssue == nil {
				continue
			}
			source := "linear:" + relation.Issue.Identifier
			target := "linear:" + relation.RelatedIssue.Identifier
			relationType := strings.ToLower(strings.TrimSpace(relation.Type))
			switch relationType {
			case "blocked_by", "is_blocked_by", "blocked":
				source, target, relationType = target, source, "blocks"
			case "blocks", "blocking":
				relationType = "blocks"
			case "duplicate", "duplicates":
				relationType = "duplicates"
			case "related", "relates", "relates_to":
				relationType = "relates_to"
			default:
				continue
			}
			// The provider's own time of the link (CHAOS-8578).
			appendRow(source, target, relationType, "linear_relation:"+strings.ToLower(strings.TrimSpace(relation.Type)), parseLinearTimePtr(relation.CreatedAt), nil)
		}
	}
	return rows
}

func normalizeLinearReopens(
	claim Claim,
	workItemID string,
	history []linearHistoryEntry,
	normalizedAt time.Time,
) []linearWorkItemReopenRow {
	rows := make([]linearWorkItemReopenRow, 0)
	for _, entry := range history {
		if entry.FromState == nil || entry.ToState == nil {
			continue
		}
		fromType := strings.ToLower(strings.TrimSpace(entry.FromState.Type))
		toType := strings.ToLower(strings.TrimSpace(entry.ToState.Type))
		if (fromType != "completed" && fromType != "canceled" && fromType != "cancelled" && fromType != "duplicate") ||
			(toType != "triage" && toType != "backlog" && toType != "unstarted" && toType != "started") {
			continue
		}
		occurred := parseLinearTime(entry.CreatedAt)
		if occurred == nil {
			fallback := normalizedAt.UTC()
			occurred = &fallback
		}
		var actor *string
		if entry.Actor != nil {
			identity := linearIdentity(*entry.Actor)
			if identity != "unknown" {
				actor = &identity
			}
		}
		rows = append(rows, linearWorkItemReopenRow{
			WorkItemID: workItemID, OccurredAt: occurred.UTC(),
			FromStatus: linearStatus(fromType), ToStatus: linearStatus(toType),
			FromStatusRaw: nullableLinearString(entry.FromState.Name),
			ToStatusRaw:   nullableLinearString(entry.ToState.Name), Actor: actor,
			LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID,
		})
	}
	return rows
}

func normalizeLinearInteractions(
	claim Claim,
	workItemID string,
	comments []linearCommentPayload,
	normalizedAt time.Time,
) []linearWorkItemInteractionRow {
	rows := make([]linearWorkItemInteractionRow, 0, len(comments))
	for _, comment := range comments {
		if comment.Body == "" {
			continue
		}
		id := interactionIDFrom(comment.ID)
		if id == "" {
			skipInteractionWithoutID("linear", claim.OrgID, workItemID)
			continue
		}
		occurred := parseLinearTime(comment.CreatedAt)
		if occurred == nil {
			fallback := normalizedAt.UTC()
			occurred = &fallback
		}
		var actor *string
		if comment.User != nil {
			identity := linearIdentity(*comment.User)
			if identity != "unknown" {
				actor = &identity
			}
		}
		rows = append(rows, linearWorkItemInteractionRow{
			WorkItemID: workItemID, Provider: "linear", InteractionType: "comment",
			OccurredAt: occurred.UTC(), Actor: actor,
			BodyLength: len([]rune(comment.Body)), LastSynced: normalizedAt.UTC(),
			OrgID: claim.OrgID, InteractionID: id,
		})
	}
	return rows
}

// linearScopeKeySet is Python's str(config.get(key) or "").strip() being non-empty.
func linearScopeKeySet(value any) bool {
	return pythonTruthy(value) && strings.TrimSpace(fmt.Sprint(value)) != ""
}

// linearOrgWidePlaceholder ports _linear_org_wide_placeholder_source
// (workers/sync_bootstrap.py, CHAOS-2739): the one source that stands for the
// whole Linear workspace. Metadata marks new rows; a legacy row is the
// provider-named, planner-managed source of a config with no explicit scope.
func linearOrgWidePlaceholder(unit Unit) bool {
	if unit.Provider != "linear" {
		return false
	}
	if marked, _ := unit.SourceMetadata["org_wide_placeholder"].(bool); marked {
		return true
	}
	if strings.ToLower(strings.TrimSpace(unit.SourceExternalID)) != "linear" {
		return false
	}
	if !pythonTruthy(unit.SourceMetadata["planner_managed_sync_config_id"]) {
		return false
	}
	for _, key := range []string{"project_id", "project_key", "team_id", "repo"} {
		if linearScopeKeySet(unit.IntegrationConfig[key]) {
			return false
		}
	}
	return true
}

func (handler LinearWorkItemsRouteHandler) limits() (int, int, error) {
	perPage, maxPages := handler.PerPage, handler.MaxPages
	if perPage == 0 {
		perPage = linearWorkItemsDefaultPerPage
	}
	if maxPages == 0 {
		maxPages = linearWorkItemsDefaultPages
	}
	if perPage < 1 || perPage > linearWorkItemsMaxPerPage || maxPages < 1 ||
		maxPages > 10_000 {
		return 0, 0, ErrInvalidConfiguration
	}
	return perPage, maxPages, nil
}

func (handler LinearWorkItemsRouteHandler) Collect(
	ctx context.Context,
	claim Claim,
	credential providerfoundation.Credential,
	client *providerfoundation.HTTPClient,
	normalizedAt time.Time,
) (CompleteRouteBatch, error) {
	if ctx == nil || claim.Validate() != nil || claim.Provider != "linear" ||
		claim.Dataset != "work-items" || credential.Provider != "linear" ||
		credential.ID == "" || credential.ID != claim.CredentialID || client == nil ||
		client.Provider != "linear" || client.BaseURL == nil || client.Doer == nil ||
		client.Lease == nil || normalizedAt.IsZero() || claim.BeforeAt == nil {
		return CompleteRouteBatch{}, ErrInvalidConfiguration
	}
	perPage, maxPages, err := handler.limits()
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	normalizedAt = normalizedAt.UTC().Truncate(time.Millisecond)
	fetchComments := linearWorkItemsFlag(handler.FetchComments)
	fetchHistory := linearWorkItemsFlag(handler.FetchHistory)
	fetchCycles := linearWorkItemsFlag(handler.FetchCycles)
	requests := 0
	counted := *client
	counted.Doer = linearWorkItemsCountingDoer{delegate: client.Doer, attempts: &requests}
	client = &counted
	pagesSeen := 0
	rows := linearWorkItemRows{
		WorkItems:         make([]linearWorkItemRow, 0),
		StatusTransitions: make([]linearWorkItemTransitionRow, 0),
		Dependencies:      make([]linearWorkItemDependencyRow, 0),
		ReopenEvents:      make([]linearWorkItemReopenRow, 0),
		Interactions:      make([]linearWorkItemInteractionRow, 0),
		Sprints:           make([]linearSprintRow, 0),
	}
	globalDiscovery := handler.GlobalDiscovery || linearOrgWidePlaceholder(claim.Unit)
	var teams []linearTeamPayload
	if globalDiscovery {
		teams = linearReferenceTeamPayloads(handler.ReferenceTeams)
		if len(teams) == 0 {
			var teamErr error
			var teamPages int
			teams, teamPages, teamErr = collectLinearTeams(budgetAccount(ctx, "teams"), client, maxPages)
			pagesSeen += teamPages
			if teamErr != nil {
				return CompleteRouteBatch{}, teamErr
			}
		}
	} else {
		// Python resolves the scoped team before it starts the issue crawl even
		// when cycles are disabled. That check prevents a malformed or stale
		// source external id from producing a clean-looking empty batch.
		team, teamPages, teamErr := handler.resolveLinearTeam(ctx, claim, client, claim.SourceExternalID)
		pagesSeen += teamPages
		if teamErr != nil {
			return CompleteRouteBatch{}, teamErr
		}
		teams = []linearTeamPayload{team}
	}
	if len(teams) == 0 && !globalDiscovery {
		return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
	}
	sprintSeen := make(map[string]struct{})
	for _, team := range teams {
		teamKey := strings.TrimSpace(team.Key)
		if strings.TrimSpace(team.ID) == "" || teamKey == "" {
			return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
		}
		teamClaim := claim
		teamClaim.SourceExternalID = teamKey
		filter := map[string]any{
			"team": map[string]any{"key": map[string]any{
				"in": []string{teamKey},
			}},
			"archivedAt": map[string]any{"null": true},
		}
		updatedAt := map[string]any{}
		if claim.SinceAt != nil {
			updatedAt["gte"] = claim.SinceAt.UTC().Format(time.RFC3339Nano)
		}
		if claim.BeforeAt != nil {
			updatedAt["lte"] = claim.BeforeAt.UTC().Format(time.RFC3339Nano)
		}
		if len(updatedAt) > 0 {
			filter["updatedAt"] = updatedAt
		}
		if fetchCycles {
			var referenceSprints []linearSprintRow
			var referenceErr error
			if !globalDiscovery {
				referenceSprints, referenceErr = linearReferenceSprints(teamClaim, handler.ReferenceSprints)
			}
			if referenceErr != nil {
				return CompleteRouteBatch{}, referenceErr
			}
			if len(referenceSprints) > 0 {
				for _, sprint := range referenceSprints {
					if _, duplicate := sprintSeen[sprint.SprintID]; !duplicate {
						rows.Sprints = append(rows.Sprints, sprint)
						sprintSeen[sprint.SprintID] = struct{}{}
					}
				}
			} else {
				cycles, cyclePages, cycleErr := collectLinearCycles(budgetAccount(ctx, "cycles"), client, team.ID)
				pagesSeen += cyclePages
				if cycleErr != nil {
					return CompleteRouteBatch{}, cycleErr
				}
				for _, cycle := range cycles {
					sprint, sprintErr := normalizeLinearSprint(teamClaim, cycle, normalizedAt)
					if sprintErr != nil {
						return CompleteRouteBatch{}, sprintErr
					}
					if _, duplicate := sprintSeen[sprint.SprintID]; !duplicate {
						rows.Sprints = append(rows.Sprints, sprint)
						sprintSeen[sprint.SprintID] = struct{}{}
					}
				}
			}
		}
		page, pageErr := providerfoundation.CollectLinearGraphQLPages(
			budgetAccount(ctx, "issues"), client, providerfoundation.LinearPageOptions{
				Query:          linearWorkItemsQuery,
				Variables:      map[string]any{"filter": filter},
				ConnectionPath: []string{"issues"}, PerPage: perPage, MaxPages: maxPages,
			},
		)
		if pageErr != nil {
			return CompleteRouteBatch{}, pageErr
		}
		if page.PageBudgetExhausted {
			return CompleteRouteBatch{}, ErrPaginationCapExceeded
		}
		pagesSeen += page.Pages
		for _, raw := range page.Items {
			payload, decoderErr := decodeLinearIssueItem(raw)
			if decoderErr != nil {
				return CompleteRouteBatch{}, providerfoundation.RouteFailure(graphQLRoute, providerfoundation.ReasonBodyDecode, decoderErr)
			}
			if payload.ArchivedAt != nil {
				continue
			}
			if payload.ID == "" {
				return CompleteRouteBatch{}, providerfoundation.ErrNormalizationInvalid
			}
			if payload.Labels.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.Labels.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				labels, labelPages, labelErr := collectLinearIssueLabels(
					budgetAccount(ctx, "issues"), client, payload.ID, cursor, len(payload.Labels.Nodes),
				)
				pagesSeen += labelPages
				if labelErr != nil {
					return CompleteRouteBatch{}, labelErr
				}
				payload.Labels.Nodes = appendLinearUniqueByID(linearLabelID, payload.Labels.Nodes, labels)
				payload.Labels.PageInfo = linearPageInfoPayload{}
			}
			if payload.Attachments.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.Attachments.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				attachments, attachmentPages, attachmentErr := collectLinearIssueAttachments(
					budgetAccount(ctx, "attachments"), client, payload.ID, cursor, len(payload.Attachments.Nodes),
				)
				pagesSeen += attachmentPages
				if attachmentErr != nil {
					return CompleteRouteBatch{}, attachmentErr
				}
				payload.Attachments.Nodes = appendLinearUniqueByID(linearAttachmentID, payload.Attachments.Nodes, attachments)
				payload.Attachments.PageInfo = linearPageInfoPayload{}
			}
			if fetchHistory && payload.History.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.History.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				history, historyPages, historyErr := collectLinearIssueHistory(
					budgetAccount(ctx, "history"), client, payload.ID, cursor, len(payload.History.Nodes),
				)
				pagesSeen += historyPages
				if historyErr != nil {
					return CompleteRouteBatch{}, historyErr
				}
				payload.History.Nodes = appendLinearUniqueByID(linearHistoryID, payload.History.Nodes, history)
				payload.History.PageInfo = linearPageInfoPayload{}
			}
			if fetchComments && payload.Comments.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.Comments.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				comments, commentPages, commentErr := collectLinearIssueComments(
					budgetAccount(ctx, "comments"), client, payload.ID, cursor, len(payload.Comments.Nodes),
				)
				pagesSeen += commentPages
				if commentErr != nil {
					return CompleteRouteBatch{}, commentErr
				}
				payload.Comments.Nodes = appendLinearUniqueByID(linearCommentID, payload.Comments.Nodes, comments)
				payload.Comments.PageInfo = linearPageInfoPayload{}
			}
			if payload.Relations.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.Relations.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				relations, relationPages, relationErr := collectLinearIssueRelations(
					budgetAccount(ctx, "relations"), client, payload.ID, false, cursor, len(payload.Relations.Nodes),
				)
				pagesSeen += relationPages
				if relationErr != nil {
					return CompleteRouteBatch{}, relationErr
				}
				payload.Relations.Nodes = appendLinearUniqueByID(linearRelationID, payload.Relations.Nodes, relations)
				payload.Relations.PageInfo = linearPageInfoPayload{}
			}
			if payload.InverseRelations.PageInfo.HasNextPage {
				cursor, cursorErr := linearConnectionCursor(payload.InverseRelations.PageInfo)
				if cursorErr != nil {
					return CompleteRouteBatch{}, cursorErr
				}
				relations, relationPages, relationErr := collectLinearIssueRelations(
					budgetAccount(ctx, "relations"), client, payload.ID, true, cursor, len(payload.InverseRelations.Nodes),
				)
				pagesSeen += relationPages
				if relationErr != nil {
					return CompleteRouteBatch{}, relationErr
				}
				payload.InverseRelations.Nodes = appendLinearUniqueByID(linearRelationID, payload.InverseRelations.Nodes, relations)
				payload.InverseRelations.PageInfo = linearPageInfoPayload{}
			}
			if !fetchHistory {
				payload.History.Nodes = nil
				// CHAOS-7361: without history "no project rows" is not provable
				// (an item with no current project may have had one), so no
				// creation ADD is derived for ANY item. Counted per item, not
				// silent: a counter that reads 0 for a skipped item is a wrong
				// measurement.
				rows.MembershipCreation.skip(projectmembership.SkipHistoryUnavailable)
			}
			if !fetchComments {
				payload.Comments.Nodes = nil
			}
			item, transitions, normalizeErr := normalizeLinearWorkItem(
				teamClaim, payload, normalizedAt,
			)
			if normalizeErr != nil {
				return CompleteRouteBatch{}, normalizeErr
			}
			rows.WorkItems = append(rows.WorkItems, item)
			rows.StatusTransitions = append(rows.StatusTransitions, transitions...)
			rows.Dependencies = append(rows.Dependencies, normalizeLinearDependencies(
				teamClaim, payload, item.WorkItemID, normalizedAt,
			)...)
			if fetchHistory {
				rows.ReopenEvents = append(rows.ReopenEvents, normalizeLinearReopens(
					teamClaim, item.WorkItemID, payload.History.Nodes, normalizedAt,
				)...)
				currentProjectID, currentProjectName := "", ""
				if item.ProjectID != nil {
					currentProjectID = *item.ProjectID
				}
				if item.ProjectName != nil {
					currentProjectName = *item.ProjectName
				}
				memberships, catalog := normalizeLinearProjectMemberships(
					teamClaim, item.WorkItemID, currentProjectID, currentProjectName,
					payload.History.Nodes, normalizedAt,
				)
				rows.MembershipCreation.observeHistoryEnd(memberships, currentProjectID)
				creation, creationCatalog := normalizeLinearCreationMembership(
					teamClaim, item.WorkItemID, currentProjectID, currentProjectName,
					payload.CreatedAt, memberships, &rows.MembershipCreation, normalizedAt,
				)
				memberships = append(memberships, creation...)
				catalog = append(catalog, creationCatalog...)
				rows.ProjectMemberships = append(rows.ProjectMemberships, memberships...)
				rows.Projects = append(rows.Projects, catalog...)
			}
			if fetchComments {
				rows.Interactions = append(rows.Interactions, normalizeLinearInteractions(
					teamClaim, item.WorkItemID, payload.Comments.Nodes, normalizedAt,
				)...)
			}
		}
	}
	rows.Projects = mergeLinearProjectCatalogNames(rows.Projects)
	effects, err := buildLinearWorkItemEffectsFromRows(rows)
	if err != nil {
		return CompleteRouteBatch{}, err
	}
	watermark := claim.BeforeAt.UTC()
	return CompleteRouteBatch{
		Effects:   effects,
		Result:    linearWorkItemsResult(rows),
		Watermark: &watermark,
		Evidence: FetchEvidence{Provider: "linear", Dataset: "work-items",
			Requests: requests, Pages: pagesSeen,
			Records: len(rows.WorkItems) + len(rows.StatusTransitions) + len(rows.Dependencies) +
				len(rows.ReopenEvents) + len(rows.Interactions) + len(rows.Sprints) +
				len(rows.ProjectMemberships) + len(rows.Projects)},
	}, nil
}

func linearWorkItemsResult(rows linearWorkItemRows) map[string]any {
	result := map[string]any{
		"work_items_synced":          len(rows.WorkItems),
		"transitions_synced":         len(rows.StatusTransitions),
		"dependencies_synced":        len(rows.Dependencies),
		"reopen_events_synced":       len(rows.ReopenEvents),
		"interactions_synced":        len(rows.Interactions),
		"sprints_synced":             len(rows.Sprints),
		"project_memberships_synced": len(rows.ProjectMemberships),
		"projects_synced":            len(rows.Projects),
	}
	rows.MembershipCreation.result("linear", result)
	return result
}

func normalizeLinearWorkItem(
	claim Claim,
	payload linearWorkItemPayload,
	normalizedAt time.Time,
) (linearWorkItemRow, []linearWorkItemTransitionRow, error) {
	if claim.Validate() != nil || claim.Provider != "linear" ||
		claim.Dataset != "work-items" || strings.TrimSpace(payload.Identifier) == "" ||
		strings.TrimSpace(payload.Title) == "" || normalizedAt.IsZero() {
		return linearWorkItemRow{}, nil, providerfoundation.ErrNormalizationInvalid
	}
	createdAt := parseLinearTime(payload.CreatedAt)
	if createdAt == nil {
		fallback := normalizedAt
		createdAt = &fallback
	}
	updatedAt := parseLinearTime(payload.UpdatedAt)
	if updatedAt == nil {
		fallback := *createdAt
		updatedAt = &fallback
	}
	stateName, stateType := "", ""
	if payload.State != nil {
		stateName, stateType = payload.State.Name, payload.State.Type
	}
	labels := make([]string, 0, len(payload.Labels.Nodes))
	for _, label := range payload.Labels.Nodes {
		if label.Name != "" {
			labels = append(labels, label.Name)
		}
	}
	assignees := make([]string, 0, 1)
	if payload.Assignee != nil {
		if identity := linearIdentity(*payload.Assignee); identity != "unknown" {
			assignees = append(assignees, identity)
		}
	}
	var reporter *string
	if payload.Creator != nil {
		if identity := linearIdentity(*payload.Creator); identity != "unknown" {
			reporter = &identity
		}
	}
	status := linearStatus(stateType)
	itemType := linearType(labels)
	priorityRaw, serviceClass := linearPriority(payload.Priority)
	cycleID, cycleName := "", ""
	if payload.Cycle != nil {
		cycleID, cycleName = payload.Cycle.ID, payload.Cycle.Name
		if cycleName == "" && payload.Cycle.Number != nil {
			cycleName = strconv.Itoa(*payload.Cycle.Number)
		}
	}
	var sprintID, sprintName *string
	if cycleID != "" {
		value := "linear:cycle:" + cycleID
		sprintID = &value
		if cycleName != "" {
			sprintName = &cycleName
		}
	}
	var nativeTeamKey *string
	if payload.Team != nil && payload.Team.Key != "" {
		nativeTeamKey = &payload.Team.Key
	}
	var projectID, projectName *string
	if payload.Project != nil {
		if payload.Project.ID != "" {
			projectID = &payload.Project.ID
		}
		if payload.Project.Name != "" {
			projectName = &payload.Project.Name
		}
	}
	description := statedWorkItemDescription(payload.Description, payload.DescriptionStated)
	workItemID := "linear:" + payload.Identifier
	transitions := normalizeLinearTransitions(claim, workItemID, payload.History.Nodes, normalizedAt)
	completedAt := parseLinearTimePtr(payload.CompletedAt)
	var closedAt *time.Time
	if completedAt != nil {
		closed := completedAt.UTC()
		closedAt = &closed
	}
	if closedAt == nil && payload.CanceledAt != nil {
		closedAt = parseLinearTime(*payload.CanceledAt)
	}
	// Linear clears completedAt when a done item is canceled; it counts on its done day, as on the other providers.
	if completedAt == nil && status == "canceled" {
		completedAt = linearDoneAtBeforeCancel(transitions)
	}
	row, err := buildWorkItemRow(claim, linearIssueSource{
		payload: payload, workItemID: workItemID, typeName: itemType,
		status: status, statusRaw: nullableLinearString(stateName), description: description,
		nativeTeamKey: nativeTeamKey, projectID: projectID, projectName: projectName,
		assignees: assignees, reporter: reporter, createdAt: createdAt.UTC(),
		updatedAt: updatedAt.UTC(), startedAt: parseLinearTimePtr(payload.StartedAt),
		completedAt: completedAt, closedAt: closedAt, labels: labels,
		sprintID: sprintID, sprintName: sprintName, priorityRaw: priorityRaw,
		serviceClass: serviceClass,
	}, normalizedAt)
	if err != nil {
		return linearWorkItemRow{}, nil, err
	}
	return linearWorkItemRowFromBase(row), transitions, nil
}

// linearDoneAtBeforeCancel is the time of the move into done that the item's last done run started, when the
// run ends in canceled with no open status in between; a reopen before the cancel gives nil.
func linearDoneAtBeforeCancel(transitions []linearWorkItemTransitionRow) *time.Time {
	var doneAt *time.Time
	for _, transition := range transitions {
		switch transition.ToStatus {
		case "done":
			if doneAt == nil || transition.FromStatus != "done" {
				at := transition.OccurredAt.UTC()
				doneAt = &at
			}
		case "canceled":
		default:
			doneAt = nil
		}
	}
	return doneAt
}

func (row linearWorkItemRow) validate(claim Claim) error {
	if row.Provider != "linear" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.WorkItemID == "" || row.Title == "" || row.Type == "" || row.Status == "" ||
		row.CreatedAt.IsZero() || row.UpdatedAt.IsZero() || row.Assignees == nil ||
		row.Labels == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func (row linearWorkItemTransitionRow) validate(claim Claim) error {
	if row.Provider != "linear" || row.WorkItemID == "" || row.OccurredAt.IsZero() ||
		row.FromStatus == "" || row.ToStatus == "" || row.OrgID == "" ||
		row.OrgID != claim.OrgID || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func normalizeLinearTransitions(
	claim Claim,
	workItemID string,
	history []linearHistoryEntry,
	normalizedAt time.Time,
) []linearWorkItemTransitionRow {
	transitions := make([]linearWorkItemTransitionRow, 0, len(history))
	var previousTo *linearStatePayload
	var previousAt time.Time
	var lastRelation *linearHistoryEntry
	history = linearHistoryAscending(history)
	for index := range history {
		entry := history[index]
		if entry.FromState == nil && entry.ToState == nil {
			if len(entry.RelationChanges) > 0 {
				lastRelation = &history[index]
			}
			continue
		}
		if entry.ToState == nil || entry.ToState.Name == "" {
			continue
		}
		occurredAt := parseLinearTime(entry.CreatedAt)
		if occurredAt == nil {
			fallback := normalizedAt
			occurredAt = &fallback
		}
		// Linear serves "mark as duplicate" as a stateless relation entry and no entry into Duplicate; the next
		// entry leaves Duplicate. Write the move in, so the close is not lost.
		if entry.FromState != nil && previousTo != nil && linearIsDuplicateState(entry.FromState) &&
			!linearIsDuplicateState(previousTo) &&
			linearStatus(previousTo.Type) != linearStatus(entry.FromState.Type) {
			closedAt, actor := *occurredAt, (*linearIdentityPayload)(nil)
			relationAt := (*time.Time)(nil)
			if lastRelation != nil {
				relationAt = parseLinearTime(lastRelation.CreatedAt)
			}
			if relationAt != nil {
				closedAt, actor = *relationAt, lastRelation.Actor
			} else if before := occurredAt.Add(-time.Millisecond); before.After(previousAt) {
				// occurred_at is DateTime64(3): one millisecond before the exit, so the close sorts before the reopen.
				// When no millisecond lies strictly between the entry into the previous state and the exit, the close
				// takes the exit instant and the tie order decides (named limit).
				closedAt = before
			}
			implied := linearTransitionRow(claim, workItemID, previousTo, entry.FromState, actor, closedAt, normalizedAt)
			if implied.validate(claim) == nil {
				transitions = append(transitions, implied)
			}
		}
		lastRelation = nil
		previousTo, previousAt = entry.ToState, *occurredAt
		row := linearTransitionRow(claim, workItemID, entry.FromState, entry.ToState, entry.Actor, *occurredAt, normalizedAt)
		if row.validate(claim) == nil {
			transitions = append(transitions, row)
		}
	}
	return transitions
}

// linearHistoryAscending returns a copy ordered by createdAt; ties and unparseable stamps (placed last) keep served order.
func linearHistoryAscending(history []linearHistoryEntry) []linearHistoryEntry {
	type stamped struct {
		entry linearHistoryEntry
		at    *time.Time
	}
	rows := make([]stamped, len(history))
	for index, entry := range history {
		rows[index] = stamped{entry: entry, at: parseLinearTime(entry.CreatedAt)}
	}
	sort.SliceStable(rows, func(left, right int) bool {
		if rows[left].at == nil || rows[right].at == nil {
			return rows[left].at != nil && rows[right].at == nil
		}
		if !rows[left].at.Equal(*rows[right].at) {
			return rows[left].at.Before(*rows[right].at)
		}
		// at one instant a relation entry sorts before a state entry; state entries keep served order (named limit)
		return rows[left].entry.FromState == nil && rows[left].entry.ToState == nil &&
			(rows[right].entry.FromState != nil || rows[right].entry.ToState != nil)
	})
	ordered := make([]linearHistoryEntry, len(rows))
	for index, row := range rows {
		ordered[index] = row.entry
	}
	return ordered
}

func linearIsDuplicateState(state *linearStatePayload) bool {
	return strings.ToLower(strings.TrimSpace(state.Type)) == "duplicate"
}

func linearTransitionRow(
	claim Claim,
	workItemID string,
	from, to *linearStatePayload,
	actorPayload *linearIdentityPayload,
	occurredAt, normalizedAt time.Time,
) linearWorkItemTransitionRow {
	fromRaw, fromStatus := (*string)(nil), "unknown"
	if from != nil {
		fromRaw = nullableLinearString(from.Name)
		fromStatus = linearStatus(from.Type)
	}
	actor := (*string)(nil)
	if actorPayload != nil {
		if identity := linearIdentity(*actorPayload); identity != "unknown" {
			actor = &identity
		}
	}
	return linearWorkItemTransitionRow{
		WorkItemID: workItemID, Provider: "linear", OccurredAt: occurredAt.UTC(),
		FromStatusRaw: fromRaw, ToStatusRaw: nullableLinearString(to.Name), FromStatus: fromStatus,
		ToStatus: linearStatus(to.Type), Actor: actor,
		OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
	}
}

// mergeLinearProjectCatalogNames coalesces catalog rows for the same
// (org_id, provider, id) touched by more than one work item within a single
// Collect call. Each work item's own normalizeLinearProjectMemberships call
// only sees ITS OWN current project id/name, so two work items that both
// touch the same historical project id independently emit a row for it --
// one with a known name (its own current project), one with "" (no lookup,
// ruled). Both land in the same rows.Projects slice, and the sink's dedup
// keeps whichever happened to append last, silently discarding a name
// already available elsewhere in the SAME batch (codex review finding,
// CHAOS-4193). All rows at one key already share an identical epoch
// updated_at (linearEnsureProjectsRow), so Name is the only field that can
// legitimately differ -- this keeps the first row's shape and only fills in
// its Name if a later row has one.
func mergeLinearProjectCatalogNames(rows []projectmembership.CatalogRow) []projectmembership.CatalogRow {
	if len(rows) < 2 {
		return rows
	}
	position := make(map[string]int, len(rows))
	merged := make([]projectmembership.CatalogRow, 0, len(rows))
	for _, row := range rows {
		key := row.OrgID + workItemKeySeparator + row.Provider + workItemKeySeparator + row.ID
		if index, seen := position[key]; seen {
			if merged[index].Name == "" && row.Name != "" {
				merged[index].Name = row.Name
			}
			continue
		}
		position[key] = len(merged)
		merged = append(merged, row)
	}
	return merged
}

// normalizeLinearProjectMemberships extracts CHAOS-4193's project-membership
// rows from a linear issue's history. Reads the SAME entries
// normalizeLinearTransitions does but a SEPARATE loop: a project-move entry's
// FromProjectID/ToProjectID coexist with nil FromState/ToState (confirmed
// live via GraphQL introspection on IssueHistory, CHAOS-4193 probe
// 2026-08-24 -- both the scalar id pair and the fromProject/toProject object
// relation exist; the scalar pair is what the two queries above select,
// cheaper than the object-relation pattern fromState/toState use), so sharing
// one loop body would conflate "no status change" with "no history entry to
// emit at all".
//
// to_project_key is ALWAYS "" (ruled 2026-08-24): Linear projects have no key
// concept, and the sink admits an id with no key -- only a key with no id is
// refused. No live lookup for a project NAME either (ruled, "no lookup" --
// the id alone decides the unassignment sentinel): the row's own name is ""
// unless it happens to match the work item's OWN current project (the one
// case a name is already on hand for free, from the SAME payload). Linear
// already has its own `projects` catalog writer
// (linear_reference_catalog_effects_clickhouse.go) that fills in the real
// name on its own cadence; EnsureProjectsRow is still called unconditionally
// here (ruled: "idempotent, same contract as every producer, removes the
// race question") so the resolve-to-`projects` constraint holds by
// construction even before that writer has run for a given project.
func normalizeLinearProjectMemberships(
	claim Claim,
	workItemID string,
	currentProjectID, currentProjectName string,
	history []linearHistoryEntry,
	normalizedAt time.Time,
) ([]projectmembership.Row, []projectmembership.CatalogRow) {
	memberships := make([]projectmembership.Row, 0)
	catalog := make([]projectmembership.CatalogRow, 0)
	for _, entry := range history {
		if entry.FromProjectID == nil && entry.ToProjectID == nil {
			continue
		}
		toID, fromID := "", ""
		if entry.ToProjectID != nil {
			toID = strings.TrimSpace(*entry.ToProjectID)
		}
		if entry.FromProjectID != nil {
			fromID = strings.TrimSpace(*entry.FromProjectID)
		}
		// ("", "") is the one real contradiction (migration 077's own doc
		// comment): a row naming NEITHER side could not retire or create any
		// membership. A removal -- (P, "") -- is a normal, valid shape and
		// must reach the sink, or a subject's last-known project never
		// retires and project_membership_presence reports it indefinitely.
		if toID == "" && fromID == "" {
			continue
		}
		// A history entry with no parseable native timestamp is dropped, not
		// defaulted to the sync clock: occurred_at is a sorting-key member,
		// so substituting normalizedAt would change on every later sync and
		// the same native event id would accumulate a new row each time
		// instead of ReplacingMergeTree collapsing it to one.
		occurredAt := parseLinearTime(entry.CreatedAt)
		if occurredAt == nil {
			continue
		}
		actor := ""
		if entry.Actor != nil {
			if identity := linearIdentity(*entry.Actor); identity != "unknown" {
				actor = identity
			}
		}
		// linearEnsureProjectsRow, NOT projectmembership.EnsureProjectsRow:
		// Linear (unlike github) has its OWN richer `projects` writer
		// (linear_reference_catalog_effects_clickhouse.go, lifecycle/team/
		// lead/url columns from migrations 073/074). `projects` is
		// ReplacingMergeTree(updated_at) -- a base-columns-only ensure row
		// stamped with the CURRENT sync time would out-version and blank
		// those columns back to their table defaults the moment it runs
		// after the real catalog sync. Anchoring updated_at at the Unix
		// epoch instead means this row can only ever WIN when no row exists
		// yet (making the membership resolvable from the first observation),
		// and can never displace a real catalog row once one lands, now or
		// later -- closing the corruption path without adding a resolution
		// read this producer's architecture deliberately avoids.
		if toID != "" {
			catalog = append(catalog, linearEnsureProjectsRow(claim.OrgID, toID, projectDisplayName(toID, currentProjectID, currentProjectName), normalizedAt))
		}
		if fromID != "" {
			catalog = append(catalog, linearEnsureProjectsRow(claim.OrgID, fromID, projectDisplayName(fromID, currentProjectID, currentProjectName), normalizedAt))
		}
		row := projectmembership.Row{
			OrgID: claim.OrgID, RepoID: uuid.Nil, SubjectKind: projectmembership.SubjectWorkItem,
			SubjectID: workItemID, Provider: "linear",
			FromProjectID: fromID, ToProjectID: toID,
			FromProjectKey: "", ToProjectKey: "",
			Actor: actor, OccurredAt: occurredAt.UTC(), LastSynced: normalizedAt.UTC(),
		}
		if entry.ID != "" {
			row.EventID = "linear:" + entry.ID
		} else {
			row.EventID = projectmembership.EventID(row)
		}
		if linearProjectMembershipValid(row, claim) {
			memberships = append(memberships, row)
		}
	}
	return memberships, catalog
}

// normalizeLinearCreationMembership is CHAOS-7361's creation-time ADD for one
// issue. history is the membership rows already derived from the issue's
// history (the caller only reaches here with history fetched, so "no project
// rows" is provable). createdAtRaw is the provider's createdAt string: an
// unparseable value skips the row and is counted, it never falls back to the
// sync clock (occurred_at is a sorting-key member).
func normalizeLinearCreationMembership(
	claim Claim,
	workItemID, currentProjectID, currentProjectName, createdAtRaw string,
	history []projectmembership.Row,
	stats *membershipCreationStats,
	normalizedAt time.Time,
) ([]projectmembership.Row, []projectmembership.CatalogRow) {
	createdAt := parseLinearTime(createdAtRaw)
	if createdAt == nil {
		if currentProjectID != "" || len(history) > 0 {
			stats.skip(projectmembership.SkipCreatedAtUnparseable)
		}
		return nil, nil
	}
	template := projectmembership.Row{
		OrgID: claim.OrgID, RepoID: uuid.Nil, SubjectKind: projectmembership.SubjectWorkItem,
		SubjectID: workItemID, Provider: "linear", LastSynced: normalizedAt.UTC(),
	}
	row, outcome := projectmembership.CreationAdd(template, history, currentProjectID, "", *createdAt)
	stats.record(outcome)
	if outcome != projectmembership.CreationAdded || !linearProjectMembershipValid(row, claim) {
		return nil, nil
	}
	return []projectmembership.Row{row}, []projectmembership.CatalogRow{
		linearEnsureProjectsRow(claim.OrgID, row.ToProjectID,
			projectDisplayName(row.ToProjectID, currentProjectID, currentProjectName), normalizedAt),
	}
}

// projectDisplayName is the free name available without a live lookup
// (ruled 2026-08-24: no lookup for Linear project names) -- the work item's
// OWN current project name when the touched id matches it, "" otherwise.
func projectDisplayName(id, currentProjectID, currentProjectName string) string {
	if id != "" && id == currentProjectID {
		return currentProjectName
	}
	return ""
}

// linearProjectsEpoch anchors linearEnsureProjectsRow's updated_at so it can
// never out-version a real catalog row (see that function's own doc
// comment). Not time.Time{} (ClickHouse's DateTime64 has no representation
// for the Go zero time and would either reject the row or clamp it
// unpredictably); the Unix epoch is a valid, unambiguous DateTime64(3) value
// older than any real sync could ever produce.
var linearProjectsEpoch = time.Unix(0, 0).UTC()

func linearEnsureProjectsRow(orgID, id, name string, normalizedAt time.Time) projectmembership.CatalogRow {
	// The state is never empty (CHAOS-9438): a project seen first through a work item reads
	// as started with source "unread"; the epoch anchor lets the real catalog row replace it.
	row := projectmembership.EnsureProjectsRow(orgID, "linear", id, "", name, normalizedAt).
		WithState(projectmembership.LinearProjectState(""))
	row.UpdatedAt = linearProjectsEpoch
	return row
}

func linearProjectMembershipValid(row projectmembership.Row, claim Claim) bool {
	return row.Provider == "linear" && row.SubjectKind == projectmembership.SubjectWorkItem &&
		row.SubjectID != "" && (row.ToProjectID != "" || row.FromProjectID != "") &&
		!row.OccurredAt.IsZero() && row.EventID != "" && row.OrgID != "" &&
		row.OrgID == claim.OrgID && !row.LastSynced.IsZero()
}

func parseLinearTime(value string) *time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, strings.Replace(value, "Z", "+00:00", 1))
	if err != nil {
		parsed, err = time.Parse("2006-01-02", value)
	}
	if err != nil {
		return nil
	}
	parsed = parsed.UTC()
	return &parsed
}

func parseLinearTimePtr(value *string) *time.Time {
	if value == nil {
		return nil
	}
	return parseLinearTime(*value)
}

func nullableLinearString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func linearIdentity(identity linearIdentityPayload) string {
	if email := strings.TrimSpace(strings.ToLower(identity.Email)); email != "" {
		return email
	}
	if name := strings.TrimSpace(identity.Name); name != "" {
		return name
	}
	return "unknown"
}

func linearStatus(stateType string) string {
	switch strings.ToLower(strings.TrimSpace(stateType)) {
	case "triage", "backlog":
		return "backlog"
	case "unstarted":
		return "todo"
	case "started":
		return "in_progress"
	case "completed":
		return "done"
	case "canceled", "cancelled", "duplicate":
		return "canceled"
	default:
		return "unknown"
	}
}

func linearType(labels []string) string {
	for _, label := range labels {
		switch strings.ToLower(strings.TrimSpace(label)) {
		case "bug", "type:bug":
			return "bug"
		case "incident":
			return "incident"
		case "epic":
			return "epic"
		case "story", "feature":
			return "story"
		case "chore", "maintenance":
			return "chore"
		}
	}
	return "task"
}

func linearPriority(priority *int) (*string, *string) {
	if priority == nil {
		return nil, nil
	}
	var raw, service string
	switch *priority {
	case 0:
		raw, service = "none", "intangible"
	case 1:
		raw, service = "urgent", "expedite"
	case 2:
		raw, service = "high", "fixed_date"
	case 3:
		raw, service = "medium", "standard"
	case 4:
		raw, service = "low", "intangible"
	default:
		return nil, nil
	}
	return &raw, &service
}

var _ CompleteRouteHandler = LinearWorkItemsRouteHandler{}

const linearIssueSourceKind = "linear_issue"

// linearIssueSource is how a Linear issue fills the shared work-item row.
type linearIssueSource struct {
	payload linearWorkItemPayload

	workItemID, typeName, status                                  string
	statusRaw, description, nativeTeamKey, projectID, projectName *string
	reporter, sprintID, sprintName, priorityRaw, serviceClass     *string
	assignees, labels                                             []string
	createdAt, updatedAt                                          time.Time
	startedAt, completedAt, closedAt                              *time.Time
}

func (s linearIssueSource) sourceKind() string { return linearIssueSourceKind }
func (s linearIssueSource) validateRow(claim Claim, row workItemRow) error {
	return linearWorkItemRowFromBase(row).validate(claim)
}
func (s linearIssueSource) WorkItemID() string      { return s.workItemID }
func (s linearIssueSource) Provider() string        { return "linear" }
func (s linearIssueSource) Title() string           { return s.payload.Title }
func (s linearIssueSource) Type() string            { return s.typeName }
func (s linearIssueSource) Status() string          { return s.status }
func (s linearIssueSource) StatusRaw() *string      { return s.statusRaw }
func (s linearIssueSource) Description() *string    { return s.description }
func (s linearIssueSource) RepoID() *uuid.UUID      { return nil }
func (s linearIssueSource) NativeTeamKey() *string  { return s.nativeTeamKey }
func (s linearIssueSource) ProjectKey() *string     { return nil }
func (s linearIssueSource) ProjectID() *string      { return s.projectID }
func (s linearIssueSource) ProjectName() *string    { return s.projectName }
func (s linearIssueSource) Assignees() []string     { return s.assignees }
func (s linearIssueSource) Reporter() *string       { return s.reporter }
func (s linearIssueSource) CreatedAt() time.Time    { return s.createdAt }
func (s linearIssueSource) UpdatedAt() time.Time    { return s.updatedAt }
func (s linearIssueSource) StartedAt() *time.Time   { return s.startedAt }
func (s linearIssueSource) CompletedAt() *time.Time { return s.completedAt }
func (s linearIssueSource) ClosedAt() *time.Time    { return s.closedAt }
func (s linearIssueSource) Labels() []string        { return s.labels }
func (s linearIssueSource) StoryPoints() *float64   { return s.payload.Estimate }
func (s linearIssueSource) SprintID() *string       { return s.sprintID }
func (s linearIssueSource) SprintName() *string     { return s.sprintName }
func (s linearIssueSource) URL() *string            { return s.payload.URL }
func (s linearIssueSource) PriorityRaw() *string    { return s.priorityRaw }
func (s linearIssueSource) ServiceClass() *string   { return s.serviceClass }
func (s linearIssueSource) DueAt() *time.Time       { return parseLinearTimePtr(s.payload.DueDate) }

// ParentID reads the parent issue's identifier (Python linear/normalize.py:369-370).
func (s linearIssueSource) ParentID() workItemRef {
	if s.payload.Parent == nil {
		return workItemRefAbsent()
	}
	return workItemRefKey(s.payload.Parent.Identifier)
}

func (s linearIssueSource) EpicID() workItemRef {
	return declaredWorkItemException(linearIssueSourceKind, workItemFieldEpicID)
}

func decodeLinearTeamItem(raw json.RawMessage) (linearTeamPayload, error) {
	var item linearTeamPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearCycleItem(raw json.RawMessage) (linearCyclePayload, error) {
	var item linearCyclePayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearLabelItem(raw json.RawMessage) (linearLabelPayload, error) {
	var item linearLabelPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearAttachmentItem(raw json.RawMessage) (linearAttachmentPayload, error) {
	var item linearAttachmentPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearHistoryItem(raw json.RawMessage) (linearHistoryEntry, error) {
	var item linearHistoryEntry
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearRelationItem(raw json.RawMessage) (linearRelationPayload, error) {
	var item linearRelationPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearCommentItem(raw json.RawMessage) (linearCommentPayload, error) {
	var item linearCommentPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}

func decodeLinearIssueItem(raw json.RawMessage) (linearWorkItemPayload, error) {
	var item linearWorkItemPayload
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, providerfoundation.ErrNormalizationInvalid
	}
	return item, nil
}
