package providersync

import (
	"encoding/json"
	"errors"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"log/slog"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/workitemmetrics"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
	"github.com/google/uuid"
)

// GitLab's work-item provider batch owns the six raw fact projections below.
// The row shapes intentionally reuse the direct work-graph projection already
// proven against ClickHouse for GitHub.  Provider-specific collection and
// normalization remain here; the shared sink projection prevents a second
// implementation of column order, null coercion, and FINAL readback.
type gitlabWorkItemRow = githubWorkItemRow
type gitlabWorkItemTransitionRow = githubWorkItemTransitionRow
type gitlabWorkItemDependencyRow = githubWorkItemDependencyRow
type gitlabWorkItemReopenRow = githubWorkItemReopenRow
type gitlabWorkItemInteractionRow = githubWorkItemInteractionRow
type gitlabSprintRow = githubSprintRow
type gitlabAIAttributionRow = githubAIAttributionRow

type gitlabWorkItemRows struct {
	WorkItems         []gitlabWorkItemRow
	StatusTransitions []gitlabWorkItemTransitionRow
	Dependencies      []gitlabWorkItemDependencyRow
	ReopenEvents      []gitlabWorkItemReopenRow
	Interactions      []gitlabWorkItemInteractionRow
	Sprints           []gitlabSprintRow
	AIAttributions    []gitlabAIAttributionRow
}

type gitlabWorkItemUserPayload struct {
	Email    *string `json:"email"`
	Username *string `json:"username"`
	Name     *string `json:"name"`
	Bot      bool    `json:"bot"`
}

func (m gitlabIssueMilestonePayload) isGroupMilestone() bool {
	id := m.GroupID.String()
	return id != "" && id != "0"
}

func countGroupMilestones(milestones []gitlabIssueMilestonePayload) int {
	count := 0
	for _, milestone := range milestones {
		if milestone.isGroupMilestone() {
			count++
		}
	}
	return count
}

type gitlabIssueMilestonePayload struct {
	ID        json.Number `json:"id"`
	Title     string      `json:"title"`
	State     string      `json:"state"`
	StartDate *string     `json:"start_date"`
	DueDate   *string     `json:"due_date"`
	// GroupID is set on a group milestone (an ancestor group's, listed with
	// include_ancestors); WebURL names that group.
	GroupID json.Number `json:"group_id"`
	WebURL  string      `json:"web_url"`
}

type gitlabIssueWorkItemPayload struct {
	IID               int                          `json:"iid"`
	Title             string                       `json:"title"`
	Description       *string                      `json:"description"`
	DescriptionStated bool                         `json:"-"`
	State             string                       `json:"state"`
	CreatedAt         *string                      `json:"created_at"`
	UpdatedAt         *string                      `json:"updated_at"`
	ClosedAt          *string                      `json:"closed_at"`
	Labels            []string                     `json:"labels"`
	Assignees         []gitlabWorkItemUserPayload  `json:"assignees"`
	Author            *gitlabWorkItemUserPayload   `json:"author"`
	WebURL            *string                      `json:"web_url"`
	URL               *string                      `json:"url"`
	Weight            *float64                     `json:"weight"`
	Milestone         *gitlabIssueMilestonePayload `json:"milestone"`
	DueDate           *string                      `json:"due_date"`
	// Epic is the issue's epic (GitLab Premium/Ultimate); absent otherwise.
	Epic *gitlabIssueEpicPayload `json:"epic"`
	// HierarchyParent is the "<path>#<iid>" key of the work-item hierarchy
	// parent, read by the GraphQL pass (the REST issue has no parent field).
	HierarchyParent string `json:"-"`
}

func (payload *gitlabIssueWorkItemPayload) UnmarshalJSON(raw []byte) error {
	type plain gitlabIssueWorkItemPayload
	if err := json.Unmarshal(raw, (*plain)(payload)); err != nil {
		return err
	}
	payload.DescriptionStated = jsonKeyPresent(raw, "description")
	return nil
}

// withFetchEpics is the issue payload a route reads under Python's
// GITLAB_FETCH_EPICS flag (default on): off, the issue is never linked to its
// epic (providers/gitlab/provider.py:263).
func (payload gitlabIssueWorkItemPayload) withFetchEpics(fetchEpics bool) gitlabIssueWorkItemPayload {
	if !fetchEpics {
		payload.Epic = nil
	}
	return payload
}

func (payload gitlabIssueWorkItemPayload) withHierarchyParent(key string) gitlabIssueWorkItemPayload {
	payload.HierarchyParent = key
	return payload
}

// gitlabIssueEpicPayload keeps the two epic keys raw, because Python formats
// whatever scalar the API sent (build_epic_id_for_issue).
type gitlabIssueEpicPayload struct {
	IID     json.RawMessage `json:"iid"`
	GroupID json.RawMessage `json:"group_id"`
}

// gitlabEpicPayload is a group epic as GET /groups/:id/epics answers it
// (Premium/Ultimate). The parent keys stay raw: Python formats whatever scalar
// the API sent (gitlab_epic_to_work_item).
type gitlabEpicPayload struct {
	IID               json.RawMessage            `json:"iid"`
	Title             string                     `json:"title"`
	Description       *string                    `json:"description"`
	DescriptionStated bool                       `json:"-"`
	State             string                     `json:"state"`
	CreatedAt         *string                    `json:"created_at"`
	UpdatedAt         *string                    `json:"updated_at"`
	ClosedAt          *string                    `json:"closed_at"`
	StartDate         *string                    `json:"start_date"`
	DueDate           *string                    `json:"due_date"`
	Labels            []string                   `json:"labels"`
	Author            *gitlabWorkItemUserPayload `json:"author"`
	WebURL            *string                    `json:"web_url"`
	URL               *string                    `json:"url"`
	ParentID          json.RawMessage            `json:"parent_id"`
	ParentIID         json.RawMessage            `json:"parent_iid"`
}

func (payload *gitlabEpicPayload) UnmarshalJSON(raw []byte) error {
	type plain gitlabEpicPayload
	if err := json.Unmarshal(raw, (*plain)(payload)); err != nil {
		return err
	}
	payload.DescriptionStated = jsonKeyPresent(raw, "description")
	return nil
}

type gitlabMergeRequestWorkItemPayload struct {
	IID               int                          `json:"iid"`
	Title             string                       `json:"title"`
	Description       *string                      `json:"description"`
	DescriptionStated bool                         `json:"-"`
	State             string                       `json:"state"`
	CreatedAt         *string                      `json:"created_at"`
	UpdatedAt         *string                      `json:"updated_at"`
	ClosedAt          *string                      `json:"closed_at"`
	MergedAt          *string                      `json:"merged_at"`
	Labels            []string                     `json:"labels"`
	Assignees         []gitlabWorkItemUserPayload  `json:"assignees"`
	Author            *gitlabWorkItemUserPayload   `json:"author"`
	WebURL            *string                      `json:"web_url"`
	URL               *string                      `json:"url"`
	Weight            *float64                     `json:"weight"`
	Milestone         *gitlabIssueMilestonePayload `json:"milestone"`
	SourceBranch      string                       `json:"source_branch"`
}

func (payload *gitlabMergeRequestWorkItemPayload) UnmarshalJSON(raw []byte) error {
	type plain gitlabMergeRequestWorkItemPayload
	if err := json.Unmarshal(raw, (*plain)(payload)); err != nil {
		return err
	}
	payload.DescriptionStated = jsonKeyPresent(raw, "description")
	return nil
}

type gitlabLabelEventPayload struct {
	Action    string  `json:"action"`
	CreatedAt *string `json:"created_at"`
	Label     struct {
		Name string `json:"name"`
	} `json:"label"`
	LabelName string `json:"label_name"`
}

type gitlabStateEventPayload struct {
	State     string                     `json:"state"`
	CreatedAt *string                    `json:"created_at"`
	User      *gitlabWorkItemUserPayload `json:"user"`
}

type gitlabNotePayload struct {
	ID        any                        `json:"id"`
	System    bool                       `json:"system"`
	Body      string                     `json:"body"`
	CreatedAt *string                    `json:"created_at"`
	Author    *gitlabWorkItemUserPayload `json:"author"`
}

type gitlabIssueLinkPayload struct {
	LinkType   string      `json:"link_type"`
	IID        json.Number `json:"iid"`
	References struct {
		Full string `json:"full"`
	} `json:"references"`
	// LinkCreatedAt is when the link was made at gitlab (the issue links
	// API's link_created_at): the relation's start (CHAOS-8578).
	LinkCreatedAt *string `json:"link_created_at"`
}

// targetWorkItemID is the linked issue's work-item id from its references.full, never completed from the source issue's
// project; ok is false for an entry without a usable reference (an unsupported shape).
func (link gitlabIssueLinkPayload) targetWorkItemID() (string, bool) {
	reference, err := parseGitLabReference(link.References.Full, gitlabIssueMarker)
	if err != nil || link.IID.String() != strconv.FormatUint(uint64(reference.IID), 10) {
		return "", false
	}
	return "gitlab:" + reference.Path + "#" + strconv.FormatUint(uint64(reference.IID), 10), true
}

// gitlabClosingMergeRequestPayload is one entry of GET /projects/:id/issues/:iid/closed_by: a merge request that closes
// the issue on merge (closing keyword in its description or title; GitLab's own statement of the link).
type gitlabClosingMergeRequestPayload struct {
	IID        json.Number `json:"iid"`
	References struct {
		Full string `json:"full"`
	} `json:"references"`
}

// reference parses the entry's references.full as a merge-request reference and requires the iid field to agree with it.
// Anything less is an answer-shape change, never a guess.
func (payload gitlabClosingMergeRequestPayload) reference() (gitlabReference, bool) {
	reference, err := parseGitLabReference(payload.References.Full, gitlabMergeRequestMarker)
	if err != nil || payload.IID.String() != strconv.FormatUint(uint64(reference.IID), 10) {
		return gitlabReference{}, false
	}
	return reference, true
}

type gitlabIdentityResolver func(gitlabWorkItemUserPayload) string

func resolveGitLabWorkItemIdentity(
	user gitlabWorkItemUserPayload,
	resolver gitlabIdentityResolver,
) string {
	if resolver != nil {
		return resolver(user)
	}
	if user.Email != nil && strings.TrimSpace(*user.Email) != "" {
		return strings.ToLower(strings.TrimSpace(*user.Email))
	}
	if user.Username != nil && strings.TrimSpace(*user.Username) != "" {
		return "gitlab:" + strings.TrimSpace(*user.Username)
	}
	if user.Name != nil && strings.TrimSpace(*user.Name) != "" {
		return strings.TrimSpace(*user.Name)
	}
	return "unknown"
}

func parseGitLabWorkItemTime(value *string) *time.Time {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil
	}
	raw := strings.TrimSpace(*value)
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		parsed, err = time.Parse("2006-01-02", raw)
		if err != nil {
			return nil
		}
	}
	parsed = parsed.UTC()
	return &parsed
}

func gitlabWorkItemLabels(labels []string) []string {
	result := make([]string, 0, len(labels))
	for _, label := range labels {
		// Python's `[str(lbl) for lbl in labels if lbl]` keeps whitespace and
		// preserves provider order; only an actually empty value is omitted.
		if label != "" {
			result = append(result, label)
		}
	}
	return result
}

func normalizeGitLabIssueWorkItem(
	claim Claim,
	fullName, identityPath, catalogProjectID string,
	repoID uuid.UUID,
	payload gitlabIssueWorkItemPayload,
	labelEvents []gitlabLabelEventPayload,
	stateEvents []gitlabStateEventPayload,
	statusMapping *StatusMapping,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) (gitlabWorkItemRow, []gitlabWorkItemTransitionRow, error) {
	if claim.Validate() != nil || claim.Provider != "gitlab" || claim.Dataset != "work-items" ||
		strings.TrimSpace(fullName) == "" || strings.TrimSpace(identityPath) == "" || strings.TrimSpace(catalogProjectID) == "" || repoID == uuid.Nil || payload.IID < 1 ||
		strings.TrimSpace(payload.Title) == "" || statusMapping == nil || normalizedAt.IsZero() {
		return gitlabWorkItemRow{}, nil, ErrInvalidConfiguration
	}
	createdAt := parseGitLabWorkItemTime(payload.CreatedAt)
	if createdAt == nil {
		fallback := normalizedAt.UTC()
		createdAt = &fallback
	}
	updatedAt := parseGitLabWorkItemTime(payload.UpdatedAt)
	if updatedAt == nil {
		copy := *createdAt
		updatedAt = &copy
	}
	closedAt := parseGitLabWorkItemTime(payload.ClosedAt)
	labels := gitlabWorkItemLabels(payload.Labels)
	status := statusMapping.NormalizeStatus("gitlab", "", labels, payload.State)
	typeValue := statusMapping.NormalizeType("gitlab", "", labels)
	assignees := make([]string, 0, len(payload.Assignees))
	for _, user := range payload.Assignees {
		identity := resolveGitLabWorkItemIdentity(user, resolveIdentity)
		if identity != "" && identity != "unknown" {
			assignees = append(assignees, identity)
		}
	}
	var reporter *string
	if payload.Author != nil {
		identity := resolveGitLabWorkItemIdentity(*payload.Author, resolveIdentity)
		if identity != "" && identity != "unknown" {
			reporter = &identity
		}
	}
	urlValue := payload.WebURL
	if urlValue == nil || *urlValue == "" {
		urlValue = payload.URL
	}
	description := statedWorkItemDescription(payload.Description, payload.DescriptionStated)
	var milestoneID, milestoneName *string
	if payload.Milestone != nil {
		if id := payload.Milestone.ID.String(); id != "" && id != "0" {
			milestoneID = &id
		}
		name := payload.Milestone.Title
		milestoneName = &name
	}
	// The id carries the path the repository identity was minted from, so a
	// renamed project keeps it (CHAOS-3383); project_id stays the current path.
	workItemID := "gitlab:" + identityPath + "#" + strconv.Itoa(payload.IID)
	transitions, labelAdds := normalizeGitLabIssueTransitions(
		claim, workItemID, labelEvents, stateEvents, payload.State, createdAt.UTC(), statusMapping, resolveIdentity, normalizedAt,
	)
	// started_at/completed_at keep reading the label adds only: a reopened
	// issue must not gain completed_at from an earlier state close.
	startedAt, completedAt := gitlabWorkItemLifecycle(labelAdds, closedAt)
	// Python's provider enriches every issue with the label priority right
	// after gitlab_issue_to_work_item (providers/gitlab/provider.py:261).
	priority, serviceClass := gitlabPriorityFromLabels(labels)
	row, err := buildWorkItemRow(claim, gitlabWorkItemSource{
		kind: gitlabIssueSourceKind, workItemID: workItemID, fullName: fullName, epic: payload.Epic,
		hierarchyParent: payload.HierarchyParent, title: payload.Title, typeName: typeValue, status: status,
		statusRaw: nullableString(payload.State), description: description, repoID: &repoID,
		projectID: stringPointer(catalogProjectID), projectKey: stringPointer(identityPath), assignees: assignees, reporter: reporter,
		createdAt: createdAt.UTC(), updatedAt: updatedAt.UTC(), startedAt: startedAt,
		completedAt: completedAt, closedAt: closedAt, labels: labels, storyPoints: payload.Weight,
		sprintID: milestoneID, sprintName: milestoneName, url: urlValue,
		priorityRaw: priority, serviceClass: serviceClass,
		dueAt: parseGitLabWorkItemTime(payload.DueDate),
	}, normalizedAt)
	if err != nil {
		return gitlabWorkItemRow{}, nil, err
	}
	return row, transitions, nil
}

// normalizeGitLabEpicWorkItem mirrors gitlab_epic_to_work_item
// (providers/gitlab/normalize.py:655): a group epic is a work item of type
// "epic" with the id "gitlab:<group>:epic:<iid>", the group path as its
// project_id, no repository and no project key, and its parent epic (parent_id,
// else parent_iid) as epic_id. Transitions come from the epic's resource state
// events only: closed is done, opened and reopened are todo.
func normalizeGitLabEpicWorkItem(
	claim Claim,
	groupPath string,
	payload gitlabEpicPayload,
	stateEvents []gitlabStateEventPayload,
	statusMapping *StatusMapping,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) (gitlabWorkItemRow, []gitlabWorkItemTransitionRow, []gitlabWorkItemReopenRow, error) {
	iidText, _, _ := pythonJSONScalar(payload.IID)
	iid, iidErr := strconv.Atoi(iidText)
	if claim.Validate() != nil || claim.Provider != "gitlab" || claim.Dataset != "work-items" ||
		strings.TrimSpace(groupPath) == "" || iidErr != nil || iid < 1 ||
		strings.TrimSpace(payload.Title) == "" || statusMapping == nil || normalizedAt.IsZero() {
		return gitlabWorkItemRow{}, nil, nil, ErrInvalidConfiguration
	}
	createdAt := parseGitLabWorkItemTime(payload.CreatedAt)
	if createdAt == nil {
		fallback := normalizedAt.UTC()
		createdAt = &fallback
	}
	updatedAt := parseGitLabWorkItemTime(payload.UpdatedAt)
	if updatedAt == nil {
		copy := *createdAt
		updatedAt = &copy
	}
	closedAt := parseGitLabWorkItemTime(payload.ClosedAt)
	labels := gitlabWorkItemLabels(payload.Labels)
	status := statusMapping.NormalizeStatus("gitlab", "", labels, payload.State)
	var reporter *string
	if payload.Author != nil {
		identity := resolveGitLabWorkItemIdentity(*payload.Author, resolveIdentity)
		if identity != "" && identity != "unknown" {
			reporter = &identity
		}
	}
	urlValue := payload.WebURL
	if urlValue == nil || *urlValue == "" {
		urlValue = payload.URL
	}
	description := statedWorkItemDescription(payload.Description, payload.DescriptionStated)
	priority, serviceClass := gitlabPriorityFromLabels(labels)
	parentKey := ""
	if text, _, truthy := pythonJSONScalar(payload.ParentID); truthy {
		parentKey = text
	} else if text, _, truthy := pythonJSONScalar(payload.ParentIID); truthy {
		parentKey = text
	}
	workItemID := "gitlab:" + groupPath + ":epic:" + strconv.Itoa(iid)
	row, err := buildWorkItemRow(claim, gitlabWorkItemSource{
		kind: gitlabEpicSourceKind, workItemID: workItemID, title: payload.Title, typeName: "epic", status: status,
		statusRaw: nullableString(payload.State), description: description,
		projectID: stringPointer(groupPath), assignees: []string{}, reporter: reporter,
		createdAt: createdAt.UTC(), updatedAt: updatedAt.UTC(), startedAt: parseGitLabWorkItemTime(payload.StartDate),
		completedAt: closedAt, closedAt: closedAt, labels: labels, url: urlValue,
		priorityRaw: priority, serviceClass: serviceClass, dueAt: parseGitLabWorkItemTime(payload.DueDate),
		epicParentRef: epicParentRef(groupPath, parentKey),
	}, normalizedAt)
	if err != nil {
		return gitlabWorkItemRow{}, nil, nil, err
	}
	transitions := normalizeGitLabEpicStateEvents(claim, row.WorkItemID, stateEvents, createdAt.UTC(), resolveIdentity, normalizedAt)
	reopens := normalizeGitLabIssueReopens(claim, row.WorkItemID, stateEvents, resolveIdentity, normalizedAt)
	return row, transitions, reopens, nil
}

func epicParentRef(groupPath, parentKey string) string {
	if parentKey == "" {
		return ""
	}
	return groupPath + ":epic:" + parentKey
}

// normalizeGitLabEpicStateEvents is gitlab_epic_to_work_item's transition loop:
// events by time; closed is done, opened and reopened are todo, any other state
// is skipped; the first from-status is "unknown".
func normalizeGitLabEpicStateEvents(
	claim Claim,
	workItemID string,
	events []gitlabStateEventPayload,
	createdAt time.Time,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) []gitlabWorkItemTransitionRow {
	sorted := append([]gitlabStateEventPayload(nil), events...)
	sort.SliceStable(sorted, func(left, right int) bool {
		return gitlabEventTime(sorted[left].CreatedAt).Before(gitlabEventTime(sorted[right].CreatedAt))
	})
	transitions := make([]gitlabWorkItemTransitionRow, 0, len(sorted))
	previous := "unknown"
	for _, event := range sorted {
		state := strings.ToLower(strings.TrimSpace(event.State))
		toStatus := ""
		switch state {
		case "closed":
			toStatus = "done"
		case "opened", "reopened":
			toStatus = "todo"
		default:
			continue
		}
		occurred := parseGitLabWorkItemTime(event.CreatedAt)
		if occurred == nil {
			occurred = &createdAt
		}
		var actor *string
		if event.User != nil {
			identity := resolveGitLabWorkItemIdentity(*event.User, resolveIdentity)
			if identity != "" && identity != "unknown" {
				actor = &identity
			}
		}
		transition := gitlabWorkItemTransitionRow{
			WorkItemID: workItemID, Provider: "gitlab", OccurredAt: occurred.UTC(),
			FromStatusRaw: nil, ToStatusRaw: stringPointer(state), FromStatus: previous,
			ToStatus: toStatus, Actor: actor, OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
		}
		if validateGitLabTransitionRow(transition, claim) == nil {
			transitions = append(transitions, transition)
		}
		previous = toStatus
	}
	return transitions
}

// normalizeGitLabIssueTransitions folds an issue's resource label events and
// resource state events by time. A label add keeps the single-label mapping. A
// remove of a status-mapped label and a state event emit a row only when the
// folded item status (labels first, then state, as the work item row) changes. The
// second result holds the label-add rows alone. Nil stateEvents means state
// history was not fetched: the fold then reads the issue's current state.
func normalizeGitLabIssueTransitions(
	claim Claim,
	workItemID string,
	labelEvents []gitlabLabelEventPayload,
	stateEvents []gitlabStateEventPayload,
	currentState string,
	createdAt time.Time,
	statusMapping *StatusMapping,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) ([]gitlabWorkItemTransitionRow, []gitlabWorkItemTransitionRow) {
	type issueEvent struct {
		createdAt *string
		label     *gitlabLabelEventPayload
		state     *gitlabStateEventPayload
	}
	events := make([]issueEvent, 0, len(labelEvents)+len(stateEvents))
	for index := range labelEvents {
		events = append(events, issueEvent{createdAt: labelEvents[index].CreatedAt, label: &labelEvents[index]})
	}
	for index := range stateEvents {
		events = append(events, issueEvent{createdAt: stateEvents[index].CreatedAt, state: &stateEvents[index]})
	}
	sort.SliceStable(events, func(left, right int) bool {
		return gitlabEventTime(events[left].createdAt).Before(gitlabEventTime(events[right].createdAt))
	})
	transitions := make([]gitlabWorkItemTransitionRow, 0, len(events))
	labelAdds := make([]gitlabWorkItemTransitionRow, 0, len(labelEvents))
	previous := "unknown"
	issueState := "opened"
	if stateEvents == nil && strings.EqualFold(strings.TrimSpace(currentState), "closed") {
		issueState = "closed"
	}
	statusLabels := []string{}
	for _, event := range events {
		toStatus, toRaw := "", ""
		labelAdd := false
		var actor *string
		if event.label != nil {
			action := strings.ToLower(strings.TrimSpace(event.label.Action))
			labelName := event.label.Label.Name
			if labelName == "" {
				labelName = event.label.LabelName
			}
			if labelName == "" {
				continue
			}
			mapped := statusMapping.NormalizeStatus("gitlab", "", []string{labelName}, "")
			if mapped == "unknown" {
				continue
			}
			switch action {
			case "add":
				statusLabels = append(statusLabels, labelName)
				toStatus, toRaw, labelAdd = mapped, labelName, true
			case "remove":
				before := statusMapping.NormalizeStatus("gitlab", "", statusLabels, issueState)
				statusLabels = removeWorkItemLabel(statusLabels, labelName, normKey)
				toStatus, toRaw = statusMapping.NormalizeStatus("gitlab", "", statusLabels, issueState), "unlabeled:"+labelName
				if toStatus == before {
					continue
				}
			default:
				continue
			}
		} else {
			state := strings.ToLower(strings.TrimSpace(event.state.State))
			before := statusMapping.NormalizeStatus("gitlab", "", statusLabels, issueState)
			switch state {
			case "closed":
				issueState = "closed"
			case "opened", "reopened":
				issueState = "opened"
			default:
				continue
			}
			toStatus, toRaw = statusMapping.NormalizeStatus("gitlab", "", statusLabels, issueState), state
			if toStatus == before {
				continue
			}
			if event.state.User != nil {
				identity := resolveGitLabWorkItemIdentity(*event.state.User, resolveIdentity)
				if identity != "" && identity != "unknown" {
					actor = &identity
				}
			}
		}
		occurred := parseGitLabWorkItemTime(event.createdAt)
		if occurred == nil {
			occurred = &createdAt
		}
		row := gitlabWorkItemTransitionRow{
			WorkItemID: workItemID, Provider: "gitlab", OccurredAt: occurred.UTC(),
			FromStatusRaw: nil, ToStatusRaw: stringPointer(toRaw), FromStatus: previous,
			ToStatus: toStatus, Actor: actor, OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
		}
		if validateGitLabTransitionRow(row, claim) == nil {
			transitions = append(transitions, row)
			if labelAdd {
				labelAdds = append(labelAdds, row)
			}
		}
		previous = toStatus
	}
	return transitions, labelAdds
}

func normalizeGitLabMergeRequestWorkItem(
	claim Claim,
	fullName, identityPath, catalogProjectID string,
	repoID uuid.UUID,
	payload gitlabMergeRequestWorkItemPayload,
	stateEvents []gitlabStateEventPayload,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) (gitlabWorkItemRow, []gitlabWorkItemTransitionRow, []gitlabWorkItemReopenRow, error) {
	if claim.Validate() != nil || claim.Provider != "gitlab" || claim.Dataset != "work-items" ||
		strings.TrimSpace(fullName) == "" || strings.TrimSpace(identityPath) == "" || strings.TrimSpace(catalogProjectID) == "" || repoID == uuid.Nil || payload.IID < 1 ||
		strings.TrimSpace(payload.Title) == "" || normalizedAt.IsZero() {
		return gitlabWorkItemRow{}, nil, nil, ErrInvalidConfiguration
	}
	createdAt := parseGitLabWorkItemTime(payload.CreatedAt)
	if createdAt == nil {
		fallback := normalizedAt.UTC()
		createdAt = &fallback
	}
	updatedAt := parseGitLabWorkItemTime(payload.UpdatedAt)
	if updatedAt == nil {
		copy := *createdAt
		updatedAt = &copy
	}
	mergedAt := parseGitLabWorkItemTime(payload.MergedAt)
	closedAt := parseGitLabWorkItemTime(payload.ClosedAt)
	labels := gitlabWorkItemLabels(payload.Labels)
	statusRaw := payload.State
	status := "unknown"
	switch statusRaw {
	case "merged":
		status = "done"
	case "closed":
		status = "canceled"
	case "opened":
		status = "in_progress"
	}
	assignees := make([]string, 0, len(payload.Assignees))
	for _, user := range payload.Assignees {
		identity := resolveGitLabWorkItemIdentity(user, resolveIdentity)
		if identity != "" && identity != "unknown" {
			assignees = append(assignees, identity)
		}
	}
	var reporter *string
	if payload.Author != nil {
		identity := resolveGitLabWorkItemIdentity(*payload.Author, resolveIdentity)
		if identity != "" && identity != "unknown" {
			reporter = &identity
		}
	}
	urlValue := payload.WebURL
	if urlValue == nil || *urlValue == "" {
		urlValue = payload.URL
	}
	description := statedWorkItemDescription(payload.Description, payload.DescriptionStated)
	var milestoneID, milestoneName *string
	if payload.Milestone != nil {
		if id := payload.Milestone.ID.String(); id != "" && id != "0" {
			milestoneID = &id
		}
		name := payload.Milestone.Title
		milestoneName = &name
	}
	priority, serviceClass := gitlabPriorityFromLabels(labels)
	completedAt := mergedAt
	if completedAt == nil {
		completedAt = closedAt
	}
	closedValue := closedAt
	if closedValue == nil {
		closedValue = mergedAt
	}
	row, err := buildWorkItemRow(claim, gitlabWorkItemSource{
		kind:       gitlabMergeRequestSourceKind,
		workItemID: "gitlab:" + identityPath + "!" + strconv.Itoa(payload.IID),
		title:      payload.Title, typeName: "merge_request", status: status,
		statusRaw: nullableString(statusRaw), description: description, repoID: &repoID,
		projectID: stringPointer(catalogProjectID), projectKey: stringPointer(identityPath), assignees: assignees, reporter: reporter,
		createdAt: createdAt.UTC(), updatedAt: updatedAt.UTC(), startedAt: createdAt,
		completedAt: completedAt, closedAt: closedValue, labels: labels,
		storyPoints: payload.Weight, sprintID: milestoneID, sprintName: milestoneName,
		url: urlValue, priorityRaw: priority, serviceClass: serviceClass,
	}, normalizedAt)
	if err != nil {
		return gitlabWorkItemRow{}, nil, nil, err
	}
	transitions, reopens := normalizeGitLabMRStateEvents(
		claim, row.WorkItemID, stateEvents, createdAt.UTC(), resolveIdentity, normalizedAt,
	)
	return row, transitions, reopens, nil
}

// normalizeGitLabMRAIAttributions mirrors gitlab_mr_ai_attributions at the
// same provider-normalization boundary that still owns the original merge
// request payload. The six raw ClickHouse facts deliberately do not retain
// source_branch or author.bot, so postponing this producer until the derived
// compute boundary would lose authoritative signals.
func normalizeGitLabMRAIAttributions(
	claim Claim,
	repoID uuid.UUID,
	payload gitlabMergeRequestWorkItemPayload,
	normalizedAt time.Time,
) ([]gitlabAIAttributionRow, error) {
	if claim.Validate() != nil || claim.Provider != "gitlab" ||
		!isGitLabAIAttributionDataset(claim.Dataset) || repoID == uuid.Nil || payload.IID < 1 ||
		normalizedAt.IsZero() {
		return nil, ErrInvalidConfiguration
	}
	pull := githubPullRequestWorkItemPayload{}
	pull.Number = payload.IID
	pull.Body = payload.Description
	pull.BodyStated = payload.DescriptionStated
	pull.CreatedAt = payload.CreatedAt
	if parseGitLabWorkItemTime(pull.CreatedAt) == nil {
		pull.CreatedAt = payload.UpdatedAt
	}
	pull.UpdatedAt = payload.UpdatedAt
	pull.Head.Ref = payload.SourceBranch
	pull.Labels = make([]githubWorkItemLabelPayload, 0, len(payload.Labels))
	for _, label := range payload.Labels {
		if label != "" {
			pull.Labels = append(pull.Labels, githubWorkItemLabelPayload{Name: label})
		}
	}
	if payload.Author != nil {
		user := githubWorkItemUserPayload{Login: payload.Author.Username}
		if payload.Author.Bot {
			user.Type = stringPointer("Bot")
		}
		pull.User = &user
	}
	rows, err := detectGitHubPullRequestAttributions(claim, repoID, pull, normalizedAt)
	if err != nil {
		return nil, err
	}
	for index := range rows {
		rows[index].Provider = "gitlab"
		if err := validateGitLabAIAttributionRow(rows[index], claim); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// isGitLabAIAttributionDataset names the two datasets that carry merge-request
// attribution: work-items (merge requests as work items) and the PR-social
// unit, whose list response holds the same detector inputs.
func isGitLabAIAttributionDataset(dataset string) bool {
	return dataset == "work-items" || isPRSocialDataset(dataset)
}

func validateGitLabAIAttributionRow(row gitlabAIAttributionRow, claim Claim) error {
	if claim.Provider != "gitlab" || !isGitLabAIAttributionDataset(claim.Dataset) ||
		row.RecordID == uuid.Nil || row.OrgID == uuid.Nil || row.OrgID.String() != claim.OrgID ||
		row.Provider != "gitlab" || row.SubjectType != "pull_request" || row.SubjectID == "" ||
		row.RepoID == nil || *row.RepoID == uuid.Nil || row.Kind == "" || row.Source == "" ||
		row.Confidence < 0 || row.Confidence > 1 || row.Evidence == nil ||
		row.ObservedAt.IsZero() || row.IngestedAt.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func normalizeGitLabMRStateEvents(
	claim Claim,
	workItemID string,
	events []gitlabStateEventPayload,
	createdAt time.Time,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) ([]gitlabWorkItemTransitionRow, []gitlabWorkItemReopenRow) {
	sorted := append([]gitlabStateEventPayload(nil), events...)
	sort.SliceStable(sorted, func(left, right int) bool {
		return gitlabEventTime(sorted[left].CreatedAt).Before(gitlabEventTime(sorted[right].CreatedAt))
	})
	transitions := make([]gitlabWorkItemTransitionRow, 0, len(sorted))
	reopens := make([]gitlabWorkItemReopenRow, 0)
	previous := "unknown"
	for _, event := range sorted {
		state := strings.ToLower(strings.TrimSpace(event.State))
		toStatus := ""
		switch state {
		case "merged":
			toStatus = "done"
		case "closed":
			toStatus = "canceled"
		case "opened", "reopened":
			toStatus = "in_progress"
		default:
			continue
		}
		occurred := parseGitLabWorkItemTime(event.CreatedAt)
		if occurred == nil {
			occurred = &createdAt
		}
		var actor *string
		if event.User != nil {
			identity := resolveGitLabWorkItemIdentity(*event.User, resolveIdentity)
			if identity != "" && identity != "unknown" {
				actor = &identity
			}
		}
		transition := gitlabWorkItemTransitionRow{
			WorkItemID: workItemID, Provider: "gitlab", OccurredAt: occurred.UTC(),
			FromStatusRaw: nil, ToStatusRaw: stringPointer(state), FromStatus: previous,
			ToStatus: toStatus, Actor: actor, OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
		}
		if validateGitLabTransitionRow(transition, claim) == nil {
			transitions = append(transitions, transition)
		}
		if state == "reopened" {
			reopen := gitlabWorkItemReopenRow{
				WorkItemID: workItemID, OccurredAt: occurred.UTC(), FromStatus: "done",
				ToStatus: "in_progress", FromStatusRaw: stringPointer("closed"),
				ToStatusRaw: stringPointer("reopened"), Actor: actor,
				OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
			}
			if validateGitLabReopenRow(reopen, claim) == nil {
				reopens = append(reopens, reopen)
			}
		}
		previous = toStatus
	}
	return transitions, reopens
}

func normalizeGitLabIssueReopens(
	claim Claim,
	workItemID string,
	events []gitlabStateEventPayload,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) []gitlabWorkItemReopenRow {
	rows := make([]gitlabWorkItemReopenRow, 0)
	for _, event := range events {
		if strings.ToLower(strings.TrimSpace(event.State)) != "reopened" {
			continue
		}
		occurred := parseGitLabWorkItemTime(event.CreatedAt)
		if occurred == nil {
			continue
		}
		var actor *string
		if event.User != nil {
			identity := resolveGitLabWorkItemIdentity(*event.User, resolveIdentity)
			if identity != "" && identity != "unknown" {
				actor = &identity
			}
		}
		row := gitlabWorkItemReopenRow{
			WorkItemID: workItemID, OccurredAt: occurred.UTC(), FromStatus: "done",
			ToStatus: "in_progress", FromStatusRaw: stringPointer("closed"),
			ToStatusRaw: stringPointer("reopened"), Actor: actor,
			OrgID: claim.OrgID, LastSynced: normalizedAt.UTC(),
		}
		if validateGitLabReopenRow(row, claim) == nil {
			rows = append(rows, row)
		}
	}
	return rows
}

func normalizeGitLabNotes(
	claim Claim,
	workItemID string,
	notes []gitlabNotePayload,
	resolveIdentity gitlabIdentityResolver,
	normalizedAt time.Time,
) []gitlabWorkItemInteractionRow {
	rows := make([]gitlabWorkItemInteractionRow, 0, len(notes))
	for _, note := range notes {
		if note.System {
			continue
		}
		id := interactionIDFrom(note.ID)
		if id == "" {
			skipInteractionWithoutID("gitlab", claim.OrgID, workItemID)
			continue
		}
		occurred := parseGitLabWorkItemTime(note.CreatedAt)
		if occurred == nil {
			continue
		}
		var actor *string
		if note.Author != nil {
			identity := resolveGitLabWorkItemIdentity(*note.Author, resolveIdentity)
			if identity != "" && identity != "unknown" {
				actor = &identity
			}
		}
		row := gitlabWorkItemInteractionRow{
			WorkItemID: workItemID, Provider: "gitlab", InteractionType: "comment",
			OccurredAt: occurred.UTC(), Actor: actor, BodyLength: utf8.RuneCountInString(note.Body),
			LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID, InteractionID: id,
		}
		if validateGitLabInteractionRow(row, claim) == nil {
			rows = append(rows, row)
		}
	}
	return rows
}

// gitlabMilestoneSprintID is the sprints row key of a project milestone: the
// project's full path and the milestone's own id. The project catalog names
// the milestone that supplied a project's target date by this same value.
func gitlabMilestoneSprintID(fullName, milestoneID string) string {
	return "gitlab:" + fullName + ":milestone:" + milestoneID
}

func normalizeGitLabSprint(
	claim Claim,
	fullName string,
	payload gitlabIssueMilestonePayload,
	normalizedAt time.Time,
) (gitlabSprintRow, error) {
	if claim.Validate() != nil || claim.Provider != "gitlab" || claim.Dataset != "work-items" ||
		strings.TrimSpace(fullName) == "" || normalizedAt.IsZero() || payload.ID.String() == "" ||
		payload.ID.String() == "0" {
		return gitlabSprintRow{}, providerfoundation.ErrInvalidScope
	}
	state := "future"
	switch strings.ToLower(strings.TrimSpace(payload.State)) {
	case "closed":
		state = "closed"
	case "active":
		state = "active"
	}
	name := payload.Title
	row := gitlabSprintRow{
		Provider: "gitlab", SprintID: gitlabMilestoneSprintID(fullName, payload.ID.String()),
		Name: &name, State: &state, StartedAt: parseGitLabWorkItemTime(payload.StartDate),
		EndedAt: parseGitLabWorkItemTime(payload.DueDate), LastSynced: normalizedAt.UTC(),
		OrgID: claim.OrgID,
	}
	if state == "closed" {
		row.CompletedAt = row.EndedAt
	}
	if err := validateGitLabSprintRow(row, claim); err != nil {
		return gitlabSprintRow{}, err
	}
	return row, nil
}

func gitlabWorkItemLifecycle(
	transitions []gitlabWorkItemTransitionRow,
	closedAt *time.Time,
) (*time.Time, *time.Time) {
	var startedAt, completedAt *time.Time
	for _, transition := range transitions {
		if startedAt == nil && transition.ToStatus == "in_progress" {
			value := transition.OccurredAt
			startedAt = &value
		}
		if completedAt == nil && (transition.ToStatus == "done" || transition.ToStatus == "canceled") {
			value := transition.OccurredAt
			completedAt = &value
			break
		}
	}
	if completedAt == nil && closedAt != nil {
		value := closedAt.UTC()
		completedAt = &value
	}
	return startedAt, completedAt
}

func gitlabEventTime(value *string) time.Time {
	parsed := parseGitLabWorkItemTime(value)
	if parsed == nil {
		return time.Unix(0, 0).UTC()
	}
	return parsed.UTC()
}

func gitlabPriorityFromLabels(labels []string) (*string, *string) {
	for _, label := range labels {
		switch strings.ToLower(strings.TrimSpace(label)) {
		case "priority::critical", "critical", "blocker", "urgent", "p0", "priority-critical", "critical-priority":
			return stringPointer("critical"), stringPointer("expedite")
		case "priority::high", "high", "p1", "priority-high", "high-priority":
			return stringPointer("high"), stringPointer("fixed_date")
		case "priority::medium", "medium", "p2", "priority-medium", "medium-priority":
			return stringPointer("medium"), stringPointer("standard")
		case "priority::low", "low", "p3", "p4", "priority-low", "low-priority":
			return stringPointer("low"), stringPointer("intangible")
		}
	}
	return nil, nil
}

var (
	gitlabIssueReferencePattern = regexp.MustCompile(`(?m)(?:^|[\s(\[{,;:"'<>])[` + "`*" + `]*([^\s#()\[\]{},;:"'<>]*)#(\d+)`)
	gitlabExternalKeyPattern    = regexp.MustCompile(`(?i)(depends\s+on|blocked\s+by|blocks|fixes|closes|resolves|relates\s+to|part\s+of|see)\s*:?\s*([A-Za-z]{2,}-\d+)\b`)
)

// normalizeGitLabClosingMergeRequests emits the PRIMARY provider-attached MR<->issue link for GitLab (CHAOS-8526), the
// counterpart of extractGitHubClosingIssueReferences: source = the MR (gitlab:<path>!<iid>, the id
// normalizeGitLabMergeRequestWorkItem mints), target = this issue, raw kind gitlab_closing_reference. The MR's own
// project path comes from references.full (an MR from another project keeps its path); an entry without it is rejected
// by the collector (gitlabClosingMergeRequestPayload.reference), never completed from the issue's project.
func normalizeGitLabClosingMergeRequests(
	claim Claim,
	issueWorkItemID string,
	mergeRequests []gitlabClosingMergeRequestPayload,
	normalizedAt time.Time,
) []gitlabWorkItemDependencyRow {
	rows := make([]gitlabWorkItemDependencyRow, 0, len(mergeRequests))
	seen := make(map[string]struct{}, len(mergeRequests))
	for _, mergeRequest := range mergeRequests {
		reference, ok := mergeRequest.reference()
		if !ok {
			continue
		}
		source := "gitlab:" + reference.Path + "!" + strconv.FormatUint(uint64(reference.IID), 10)
		if _, duplicate := seen[source]; duplicate || source == issueWorkItemID {
			continue
		}
		seen[source] = struct{}{}
		row := gitlabWorkItemDependencyRow{
			SourceWorkItemID: source, TargetWorkItemID: issueWorkItemID, RelationshipType: "relates_to",
			RelationshipTypeRaw: "gitlab_closing_reference", RelationshipSemanticsVersion: "canonical-blocks.v2",
			LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID,
		}
		if validateGitLabDependencyRow(row, claim) == nil {
			rows = append(rows, row)
		}
	}
	return rows
}

// gitlabTextRelationRaw is the raw kind of a link read from description text; a keyword appends ":<keyword>". It is
// distinct from every native /links kind ("blocks" is one), so a text row is never read as a native one.
const gitlabTextRelationRaw = "explicit_text"

func gitlabReferenceRejectClass(err error) string {
	switch {
	case errors.Is(err, errGitLabReferencePath):
		return "path"
	case errors.Is(err, errGitLabReferenceIID):
		return "iid"
	default:
		return "shape"
	}
}

func normalizeGitLabDependencies(
	claim Claim,
	workItemID string,
	fullName string,
	description string,
	links []gitlabIssueLinkPayload,
	normalizedAt time.Time,
) []gitlabWorkItemDependencyRow {
	rows := make([]gitlabWorkItemDependencyRow, 0)
	seenTargets := map[string]struct{}{}
	// writer stores which items of the row write it (CHAOS-8578): a native
	// issue link is on both issues, a description keyword or an issue key
	// only in this item's text. The raw value cannot say it: "blocks" is
	// both a link type and a keyword.
	writerOf := func(source string) string {
		if source == workItemID {
			return workitemmetrics.RelationWriterSource
		}
		return workitemmetrics.RelationWriterTarget
	}
	appendRow := func(source, target, relationship, raw, writer string, startedAt *time.Time) {
		if source == "" || target == "" || relationship == "" || raw == "" {
			return
		}
		row := gitlabWorkItemDependencyRow{
			SourceWorkItemID: source, TargetWorkItemID: target, RelationshipType: relationship,
			RelationshipTypeRaw: raw, RelationshipSemanticsVersion: "canonical-blocks.v2",
			LastSynced: normalizedAt.UTC(), OrgID: claim.OrgID,
			RelationStartedAt: startedAt, RelationWriter: &writer,
		}
		if validateGitLabDependencyRow(row, claim) == nil {
			rows = append(rows, row)
		}
	}
	for _, link := range links {
		targetID, ok := link.targetWorkItemID()
		if !ok {
			continue
		}
		if _, seen := seenTargets[targetID]; seen {
			continue
		}
		seenTargets[targetID] = struct{}{}
		linkType := strings.ToLower(strings.TrimSpace(link.LinkType))
		relationship, source, target := "relates_to", workItemID, targetID
		if linkType == "blocks" || linkType == "is_blocked_by" {
			relationship = "blocks"
			if linkType == "is_blocked_by" {
				source, target = targetID, workItemID
			}
		}
		appendRow(source, target, relationship, linkType, workitemmetrics.RelationWriterBoth, parseGitLabWorkItemTime(link.LinkCreatedAt))
	}
	rejectedReferences := map[string]int{}
	for _, match := range gitlabIssueReferencePattern.FindAllStringSubmatch(description, -1) {
		project := match[1]
		if project == "" {
			project = fullName
		}
		reference, err := parseGitLabReference(project+"#"+match[2], gitlabIssueMarker)
		if err != nil {
			rejectedReferences[gitlabReferenceRejectClass(err)]++
			continue
		}
		targetID := "gitlab:" + reference.Path + "#" + strconv.FormatUint(uint64(reference.IID), 10)
		if targetID == workItemID {
			continue
		}
		if _, seen := seenTargets[targetID]; seen {
			continue
		}
		seenTargets[targetID] = struct{}{}
		start := strings.Index(description, match[0]) - 50
		if start < 0 {
			start = 0
		}
		contextText := strings.ToLower(description[start : strings.Index(description[start:], match[0])+start+len(match[0])])
		relationship, raw, source, target := "relates_to", gitlabTextRelationRaw, workItemID, targetID
		for _, keyword := range []string{"blocked by", "is blocked by", "blocking", "blocks"} {
			if strings.Contains(contextText, keyword) {
				relationship, raw = "blocks", gitlabTextRelationRaw+":"+keyword
				if strings.Contains(keyword, "by") {
					source, target = targetID, workItemID
				}
				break
			}
		}
		appendRow(source, target, relationship, raw, writerOf(source), nil)
	}
	for class, count := range rejectedReferences {
		slog.Warn("providersync.gitlab.description_reference_rejected", "org_id", claim.OrgID, "issue", logging.ProviderText(workItemID), "reason", class, "count", count)
	}
	seenExternal := map[string]struct{}{}
	for _, match := range gitlabExternalKeyPattern.FindAllStringSubmatch(description, -1) {
		key := strings.ToUpper(strings.TrimSpace(match[2]))
		if key == "" {
			continue
		}
		if _, seen := seenExternal[key]; seen {
			continue
		}
		seenExternal[key] = struct{}{}
		relationship := "relates_to"
		switch strings.ToLower(strings.TrimSpace(match[1])) {
		case "blocks":
			relationship = "blocks"
		case "blocked by", "depends on":
			relationship = "blocked_by"
		}
		appendRow(workItemID, "extkey:"+key, relationship, "external_issue_key", workitemmetrics.RelationWriterSource, nil)
	}
	return rows
}

func validateGitLabWorkItemRow(row gitlabWorkItemRow, claim Claim) error {
	if row.Provider != "gitlab" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.WorkItemID == "" || row.RepoID == nil || *row.RepoID == uuid.Nil ||
		row.Title == "" || row.Type == "" || row.Status == "" || row.CreatedAt.IsZero() ||
		row.UpdatedAt.IsZero() || row.Assignees == nil || row.Labels == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

// validateGitLabEpicRow is validateGitLabWorkItemRow for a group epic, which
// belongs to no repository (Python writes repo_id None).
func validateGitLabEpicRow(row gitlabWorkItemRow, claim Claim) error {
	if row.Provider != "gitlab" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.WorkItemID == "" || row.RepoID != nil || row.Type != "epic" ||
		row.Title == "" || row.Status == "" || row.CreatedAt.IsZero() ||
		row.UpdatedAt.IsZero() || row.Assignees == nil || row.Labels == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateGitLabTransitionRow(row gitlabWorkItemTransitionRow, claim Claim) error {
	if row.WorkItemID == "" || row.Provider != "gitlab" || row.OccurredAt.IsZero() ||
		row.FromStatus == "" || row.ToStatus == "" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateGitLabDependencyRow(row gitlabWorkItemDependencyRow, claim Claim) error {
	if row.SourceWorkItemID == "" || row.TargetWorkItemID == "" || row.RelationshipType == "" ||
		row.RelationshipTypeRaw == "" || row.RelationshipSemanticsVersion != "canonical-blocks.v2" ||
		row.LastSynced.IsZero() || row.OrgID == "" || row.OrgID != claim.OrgID {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateGitLabReopenRow(row gitlabWorkItemReopenRow, claim Claim) error {
	if row.WorkItemID == "" || row.OccurredAt.IsZero() || row.FromStatus == "" || row.ToStatus == "" ||
		row.LastSynced.IsZero() || row.OrgID == "" || row.OrgID != claim.OrgID {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateGitLabInteractionRow(row gitlabWorkItemInteractionRow, claim Claim) error {
	if row.WorkItemID == "" || row.Provider != "gitlab" || row.InteractionType != "comment" ||
		row.OccurredAt.IsZero() || row.BodyLength < 0 || row.LastSynced.IsZero() ||
		row.InteractionID == "" || row.OrgID == "" || row.OrgID != claim.OrgID {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

func validateGitLabSprintRow(row gitlabSprintRow, claim Claim) error {
	if row.Provider != "gitlab" || row.OrgID == "" || row.OrgID != claim.OrgID ||
		row.SprintID == "" || row.Name == nil || row.State == nil || row.LastSynced.IsZero() {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}

const (
	gitlabIssueSourceKind        = "gitlab_issue"
	gitlabMergeRequestSourceKind = "gitlab_merge_request"
	gitlabEpicSourceKind         = "gitlab_epic"
)

// gitlabWorkItemSource is how a GitLab issue or merge request fills the shared
// work-item row.
type gitlabWorkItemSource struct {
	kind     string
	fullName string
	epic     *gitlabIssueEpicPayload
	// epicParentRef is a group epic's parent epic ("<group>:epic:<key>"), written
	// to epic_id as Python does; empty for an epic with no parent.
	epicParentRef string
	// hierarchyParent is an issue's work-item hierarchy parent ("<path>#<iid>");
	// empty when it has none.
	hierarchyParent string

	workItemID, title, typeName, status                          string
	statusRaw, description, projectID, projectKey, reporter, url *string
	sprintID, sprintName, priorityRaw, serviceClass              *string
	repoID                                                       *uuid.UUID
	assignees, labels                                            []string
	createdAt, updatedAt                                         time.Time
	startedAt, completedAt, closedAt, dueAt                      *time.Time
	storyPoints                                                  *float64
}

func (s gitlabWorkItemSource) sourceKind() string { return s.kind }
func (s gitlabWorkItemSource) validateRow(claim Claim, row workItemRow) error {
	if s.kind == gitlabEpicSourceKind {
		return validateGitLabEpicRow(row, claim)
	}
	return validateGitLabWorkItemRow(row, claim)
}
func (s gitlabWorkItemSource) WorkItemID() string      { return s.workItemID }
func (s gitlabWorkItemSource) Provider() string        { return "gitlab" }
func (s gitlabWorkItemSource) Title() string           { return s.title }
func (s gitlabWorkItemSource) Type() string            { return s.typeName }
func (s gitlabWorkItemSource) Status() string          { return s.status }
func (s gitlabWorkItemSource) StatusRaw() *string      { return s.statusRaw }
func (s gitlabWorkItemSource) Description() *string    { return s.description }
func (s gitlabWorkItemSource) RepoID() *uuid.UUID      { return s.repoID }
func (s gitlabWorkItemSource) NativeTeamKey() *string  { return nil }
func (s gitlabWorkItemSource) ProjectKey() *string     { return s.projectKey }
func (s gitlabWorkItemSource) ProjectID() *string      { return s.projectID }
func (s gitlabWorkItemSource) ProjectName() *string    { return nil }
func (s gitlabWorkItemSource) Assignees() []string     { return s.assignees }
func (s gitlabWorkItemSource) Reporter() *string       { return s.reporter }
func (s gitlabWorkItemSource) CreatedAt() time.Time    { return s.createdAt }
func (s gitlabWorkItemSource) UpdatedAt() time.Time    { return s.updatedAt }
func (s gitlabWorkItemSource) StartedAt() *time.Time   { return s.startedAt }
func (s gitlabWorkItemSource) CompletedAt() *time.Time { return s.completedAt }
func (s gitlabWorkItemSource) ClosedAt() *time.Time    { return s.closedAt }
func (s gitlabWorkItemSource) Labels() []string        { return s.labels }
func (s gitlabWorkItemSource) StoryPoints() *float64   { return s.storyPoints }
func (s gitlabWorkItemSource) SprintID() *string       { return s.sprintID }
func (s gitlabWorkItemSource) SprintName() *string     { return s.sprintName }
func (s gitlabWorkItemSource) URL() *string            { return s.url }
func (s gitlabWorkItemSource) PriorityRaw() *string    { return s.priorityRaw }
func (s gitlabWorkItemSource) ServiceClass() *string   { return s.serviceClass }
func (s gitlabWorkItemSource) DueAt() *time.Time       { return s.dueAt }
func (s gitlabWorkItemSource) ParentID() workItemRef {
	if s.kind != gitlabIssueSourceKind {
		return declaredWorkItemException(s.kind, workItemFieldParentID)
	}
	if s.hierarchyParent == "" {
		return workItemRefAbsent()
	}
	return workItemRefKey(s.hierarchyParent)
}

// EpicID is Python's provider link from an issue to its epic
// (providers/gitlab/provider.py:263-273 and build_epic_id_for_issue,
// normalize.py:786-800): only for a project inside a group, the key
// "<epic.group_id, else the project's group path>:epic:<epic.iid>".
func (s gitlabWorkItemSource) EpicID() workItemRef {
	if s.kind == gitlabEpicSourceKind {
		if s.epicParentRef == "" {
			return workItemRefAbsent()
		}
		return workItemRefKey(s.epicParentRef)
	}
	if s.kind != gitlabIssueSourceKind {
		return declaredWorkItemException(s.kind, workItemFieldEpicID)
	}
	parts := strings.Split(s.fullName, "/")
	if s.epic == nil || len(parts) < 2 {
		return workItemRefAbsent()
	}
	iid, present, _ := pythonJSONScalar(s.epic.IID)
	if !present {
		return workItemRefAbsent()
	}
	group, _, truthy := pythonJSONScalar(s.epic.GroupID)
	if !truthy {
		group = strings.Join(parts[:len(parts)-1], "/")
	}
	return workItemRefKey(group + ":epic:" + iid)
}

// pythonJSONScalar renders a JSON scalar the way Python's f-string renders
// what json.loads made of it (an int stays exact, a number with a fraction or
// an exponent is a float printed by repr), and reports whether it is present
// (not null) and truthy.
func pythonJSONScalar(raw json.RawMessage) (text string, present bool, truthy bool) {
	trimmed := strings.TrimSpace(string(raw))
	switch {
	case trimmed == "" || trimmed == "null":
		return "", false, false
	case trimmed == "true":
		return "True", true, true
	case trimmed == "false":
		return "False", true, false
	case strings.HasPrefix(trimmed, `"`):
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return "", false, false
		}
		return value, true, value != ""
	case strings.ContainsAny(trimmed, ".eE"):
		value, err := strconv.ParseFloat(trimmed, 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return "", false, false
		}
		return pythonparity.Repr(value), true, value != 0
	}
	value, ok := new(big.Int).SetString(trimmed, 10)
	if !ok {
		return "", false, false
	}
	return value.String(), true, value.Sign() != 0
}
