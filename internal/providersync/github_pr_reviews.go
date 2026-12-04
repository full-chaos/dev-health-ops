package providersync

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// pullRequestReviewRow mirrors the complete row written by
// ClickHouseStore.insert_git_pull_request_reviews. It is deliberately kept
// separate from pullRequestRow: D16 preserves Python's three-way unit boundary
// even though the rows share a repository and pull-request identity. The raw
// review effect belongs to the enclosing PR-social claim, so validate accepts
// all three aliases even though normalization itself runs under the derived
// internal pr-reviews claim.
type pullRequestReviewRow struct {
	RepoID      string    `json:"repo_id"`
	Number      int       `json:"number"`
	ReviewID    string    `json:"review_id"`
	Reviewer    string    `json:"reviewer"`
	State       string    `json:"state"`
	SubmittedAt time.Time `json:"submitted_at"`
	LastSynced  time.Time `json:"last_synced"`
	SourceID    *string   `json:"source_id"`
	OrgID       string    `json:"org_id"`
	// ReviewerType is the reviewer's actor type (actorType*), empty when the provider states none.
	// It is the last field: the effect digest leaves it out (effect_ledger.go).
	ReviewerType string `json:"reviewer_type"`
}

// Actor types of a review's reviewer and a pull request's author: the provider's own account kind.
// The empty string is unknown (the provider states none), never a user.
const (
	actorTypeUser  = "user"
	actorTypeBot   = "bot"
	actorTypeOther = "other"
)

func validActorType(value string) bool {
	switch value {
	case "", actorTypeUser, actorTypeBot, actorTypeOther:
		return true
	}
	return false
}

// gitHubActorType reads the account kind of a GitHub actor object: GraphQL `__typename` (Bot, User,
// Mannequin, ...) or REST `type` (Bot, User, Organization).
func gitHubActorType(raw json.RawMessage) string {
	var actor struct {
		Typename any `json:"__typename"`
		Type     any `json:"type"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &actor) != nil {
		return ""
	}
	kind, _ := actor.Typename.(string)
	if strings.TrimSpace(kind) == "" {
		kind, _ = actor.Type.(string)
	}
	switch kind = strings.TrimSpace(kind); {
	case kind == "":
		return ""
	case strings.EqualFold(kind, "Bot"):
		return actorTypeBot
	case strings.EqualFold(kind, "User"):
		return actorTypeUser
	}
	return actorTypeOther
}

// gitLabActorType reads a GitLab user's `bot` flag; a user object without it is unknown.
func gitLabActorType(user map[string]any) string {
	bot, ok := user["bot"].(bool)
	switch {
	case !ok:
		return ""
	case bot:
		return actorTypeBot
	}
	return actorTypeUser
}

type gitHubReviewPayload struct {
	ID          any             `json:"id"`
	Reviewer    json.RawMessage `json:"author"`
	State       any             `json:"state"`
	SubmittedAt *string         `json:"submitted_at"`
}

func normalizeGitHubPullRequestReview(
	claim Claim,
	repoID string,
	number int,
	review gitHubReviewPayload,
	createdAt time.Time,
	normalizedAt time.Time,
) (pullRequestReviewRow, error) {
	reviewID := stringValue(review.ID)
	reviewer := gitHubPullUserLogin(review.Reviewer)
	if reviewer == "" {
		reviewer = "Unknown"
	}
	state := stringValue(review.State)
	submittedAt := parseGitHubPullTime(review.SubmittedAt)
	if submittedAt == nil {
		fallback := createdAt.UTC()
		submittedAt = &fallback
	}
	row := pullRequestReviewRow{
		RepoID: repoID, Number: number, ReviewID: reviewID,
		Reviewer: reviewer, State: state, SubmittedAt: submittedAt.UTC(),
		LastSynced: normalizedAt.UTC().Truncate(time.Millisecond), OrgID: claim.OrgID,
		ReviewerType: gitHubActorType(review.Reviewer),
	}
	if err := row.validate(claim); err != nil {
		return pullRequestReviewRow{}, err
	}
	return row, nil
}

func (row pullRequestReviewRow) validate(claim Claim) error {
	if (claim.Provider != "github" && claim.Provider != "gitlab") || !isPRSocialDataset(claim.Dataset) ||
		row.OrgID == "" || row.OrgID != claim.OrgID || len(row.RepoID) != 36 ||
		row.Number < 1 || row.ReviewID == "" || row.Reviewer == "" ||
		row.State == "" || row.SubmittedAt.IsZero() || row.LastSynced.IsZero() ||
		row.SourceID != nil || !validActorType(row.ReviewerType) {
		return providerfoundation.ErrInvalidScope
	}
	return nil
}
