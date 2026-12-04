package providersync

import (
	"context"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

// GitHubPullRequestSocialClickHouseEffects persists the two effects emitted by
// the composed github PR-social unit. The outer claim may be prs,
// pr-reviews, or pr-comments; it is preserved for the effect ledger while the
// two durable effects remain byte-identical. Both write and FINAL readback are
// guarded by the authoritative unit lease; wiring this sink does not activate
// a route.
type GitHubPullRequestSocialClickHouseEffects struct {
	Conn     driver.Conn
	Lease    providerfoundation.LeaseGuard
	Provider string
}

func (sink GitHubPullRequestSocialClickHouseEffects) provider() string {
	if sink.Provider == "" {
		return "github"
	}
	return sink.Provider
}

func (sink GitHubPullRequestSocialClickHouseEffects) WriteEffect(
	ctx context.Context, claim Claim, effect EffectBatch,
) error {
	if ctx == nil || sink.Lease == nil || claim.Validate() != nil ||
		claim.Provider != sink.provider() || !isPRSocialDataset(claim.Dataset) {
		return ErrInvalidConfiguration
	}
	if effect.Destination == "git_pull_requests" {
		return (GitHubPullRequestClickHouseEffects{
			Conn: sink.Conn, Lease: sink.Lease, Provider: sink.provider(),
		}).writePullRequestEffect(ctx, claim, effect, claim.Dataset)
	}
	if effect.Destination == prAIAttributionDestination {
		identity, err := newPRAIAttributionEffectIdentity(claim, effect)
		if err != nil {
			return err
		}
		if err := sink.Lease.Assert(ctx); err != nil {
			return err
		}
		if len(effect.Rows) == 0 {
			return nil
		}
		return sink.aiAttributionAdapter().WriteGitHubWorkItemEffect(ctx, identity, effect)
	}
	if effect.Destination == prCommitLinkDestination {
		return sink.writePRCommitLinks(ctx, claim, effect)
	}
	if effect.Destination != "git_pull_request_reviews" {
		return ErrInvalidConfiguration
	}
	if err := sink.Lease.Assert(ctx); err != nil {
		return err
	}
	rows, err := decodeEffectRows[pullRequestReviewRow](effect)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := row.validate(claim); err != nil {
			return err
		}
	}
	if len(rows) == 0 {
		return nil
	}
	if sink.Conn == nil {
		return ErrInvalidConfiguration
	}
	batch, err := sink.Conn.PrepareBatch(ctx, pullRequestReviewInsert)
	if err != nil {
		return err
	}
	defer batch.Abort()
	for _, row := range rows {
		if err := batch.Append(
			row.RepoID, row.Number, row.ReviewID, row.Reviewer, row.State,
			row.SubmittedAt, row.LastSynced, row.SourceID, row.OrgID, row.ReviewerType,
		); err != nil {
			return err
		}
	}
	if err := sink.Lease.Assert(ctx); err != nil {
		return err
	}
	return batch.Send()
}

func (sink GitHubPullRequestSocialClickHouseEffects) InspectEffect(
	ctx context.Context, claim Claim, effect EffectBatch,
) (EffectInspection, error) {
	if ctx == nil || sink.Lease == nil || sink.Conn == nil ||
		claim.Validate() != nil || claim.Provider != sink.provider() ||
		!isPRSocialDataset(claim.Dataset) {
		return EffectConflict, ErrInvalidConfiguration
	}
	if effect.Destination == "git_pull_requests" {
		return (GitHubPullRequestClickHouseEffects{
			Conn: sink.Conn, Lease: sink.Lease, Provider: sink.provider(),
		}).inspectPullRequestEffect(ctx, claim, effect, claim.Dataset)
	}
	if effect.Destination == prAIAttributionDestination {
		identity, err := newPRAIAttributionEffectIdentity(claim, effect)
		if err != nil {
			return EffectConflict, err
		}
		if err := sink.Lease.Assert(ctx); err != nil {
			return EffectConflict, err
		}
		// Nothing to compare for an empty batch: absent, as the reviews
		// destination answers, and without parsing the tenant.
		if len(effect.Rows) == 0 {
			return EffectAbsent, nil
		}
		return sink.aiAttributionAdapter().InspectGitHubWorkItemEffect(ctx, identity, effect)
	}
	if effect.Destination == prCommitLinkDestination {
		return sink.inspectPRCommitLinks(ctx, claim, effect)
	}
	if effect.Destination != "git_pull_request_reviews" {
		return EffectConflict, ErrInvalidConfiguration
	}
	if err := sink.Lease.Assert(ctx); err != nil {
		return EffectConflict, err
	}
	expected, err := decodeEffectRows[pullRequestReviewRow](effect)
	if err != nil {
		return EffectConflict, err
	}
	if len(expected) == 0 {
		return EffectAbsent, nil
	}
	exact, absent := 0, 0
	for _, row := range expected {
		if err := row.validate(claim); err != nil {
			return EffectConflict, err
		}
		inspection, err := sink.inspectReview(ctx, row)
		if err != nil {
			return EffectConflict, err
		}
		switch inspection {
		case EffectExact:
			exact++
		case EffectAbsent:
			absent++
		default:
			return EffectConflict, nil
		}
	}
	if exact == len(expected) {
		return EffectExact, nil
	}
	if absent == len(expected) {
		return EffectAbsent, nil
	}
	return EffectConflict, nil
}

func (sink GitHubPullRequestSocialClickHouseEffects) inspectReview(
	ctx context.Context, expected pullRequestReviewRow,
) (EffectInspection, error) {
	var actual pullRequestReviewRow
	rows, err := sink.Conn.Query(ctx, `
SELECT reviewer, state, submitted_at, last_synced, source_id, org_id, reviewer_type
FROM git_pull_request_reviews FINAL
WHERE org_id = ? AND repo_id = ? AND number = ? AND review_id = ?`,
		expected.OrgID, expected.RepoID, expected.Number, expected.ReviewID,
	)
	if err != nil {
		return EffectConflict, err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		if found {
			return EffectConflict, nil
		}
		if err := rows.Scan(
			&actual.Reviewer, &actual.State, &actual.SubmittedAt,
			&actual.LastSynced, &actual.SourceID, &actual.OrgID, &actual.ReviewerType,
		); err != nil {
			return EffectConflict, err
		}
		found = true
	}
	if err := rows.Err(); err != nil {
		return EffectConflict, err
	}
	if !found {
		return EffectAbsent, nil
	}
	if actual.LastSynced.UTC().Before(expected.LastSynced.UTC()) {
		return EffectAbsent, nil
	}
	if !actual.LastSynced.UTC().Equal(expected.LastSynced.UTC()) ||
		actual.Reviewer != expected.Reviewer || actual.State != expected.State ||
		!actual.SubmittedAt.UTC().Equal(expected.SubmittedAt.UTC()) ||
		actual.SourceID != nil || actual.OrgID != expected.OrgID ||
		actual.ReviewerType != expected.ReviewerType {
		return EffectConflict, nil
	}
	return EffectExact, nil
}

// GitHubPullRequestReviewClickHouseEffects remains a source-compatible name
// for the earlier review-only foundation. It now accepts all three PR-social
// outer claim identities through GitHubPullRequestSocialClickHouseEffects.
type GitHubPullRequestReviewClickHouseEffects = GitHubPullRequestSocialClickHouseEffects

var _ EffectSink = GitHubPullRequestSocialClickHouseEffects{}
var _ EffectReadback = GitHubPullRequestSocialClickHouseEffects{}

const prAIAttributionDestination = "ai_attribution"

// aiAttributionAdapter is the same ai_attribution writer the work-items
// routes use, bound to this sink's provider, so a pull request's rows are
// written by one implementation whichever dataset reached it.
func (sink GitHubPullRequestSocialClickHouseEffects) aiAttributionAdapter() GitHubWorkItemEffectAdapter {
	if sink.provider() == "gitlab" {
		return GitLabAIAttributionClickHouseAdapter{Conn: sink.Conn}
	}
	return GitHubAIAttributionClickHouseAdapter{Conn: sink.Conn}
}

// newPRAIAttributionEffectIdentity builds the fence identity the shared
// ai_attribution adapter expects for a PR-social unit. It mirrors
// newGitHubWorkItemEffectIdentity, whose family-dataset gate names the
// work-items datasets and so cannot admit this unit.
func newPRAIAttributionEffectIdentity(
	claim Claim,
	effect EffectBatch,
) (GitHubWorkItemEffectIdentity, error) {
	if claim.Validate() != nil || !isPRSocialDataset(claim.Dataset) ||
		!validDigest(effect.ContentDigest) ||
		effect.Recovery != EffectReadbackRequired || effect.PayloadBytes < 0 {
		return GitHubWorkItemEffectIdentity{}, ErrInvalidConfiguration
	}
	rebuilt, err := BuildEffectBatch(effect.Destination, effect.Recovery, effect.Rows)
	if err != nil || rebuilt.ContentDigest != effect.ContentDigest ||
		rebuilt.PayloadBytes != effect.PayloadBytes {
		return GitHubWorkItemEffectIdentity{}, ErrInvalidConfiguration
	}
	rows, err := decodeEffectRows[githubAIAttributionRow](effect)
	if err != nil {
		return GitHubWorkItemEffectIdentity{}, ErrInvalidConfiguration
	}
	for _, row := range rows {
		// A row written by this unit names this unit's provider and carries a
		// pull request or merge request subject; anything else crossed a fence.
		if row.validateForProvider(claim) != nil {
			return GitHubWorkItemEffectIdentity{}, ErrInvalidConfiguration
		}
	}
	identity := GitHubWorkItemEffectIdentity{
		OrgID: claim.OrgID, Provider: claim.Provider, Dataset: claim.Dataset,
		Generation: claim.GenerationKey(), Destination: effect.Destination,
		ContentDigest: effect.ContentDigest, RowCount: len(effect.Rows),
	}
	if strings.TrimSpace(identity.OrgID) == "" || strings.TrimSpace(identity.Generation) == "" {
		return GitHubWorkItemEffectIdentity{}, ErrInvalidConfiguration
	}
	return identity, nil
}

// validateForProvider applies the row fence of the provider that owns the
// claim: github rows through githubAIAttributionRow.validate, gitlab rows
// through validateGitLabAIAttributionRow.
func (row githubAIAttributionRow) validateForProvider(claim Claim) error {
	if claim.Provider == "gitlab" {
		return validateGitLabAIAttributionRow(row, claim)
	}
	return row.validate(claim)
}
