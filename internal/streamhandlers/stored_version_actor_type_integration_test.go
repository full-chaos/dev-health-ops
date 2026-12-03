//go:build integration

package streamhandlers

import (
	"testing"
	"time"
)

// A pushed review or pull request names no actor type (CHAOS-7987): written over a provider row that holds one, the held
// type stays, and a new key starts with the empty string.
func TestExternalWritesKeepTheHeldActorType(t *testing.T) {
	ctx, conn := newProjectMembershipConn(t)
	repoID := externalRepoUUID("github", "acme/api", "acme/api")
	created := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	submitted := time.Date(2026, 6, 2, 9, 0, 0, 0, time.UTC)
	reviewColumns := []string{"state", "reviewer_type"}

	establishRow(ctx, t, conn,
		"INSERT INTO git_pull_request_reviews (org_id,repo_id,number,review_id,reviewer,state,submitted_at,last_synced,reviewer_type)",
		storedVersionOrg, repoID, uint32(9), "r-1", "review-helper", "COMMENTED", submitted, establishedAt, "bot")
	externalWrite(ctx, t, conn, firstWriteAt, "github", "acme/api", "review.v1",
		`{"repositoryExternalId":"acme/api","pullRequestNumber":9,"reviewId":"r-1","reviewer":"review-helper","state":"APPROVED","submittedAt":"2026-06-02T09:00:00Z"}`)
	expectColumns(t, finalColumns(ctx, t, conn, "git_pull_request_reviews", "repo_id = ? AND number = ? AND review_id = ?",
		reviewColumns, repoID.String(), uint32(9), "r-1"), map[string]string{"state": "APPROVED", "reviewer_type": "bot"})

	externalWrite(ctx, t, conn, firstWriteAt, "github", "acme/api", "review.v1",
		`{"repositoryExternalId":"acme/api","pullRequestNumber":9,"reviewId":"r-2","reviewer":"dev-one","state":"COMMENTED","submittedAt":"2026-06-02T10:00:00Z"}`)
	expectColumns(t, finalColumns(ctx, t, conn, "git_pull_request_reviews", "repo_id = ? AND number = ? AND review_id = ?",
		reviewColumns, repoID.String(), uint32(9), "r-2"), map[string]string{"state": "COMMENTED", "reviewer_type": ""})

	establishRow(ctx, t, conn,
		"INSERT INTO git_pull_requests (org_id,repo_id,number,state,author_name,created_at,last_synced,author_type)",
		storedVersionOrg, repoID, uint32(10), "open", "helper[bot]", created, establishedAt, "bot")
	externalWrite(ctx, t, conn, firstWriteAt, "github", "acme/api", "pull_request.v1",
		`{"repositoryExternalId":"acme/api","number":10,"state":"merged","createdAt":"2026-06-01T09:00:00Z"}`)
	expectColumns(t, finalColumns(ctx, t, conn, "git_pull_requests", "repo_id = ? AND number = ?",
		[]string{"state", "author_type"}, repoID.String(), uint32(10)), map[string]string{"state": "merged", "author_type": "bot"})
}
