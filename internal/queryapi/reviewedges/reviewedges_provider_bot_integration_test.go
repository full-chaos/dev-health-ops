//go:build integration

package reviewedges

import (
	"context"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/chquery"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-7987 against a real ClickHouse: a login the provider flags as a bot on a repository of the caller's org leaves
// that repository's edges (reviewer or author side), and nothing else does. The bot login has no "[bot]" suffix, as a
// GitHub GraphQL review author has none.
func TestExclusion_DropsProviderFlaggedBotsPerRepositoryOfTheOrg(t *testing.T) {
	ctx := context.Background()
	ch, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse test dependency: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close(context.Background()) })
	chschema.Apply(ctx, t, ch)
	options, err := stdclickhouse.ParseDSN(ch.URI)
	if err != nil {
		t.Fatalf("parse ClickHouse DSN: %v", err)
	}
	admin, err := stdclickhouse.Open(options)
	if err != nil {
		t.Fatalf("open admin connection: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	client, err := chquery.NewProductionClient(ch.URI)
	if err != nil {
		t.Fatalf("construct query client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	repoFlagged, repoUnflagged, repoOtherOrgFlag := uuid.New(), uuid.New(), uuid.New()
	computed := time.Date(2026, 9, 1, 6, 0, 0, 0, time.UTC)
	edges := []struct {
		repo             uuid.UUID
		reviewer, author string
		count            uint32
	}{
		{repoFlagged, "review-helper", "dev-a", 10},        // provider bot reviewer on this repo: excluded
		{repoUnflagged, "review-helper", "dev-a", 9},       // same login, no flag on this repo: kept
		{repoFlagged, "dev-u", "dev-a", 8},                 // provider user: kept
		{repoFlagged, "dev-x", "dev-a", 7},                 // unknown type: kept
		{repoOtherOrgFlag, "other-helper", "dev-a", 6},     // flagged only in another org: kept
		{repoFlagged, "dev-b", "helper-author", 5},         // provider bot author on this repo: excluded
		{repoFlagged, "dev-c", "ext-bot@example.com", 4},   // flagged author, edge keyed by its email (daily form): excluded
		{repoUnflagged, "dev-c", "ext-bot@example.com", 3}, // same email, unflagged pull request row: kept
		{repoFlagged, "dev-d", "pad-bot@example.com", 2},   // flagged author, Python-whitespace-padded email: excluded
		{repoFlagged, "pad-reviewer", "dev-a", 1},          // flagged reviewer stored with Python whitespace: excluded
	}
	for i, e := range edges {
		if err := admin.Exec(ctx, `INSERT INTO review_edges_daily (repo_id, day, reviewer, author, reviews_count, computed_at, org_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			e.repo, time.Date(2026, 8, 1+i, 0, 0, 0, 0, time.UTC), e.reviewer, e.author, e.count, computed, teamScopeOrg); err != nil {
			t.Fatalf("seed edge %d: %v", i, err)
		}
	}
	submitted := time.Date(2026, 8, 2, 9, 0, 0, 0, time.UTC)
	reviews := []struct {
		org          string
		repo         uuid.UUID
		reviewer     string
		reviewerType string
	}{
		{teamScopeOrg, repoFlagged, "review-helper", "bot"},
		{teamScopeOrg, repoFlagged, "dev-u", "user"},
		{teamScopeOrg, repoFlagged, "dev-x", ""},
		{teamScopeOther, repoOtherOrgFlag, "other-helper", "bot"},
		{teamScopeOrg, repoFlagged, "\x1fpad-reviewer\u00a0", "bot"},
	}
	for i, r := range reviews {
		if err := admin.Exec(ctx, `INSERT INTO git_pull_request_reviews (repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id, reviewer_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r.repo, uint32(1), "review-"+string(rune('a'+i)), r.reviewer, "COMMENTED", submitted, submitted, r.org, r.reviewerType); err != nil {
			t.Fatalf("seed review %d: %v", i, err)
		}
	}
	// The flagged rows with an email have the external-ingest shape: the provider sync stored the type, a later push
	// stated the email. The daily job keys their edges by the stripped email.
	extEmail, padEmail := "ext-bot@example.com", " \x1cpad-bot@example.com\u3000"
	pullRequests := []struct {
		repo       uuid.UUID
		number     uint32
		name       string
		email      *string
		authorType string
	}{
		{repoFlagged, 2, "helper-author", nil, "bot"},
		{repoFlagged, 3, "ext-bot", &extEmail, "bot"},
		{repoUnflagged, 4, "ext-bot", &extEmail, "user"},
		{repoFlagged, 5, "pad-bot", &padEmail, "bot"},
	}
	for i, p := range pullRequests {
		if err := admin.Exec(ctx, `INSERT INTO git_pull_requests (repo_id, number, author_name, author_email, created_at, last_synced, org_id, author_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			p.repo, p.number, p.name, p.email, submitted, submitted, teamScopeOrg, p.authorType); err != nil {
			t.Fatalf("seed pull request %d: %v", i, err)
		}
	}

	got, err := ResolveScoped(ctx, client, teamScopeOrg, mustDate(t, "2026-08-01"), mustDate(t, "2026-08-31"), Scope{}, 500)
	if err != nil {
		t.Fatalf("ResolveScoped: %v", err)
	}
	var pairs []string
	for _, e := range got.Edges {
		pairs = append(pairs, e.Reviewer+">"+e.Author)
	}
	want := []string{"review-helper>dev-a", "dev-u>dev-a", "dev-x>dev-a", "other-helper>dev-a", "dev-c>ext-bot@example.com"}
	if !equalStrings(pairs, want) {
		t.Fatalf("edges = %v, want %v (a provider bot leaves the repository it is flagged on, in the caller's org only)", pairs, want)
	}
	if got.TotalCount != 5 || got.Truncated {
		t.Fatalf("totalCount=%d truncated=%v, want 5/false (the count excludes the same rows)", got.TotalCount, got.Truncated)
	}
}
