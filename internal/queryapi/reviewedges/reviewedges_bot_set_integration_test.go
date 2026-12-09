//go:build integration

package reviewedges

import (
	"context"
	"sort"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/chquery"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// CHAOS-15180 against a real ClickHouse: one org-scoped bot set for both ends of an edge, read from the winning
// version of each stored row, with the stripped author name as a key, and the page and its total from one statement.
// Merges are stopped on the flag tables, so an old version stays a stored row beside the newer one. Each cell has a
// control part (green before and after the fix) and a defect part (red before the fix).

type botSetFixture struct {
	ctx    context.Context
	admin  stdclickhouse.Conn
	client QueryClient
	repo   uuid.UUID
}

func newBotSetFixture(t *testing.T) botSetFixture {
	t.Helper()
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
	for _, table := range []string{"git_pull_request_reviews", "git_pull_requests"} {
		if err := admin.Exec(ctx, "SYSTEM STOP MERGES "+table); err != nil {
			t.Fatalf("stop merges on %s: %v", table, err)
		}
	}
	return botSetFixture{ctx: ctx, admin: admin, client: client, repo: uuid.New()}
}

func (f botSetFixture) edge(t *testing.T, day int, reviewer, author string) {
	t.Helper()
	computed := time.Date(2026, 9, 1, 6, 0, 0, 0, time.UTC)
	if err := f.admin.Exec(f.ctx, `INSERT INTO review_edges_daily (repo_id, day, reviewer, author, reviews_count, computed_at, org_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		f.repo, time.Date(2026, 8, day, 0, 0, 0, 0, time.UTC), reviewer, author, uint32(1), computed, teamScopeOrg); err != nil {
		t.Fatalf("seed edge %s>%s: %v", reviewer, author, err)
	}
}

func (f botSetFixture) review(t *testing.T, number uint32, reviewID, reviewer, reviewerType string, synced time.Time) {
	t.Helper()
	if err := f.admin.Exec(f.ctx, `INSERT INTO git_pull_request_reviews (repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id, reviewer_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		f.repo, number, reviewID, reviewer, "COMMENTED", synced, synced, teamScopeOrg, reviewerType); err != nil {
		t.Fatalf("seed review %s: %v", reviewID, err)
	}
}

func (f botSetFixture) pullRequest(t *testing.T, number uint32, name string, email *string, authorType string, synced time.Time) {
	t.Helper()
	if err := f.admin.Exec(f.ctx, `INSERT INTO git_pull_requests (repo_id, number, author_name, author_email, created_at, last_synced, org_id, author_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		f.repo, number, name, email, synced, synced, teamScopeOrg, authorType); err != nil {
		t.Fatalf("seed pull request %d: %v", number, err)
	}
}

// resolve returns the kept reviewer>author pairs, the total, the truncated flag and the number of rows returned.
func (f botSetFixture) resolve(t *testing.T, limit int) (map[string]bool, int, bool, int) {
	t.Helper()
	got, err := ResolveScoped(f.ctx, f.client, teamScopeOrg, mustDate(t, "2026-08-01"), mustDate(t, "2026-08-31"), Scope{}, limit)
	if err != nil {
		t.Fatalf("ResolveScoped: %v", err)
	}
	kept := map[string]bool{}
	for _, e := range got.Edges {
		kept[e.Reviewer+">"+e.Author] = true
	}
	return kept, got.TotalCount, got.Truncated, len(got.Edges)
}

func sortedPairs(kept map[string]bool) []string {
	out := make([]string, 0, len(kept))
	for pair := range kept {
		out = append(out, pair)
	}
	sort.Strings(out)
	return out
}

func checkPairs(t *testing.T, kept map[string]bool, wantKept, wantCut []string) {
	t.Helper()
	for _, pair := range wantKept {
		if !kept[pair] {
			t.Errorf("%s is cut, want it kept; kept: %v", pair, sortedPairs(kept))
		}
	}
	for _, pair := range wantCut {
		if kept[pair] {
			t.Errorf("%s is kept, want it cut; kept: %v", pair, sortedPairs(kept))
		}
	}
}

func TestRealClickHouse_ARoleFlagCutsTheLoginInBothRoles(t *testing.T) {
	f := newBotSetFixture(t)
	synced := time.Date(2026, 8, 2, 9, 0, 0, 0, time.UTC)
	f.pullRequest(t, 1, "pr-flagged", nil, "bot", synced)
	f.review(t, 2, "review-1", "review-flagged", "bot", synced)
	f.edge(t, 1, "pr-flagged", "dev-a")     // flagged as an author, here a reviewer
	f.edge(t, 2, "dev-b", "review-flagged") // flagged as a reviewer, here an author
	f.edge(t, 3, "review-flagged", "dev-a") // flagged as a reviewer, a reviewer
	f.edge(t, 4, "dev-b", "pr-flagged")     // flagged as an author, an author
	f.edge(t, 5, "dev-c", "dev-a")          // never flagged
	kept, total, truncated, returned := f.resolve(t, 500)
	t.Run("control: a flag cuts its own role and nothing else", func(t *testing.T) {
		checkPairs(t, kept, []string{"dev-c>dev-a"}, []string{"review-flagged>dev-a", "dev-b>pr-flagged"})
		if total != returned || truncated {
			t.Errorf("total=%d returned=%d truncated=%v, want the total of the kept rows and not truncated", total, returned, truncated)
		}
	})
	t.Run("defect: a flag in one role cuts the login in the other role", func(t *testing.T) {
		checkPairs(t, kept, nil, []string{"pr-flagged>dev-a", "dev-b>review-flagged"})
	})
}

func TestRealClickHouse_TheBotTestReadsTheWinningVersionOfEachStoredRow(t *testing.T) {
	f := newBotSetFixture(t)
	older := time.Date(2026, 8, 2, 9, 0, 0, 0, time.UTC)
	newer := older.Add(time.Hour)
	f.review(t, 3, "review-3", "now-user", "bot", older)
	f.review(t, 3, "review-3", "now-user", "user", newer)
	f.review(t, 5, "review-5", "now-bot", "user", older)
	f.review(t, 5, "review-5", "now-bot", "bot", newer)
	f.pullRequest(t, 4, "pr-now-user", nil, "bot", older)
	f.pullRequest(t, 4, "pr-now-user", nil, "user", newer)
	f.pullRequest(t, 6, "pr-now-bot", nil, "user", older)
	f.pullRequest(t, 6, "pr-now-bot", nil, "bot", newer)
	f.edge(t, 1, "now-user", "dev-a")
	f.edge(t, 2, "dev-b", "pr-now-user")
	f.edge(t, 3, "now-bot", "dev-a")
	f.edge(t, 4, "dev-c", "pr-now-bot")
	kept, total, truncated, returned := f.resolve(t, 500)
	t.Run("control: a newer bot version over an older user version cuts", func(t *testing.T) {
		checkPairs(t, kept, nil, []string{"now-bot>dev-a", "dev-c>pr-now-bot"})
		if total != returned || truncated {
			t.Errorf("total=%d returned=%d truncated=%v, want the total of the kept rows and not truncated", total, returned, truncated)
		}
	})
	t.Run("defect: an older bot version under a newer user version does not cut", func(t *testing.T) {
		checkPairs(t, kept, []string{"now-user>dev-a", "dev-b>pr-now-user"}, nil)
	})
}

func TestRealClickHouse_OneStatementCountsTheKeptRowsBeforeTheLimit(t *testing.T) {
	f := newBotSetFixture(t)
	for day, reviewer := range []string{"dev-a", "dev-b", "dev-c", "dev-d", "dev-e"} {
		f.edge(t, day+1, reviewer, "dev-z")
	}
	f.edge(t, 6, "helper[bot]", "dev-z")
	t.Run("control: a cut page counts every kept row", func(t *testing.T) {
		_, total, truncated, returned := f.resolve(t, 2)
		if total != 5 || returned != 2 || !truncated {
			t.Errorf("total=%d returned=%d truncated=%v, want 5/2/true", total, returned, truncated)
		}
	})
	t.Run("control: a whole page is not truncated", func(t *testing.T) {
		_, total, truncated, returned := f.resolve(t, 500)
		if total != 5 || returned != 5 || truncated {
			t.Errorf("total=%d returned=%d truncated=%v, want 5/5/false", total, returned, truncated)
		}
	})
}

func TestRealClickHouse_AFlaggedAuthorWithAnEmailIsCutByItsStrippedName(t *testing.T) {
	f := newBotSetFixture(t)
	email := "mail-bot@example.com"
	f.pullRequest(t, 7, "\x1fmail-bot\u00a0", &email, "bot", time.Date(2026, 8, 2, 9, 0, 0, 0, time.UTC))
	f.edge(t, 1, "dev-a", "mail-bot@example.com") // the author edge, keyed by the email
	f.edge(t, 2, "mail-bot", "dev-a")             // the same account as a reviewer, keyed by its stripped name
	f.edge(t, 3, "dev-d", "dev-a")                // never flagged
	kept, _, _, _ := f.resolve(t, 500)
	t.Run("control: the email key cuts the author edge", func(t *testing.T) {
		checkPairs(t, kept, []string{"dev-d>dev-a"}, []string{"dev-a>mail-bot@example.com"})
	})
	t.Run("defect: the stripped name key cuts the same account as a reviewer", func(t *testing.T) {
		checkPairs(t, kept, nil, []string{"mail-bot>dev-a"})
	})
}

func TestRealClickHouse_ThePrefilteredBotSetFollowsTheWinningVersion(t *testing.T) {
	f := newBotSetFixture(t)
	t0 := time.Date(2026, 8, 2, 9, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	// One version each.
	f.review(t, 11, "review-11", "rv-only-user", "user", t0)
	f.review(t, 12, "review-12", "rv-only-bot", "bot", t0)
	f.pullRequest(t, 21, "pr-only-user", nil, "user", t0)
	f.pullRequest(t, 22, "pr-only-bot", nil, "bot", t0)
	// A bot version in another org only, on the same repository.
	if err := f.admin.Exec(f.ctx, `INSERT INTO git_pull_request_reviews (repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id, reviewer_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		f.repo, uint32(17), "review-17", "rv-elsewhere-bot", "COMMENTED", t0, t0, teamScopeOther, "bot"); err != nil {
		t.Fatalf("seed review of another org: %v", err)
	}
	// bot -> user, and user -> bot -> user.
	f.review(t, 13, "review-13", "rv-bot-user", "bot", t0)
	f.review(t, 13, "review-13", "rv-bot-user", "user", t1)
	f.review(t, 16, "review-16", "rv-ubu", "user", t0)
	f.review(t, 16, "review-16", "rv-ubu", "bot", t1)
	f.review(t, 16, "review-16", "rv-ubu", "user", t2)
	f.pullRequest(t, 23, "pr-bot-user", nil, "bot", t0)
	f.pullRequest(t, 23, "pr-bot-user", nil, "user", t1)
	// user -> bot, and bot -> user -> bot.
	f.review(t, 14, "review-14", "rv-user-bot", "user", t0)
	f.review(t, 14, "review-14", "rv-user-bot", "bot", t1)
	f.review(t, 15, "review-15", "rv-bub", "bot", t0)
	f.review(t, 15, "review-15", "rv-bub", "user", t1)
	f.review(t, 15, "review-15", "rv-bub", "bot", t2)
	f.pullRequest(t, 24, "pr-user-bot", nil, "user", t0)
	f.pullRequest(t, 24, "pr-user-bot", nil, "bot", t1)
	day := 0
	for _, reviewer := range []string{"rv-only-user", "rv-only-bot", "rv-elsewhere-bot", "rv-bot-user", "rv-ubu", "rv-user-bot", "rv-bub"} {
		day++
		f.edge(t, day, reviewer, "dev-a")
	}
	for _, author := range []string{"pr-only-user", "pr-only-bot", "pr-bot-user", "pr-user-bot"} {
		day++
		f.edge(t, day, "dev-b", author)
	}
	kept, total, truncated, returned := f.resolve(t, 500)
	t.Run("control: one user version is kept, one bot version is cut, another org's bot version is kept", func(t *testing.T) {
		checkPairs(t, kept, []string{"rv-only-user>dev-a", "rv-elsewhere-bot>dev-a", "dev-b>pr-only-user"}, []string{"rv-only-bot>dev-a", "dev-b>pr-only-bot"})
		if total != returned || truncated {
			t.Errorf("total=%d returned=%d truncated=%v, want the total of the kept rows and not truncated", total, returned, truncated)
		}
	})
	t.Run("a key that went bot -> user is not cut", func(t *testing.T) {
		checkPairs(t, kept, []string{"rv-bot-user>dev-a", "rv-ubu>dev-a", "dev-b>pr-bot-user"}, nil)
	})
	t.Run("a key that went user -> bot is cut", func(t *testing.T) {
		checkPairs(t, kept, nil, []string{"rv-user-bot>dev-a", "rv-bub>dev-a", "dev-b>pr-user-bot"})
	})
}
