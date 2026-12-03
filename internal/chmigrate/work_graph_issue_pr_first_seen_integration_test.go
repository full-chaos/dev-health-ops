//go:build integration

package chmigrate_test

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// INVARIANT (CHAOS-9333): for every link (org, repo, work item, pull request
// number), min(first_seen_at) in work_graph_issue_pr_first_seen is the
// earliest last_synced any insert of that link carried, and a later sync, a
// rewrite of the link at a higher provenance tier, or a merge does not move
// it. A link stored before migration 175 gets its first time from the
// migration's own fill statement.
func TestIssuePRLinkFirstSeenKeepsTheFirstSyncTimeOfEveryLink(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	chschema.Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	exec := func(statement string) {
		t.Helper()
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	const repoA = "00000000-0000-0000-0000-00000000000a"
	const repoB = "00000000-0000-0000-0000-00000000000b"
	// firstSeen reads the link's first-seen time the way the reader contract
	// says: min over the key. The empty string means no row.
	firstSeen := func(org, repo, item string, pr int) string {
		t.Helper()
		var out string
		if err := conn.QueryRow(ctx, `
SELECT if(count() = 0, '', toString(min(first_seen_at)))
FROM work_graph_issue_pr_first_seen
WHERE org_id = ? AND repo_id = toUUID(?) AND work_item_id = ? AND pr_number = ?`,
			org, repo, item, uint32(pr)).Scan(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	insert := func(org, repo, item string, pr int, provenance, lastSynced string) {
		t.Helper()
		exec(`INSERT INTO work_graph_issue_pr (repo_id, work_item_id, pr_number, confidence, provenance, evidence, last_synced, org_id) VALUES ('` +
			repo + `', '` + item + `', ` + strconv.Itoa(pr) + `, 1.0, '` + provenance + `', 'e', '` + lastSynced + `', '` + org + `')`)
	}

	insert("org-a", repoA, "jira:A-1", 7, "heuristic", "2026-08-01 10:00:00.000")
	insert("org-a", repoA, "jira:A-1", 7, "heuristic", "2026-08-05 10:00:00.000")
	insert("org-b", repoA, "jira:A-1", 7, "heuristic", "2026-08-03 10:00:00.000")
	insert("org-a", repoB, "jira:A-1", 7, "native", "2026-08-04 10:00:00.000")
	insert("org-a", repoA, "jira:A-1", 8, "native", "2026-08-06 10:00:00.000")

	if got := firstSeen("org-a", repoA, "jira:A-1", 7); got != "2026-08-01 10:00:00.000" {
		t.Fatalf("link synced twice: first seen %q, want the earlier sync", got)
	}
	for name, c := range map[string]struct{ got, want string }{
		"other org":         {firstSeen("org-b", repoA, "jira:A-1", 7), "2026-08-03 10:00:00.000"},
		"other repo":        {firstSeen("org-a", repoB, "jira:A-1", 7), "2026-08-04 10:00:00.000"},
		"other pull number": {firstSeen("org-a", repoA, "jira:A-1", 8), "2026-08-06 10:00:00.000"},
	} {
		if c.got != c.want {
			t.Fatalf("%s: first seen %q, want its own time %q (another key is another link)", name, c.got, c.want)
		}
	}

	// The link is rewritten at the native tier later: it is the same link and
	// keeps its first time.
	insert("org-a", repoA, "jira:A-1", 7, "native", "2026-08-09 10:00:00.000")
	if got := firstSeen("org-a", repoA, "jira:A-1", 7); got != "2026-08-01 10:00:00.000" {
		t.Fatalf("after a tier rewrite: first seen %q, want it unchanged", got)
	}

	// A link never written has no row; one written after the migration is
	// recorded by the view and not moved by the next sync.
	if got := firstSeen("org-a", repoA, "jira:A-9", 1); got != "" {
		t.Fatalf("a link never written has first seen %q", got)
	}
	insert("org-a", repoA, "jira:A-9", 1, "native", "2026-08-10 10:00:00.000")
	insert("org-a", repoA, "jira:A-9", 1, "native", "2026-08-12 10:00:00.000")
	if got := firstSeen("org-a", repoA, "jira:A-9", 1); got != "2026-08-10 10:00:00.000" {
		t.Fatalf("a new link synced twice: first seen %q, want the first sync", got)
	}

	// Merges change nothing: the minimum per key survives them.
	exec(`OPTIMIZE TABLE work_graph_issue_pr_first_seen FINAL`)
	exec(`OPTIMIZE TABLE work_graph_issue_pr FINAL`)
	if got := firstSeen("org-a", repoA, "jira:A-1", 7); got != "2026-08-01 10:00:00.000" {
		t.Fatalf("after merges: first seen %q, want it unchanged", got)
	}

	// The migration's own fill statement, run on links stored before the view
	// existed (first_seen emptied to stand in for them). After the merge above
	// the link's stored versions are collapsed, so the fill yields the
	// smallest last_synced still stored: later than the true first time, never
	// earlier. A second run moves nothing.
	body, err := os.ReadFile("sql/175_work_graph_issue_pr_first_seen.sql")
	if err != nil {
		t.Fatal(err)
	}
	fill := string(body)[strings.LastIndex(string(body), "INSERT INTO work_graph_issue_pr_first_seen"):]
	exec(`TRUNCATE TABLE work_graph_issue_pr_first_seen`)
	exec(fill)
	once := firstSeen("org-a", repoA, "jira:A-1", 7)
	exec(fill)
	if once == "" || once < "2026-08-01 10:00:00.000" || firstSeen("org-a", repoA, "jira:A-1", 7) != once {
		t.Fatalf("fill statement: first seen %q then %q, want a stored sync time, unchanged by a rerun", once, firstSeen("org-a", repoA, "jira:A-1", 7))
	}
	// The merge above also collapsed the two stored versions of the new link
	// to the later one: the fill reads what is stored, so its value is the
	// lower-quality "first known sync", later than the true first time.
	if got := firstSeen("org-a", repoA, "jira:A-9", 1); got != "2026-08-12 10:00:00.000" {
		t.Fatalf("after the fill statement: first seen %q of the new link, want the one stored sync", got)
	}
}

// INVARIANT (CHAOS-14851): the view keeps the EARLIEST last_synced of a link
// within one insert block, not the latest. Two rows of one link in one INSERT
// reach the view as one block, which it groups by the link key; a view that
// takes max(last_synced) there stores the later time, and the reader's
// min() cannot undo it. (Two separate inserts hide that plant: each stores
// its own row and min() over the rows still finds the earlier one.)
func TestIssuePRLinkFirstSeenViewKeepsTheEarlierRowOfOneInsertBlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	chschema.Apply(ctx, t, instance)
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.Exec(ctx, `INSERT INTO work_graph_issue_pr (repo_id, work_item_id, pr_number, confidence, provenance, evidence, last_synced, org_id) VALUES
('00000000-0000-0000-0000-00000000000c', 'jira:B-1', 3, 1.0, 'native', 'e', '2026-08-05 10:00:00.000', 'org-a'),
('00000000-0000-0000-0000-00000000000c', 'jira:B-1', 3, 1.0, 'native', 'e', '2026-08-01 10:00:00.000', 'org-a')`); err != nil {
		t.Fatal(err)
	}
	var stored string
	var rows uint64
	if err := conn.QueryRow(ctx, `
SELECT toString(min(first_seen_at)), count()
FROM work_graph_issue_pr_first_seen
WHERE org_id = 'org-a' AND work_item_id = 'jira:B-1' AND pr_number = 3`).Scan(&stored, &rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || stored != "2026-08-01 10:00:00.000" {
		t.Fatalf("one insert block of two rows of one link: %d stored row(s), first seen %q, want 1 row holding the earlier time 2026-08-01 10:00:00.000", rows, stored)
	}
}
