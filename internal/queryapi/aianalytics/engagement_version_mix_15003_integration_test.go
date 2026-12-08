//go:build integration

package aianalytics

import (
	"fmt"
	"strings"
	"testing"
)

// dedupedPRs serves ONE written version of a pull request, whole: every column of an engagement read comes from the
// same stored version, the one FINAL (and a merge) keeps. A per-column argMax skips a NULL argument, so a newer version
// that states NULL additions, deletions or author would be refilled from an older version. Versions go in as separate
// INSERT statements into a table with merges stopped. CHAOS-15003.

const vmColumns = "repo_id, number, author_name, created_at, merged_at, additions, deletions, comments_count, org_id, last_synced"

// vmVersion is one INSERT ... SELECT body for pull request #1; author, additions and deletions are SQL literals.
func vmVersion(author, additions, deletions string, comments int, lastSynced string) string {
	return fmt.Sprintf("SELECT '%s', 1, %s, toDateTime64('2026-08-01 01:00:00', 3, 'UTC'), toDateTime64('2026-08-01 20:00:00', 3, 'UTC'), %s, %s, %d, '%s', toDateTime64('%s', 3, 'UTC')",
		rA, author, additions, deletions, comments, org1, lastSynced)
}

func TestRealClickHouse_DedupedPRsServesOneWrittenVersion15003(t *testing.T) {
	ctx, conn, client := startStore(t)
	for _, tbl := range []string{"git_pull_requests", "ai_attribution", "work_graph_issue_pr"} {
		exec(t, ctx, conn, "TRUNCATE TABLE %s", tbl)
	}
	exec(t, ctx, conn, "SYSTEM STOP MERGES git_pull_requests")

	read := func() []engagementRow {
		rows, err := loadEngagement(ctx, client, org1, mustDay("2026-08-01"), mustDay("2026-08-03"), rA, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	fingerprint := func(rows []engagementRow) string {
		var parts []string
		for _, r := range rows {
			parts = append(parts, fmt.Sprintf("%s loc=%d comments=%d", r.Bucket, r.LocTotal, r.CommentsTotal))
		}
		return strings.Join(parts, ";")
	}
	// finalFingerprint is the same fingerprint taken from the row FINAL serves.
	finalFingerprint := func() string {
		var loc, comments int64
		var author string
		if err := conn.QueryRow(ctx, `SELECT toInt64(ifNull(additions, 0) + ifNull(deletions, 0)), toInt64(comments_count), ifNull(author_name, '')
            FROM git_pull_requests FINAL WHERE org_id = ? AND repo_id = ? AND number = 1`, org1, rA).Scan(&loc, &comments, &author); err != nil {
			t.Fatal(err)
		}
		bucket := "human"
		if strings.HasSuffix(author, "[bot]") {
			bucket = "bot"
		}
		return fmt.Sprintf("%s loc=%d comments=%d", bucket, loc, comments)
	}

	t.Run("newer NULL columns are not refilled from the older version", func(t *testing.T) {
		exec(t, ctx, conn, "TRUNCATE TABLE git_pull_requests")
		exec(t, ctx, conn, "INSERT INTO git_pull_requests (%s) %s", vmColumns, vmVersion("'dependabot[bot]'", "10", "5", 3, "2026-08-02 00:00:00.000"))
		exec(t, ctx, conn, "INSERT INTO git_pull_requests (%s) %s", vmColumns, vmVersion("NULL", "NULL", "NULL", 7, "2026-08-02 00:00:01.000"))
		const want = "human loc=0 comments=7"
		if got := fingerprint(read()); got != want {
			t.Errorf("served %q; want the newest version %q (author, additions and deletions of the older version must not come back)", got, want)
		}
		if got := finalFingerprint(); got != want {
			t.Fatalf("FINAL serves %q; the cell's want %q is wrong", got, want)
		}
	})

	t.Run("equal last_synced serves one whole version in both insert orders", func(t *testing.T) {
		a := vmVersion("'alice'", "10", "1", 3, "2026-08-02 00:00:00.000")
		b := vmVersion("'bob'", "20", "2", 4, "2026-08-02 00:00:00.000")
		served := versionsServed(t, ctx, conn, "git_pull_requests", vmColumns, [2]string{a, b}, func() string {
			got := fingerprint(read())
			if want := finalFingerprint(); got != want {
				t.Errorf("served %q; FINAL serves %q for the same insert order", got, want)
			}
			return got
		})
		for _, got := range served {
			if got != "human loc=11 comments=3" && got != "human loc=22 comments=4" {
				t.Errorf("served %q; want one written version (loc=11 comments=3 or loc=22 comments=4), not a mix", got)
			}
		}
	})

	t.Run("after OPTIMIZE FINAL the merged row is served", func(t *testing.T) {
		exec(t, ctx, conn, "SYSTEM START MERGES git_pull_requests")
		exec(t, ctx, conn, "TRUNCATE TABLE git_pull_requests")
		exec(t, ctx, conn, "INSERT INTO git_pull_requests (%s) %s", vmColumns, vmVersion("'dependabot[bot]'", "10", "5", 3, "2026-08-02 00:00:00.000"))
		exec(t, ctx, conn, "INSERT INTO git_pull_requests (%s) %s", vmColumns, vmVersion("NULL", "NULL", "NULL", 7, "2026-08-02 00:00:01.000"))
		exec(t, ctx, conn, "OPTIMIZE TABLE git_pull_requests FINAL")
		const want = "human loc=0 comments=7"
		if got := fingerprint(read()); got != want {
			t.Errorf("served %q after the merge; want %q", got, want)
		}
	})
}
