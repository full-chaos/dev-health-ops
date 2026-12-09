//go:build integration

package reviewedges

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
)

// CHAOS-15199 (the query-api roll card, its CHAOS-15180 read-back): the read-only ClickHouse form F-15180-QROLL-2 executed on a
// real ClickHouse at the schema head, on SYNTHETIC rows only. testdata/F-15180-QROLL-2.sql is the lane form byte for byte (sha256
// pinned below); the cells fill its three tokens the way the card's FFILL sed does (a made-up org prefix, a 2030 window) and run
// each of its six statements as written. The one harness change: the shared-server harness gives each fixture a scratch database,
// so "default.<table>" and "database = 'default'" name that database here (clusterAllReplicas('default', ...) names the
// cluster and stays). The cells prove: every WANT of F-15180-QROLL-2.md on a fixture with one cross-role bot per role, the gates
// fire at cap 0, and the statements can fail (an unexercised fixture, a rule mutant).

// A named embed import and an embed.FS: a blank import of embed is a package-level side-effect finding of the
// integration-shard census (ci/tools/gotestfuncs), and this file adds none.
//
//go:embed testdata/F-15180-QROLL-2.sql
var f15180Files embed.FS

const f15180FormSHA256 = "62fd80676ae3a3301de82e845bf3b0db3cb585ac77ff0c228a84ab36cbfdb664"

const (
	f15180OrgA = "f1518000-0000-4000-8000-000000000001"
	f15180OrgB = "a0a0a0a0-0000-4000-8000-000000000002"
	f15180Org8 = "f1518000"
)

// f15180Weights are the gate weights of the 4 data statements (edges, reviews, pull requests) = their table scans (the md table).
var f15180Weights = [][3]uint64{{2, 1, 1}, {1, 2, 2}, {2, 6, 6}, {2, 2, 2}}

func f15180Statements(t *testing.T, db string) []string {
	t.Helper()
	data, err := f15180Files.ReadFile("testdata/F-15180-QROLL-2.sql")
	if err != nil {
		t.Fatalf("read the embedded form: %v", err)
	}
	f15180Form := string(data)
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != f15180FormSHA256 {
		t.Fatalf("testdata/F-15180-QROLL-2.sql changed: sha256 %s, pinned %s", got, f15180FormSHA256)
	}
	filled := strings.NewReplacer("@@ORG8@@", f15180Org8, "@@SINCE@@", "2030-01-01", "@@UNTIL@@", "2030-03-31").Replace(f15180Form)
	if strings.Contains(filled, "@@") {
		t.Fatal("a token is left after the fill")
	}
	filled = strings.NewReplacer(
		"default.review_edges_daily", db+".review_edges_daily",
		"default.git_pull_request_reviews", db+".git_pull_request_reviews",
		"default.git_pull_requests", db+".git_pull_requests",
		"database = 'default'", "database = '"+db+"'",
	).Replace(filled)
	var body []string
	for _, line := range strings.Split(filled, "\n") {
		if !strings.HasPrefix(line, "--") {
			body = append(body, line)
		}
	}
	var statements []string
	for _, part := range strings.Split(strings.Join(body, "\n"), ";\n") {
		if strings.TrimSpace(part) != "" {
			statements = append(statements, strings.TrimSpace(part))
		}
	}
	if len(statements) != 6 {
		t.Fatalf("%d statements, want 6 (S0, stmtR, stmt0 .. stmt3)", len(statements))
	}
	return statements
}

type f15180Row map[string]string

// run executes one statement as written and returns its rows (every column as text) and its read_rows from system.query_log.
func f15180Run(t *testing.T, f botSetFixture, statement string) ([]f15180Row, uint64, error) {
	t.Helper()
	id := "chaos15199-f15180-" + uuid.NewString()
	rows, err := f.admin.Query(stdclickhouse.Context(f.ctx, stdclickhouse.WithQueryID(id)), statement)
	if err != nil {
		return nil, 0, err
	}
	var out []f15180Row
	types := rows.ColumnTypes()
	for _, ct := range types {
		t.Logf("column %s %s", ct.Name(), ct.DatabaseTypeName())
	}
	for rows.Next() {
		values := make([]any, len(types))
		for i, ct := range types {
			values[i] = reflect.New(ct.ScanType()).Interface()
		}
		if err := rows.Scan(values...); err != nil {
			rows.Close()
			return nil, 0, err
		}
		row := f15180Row{}
		for i, ct := range types {
			row[ct.Name()] = f15180Text(values[i])
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	if err := f.admin.Exec(f.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flush logs: %v", err)
	}
	var readRows uint64
	if err := f.admin.QueryRow(f.ctx, `SELECT toUInt64(sum(read_rows)) FROM system.query_log WHERE query_id = ? AND type = 'QueryFinish'`, id).Scan(&readRows); err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	return out, readRows, nil
}

// f15180Text is the text of a scanned value: every pointer level is followed (a Nullable column scans into a pointer type),
// and a nil pointer is NULL.
func f15180Text(scanned any) string {
	value := reflect.ValueOf(scanned)
	for value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return "NULL"
		}
		value = value.Elem()
	}
	return fmt.Sprint(value.Interface())
}

func f15180Uint(t *testing.T, row f15180Row, column string) uint64 {
	t.Helper()
	value, err := strconv.ParseUint(row[column], 10, 64)
	if err != nil {
		t.Fatalf("column %s = %q is not a count: %v", column, row[column], err)
	}
	return value
}

func f15180Database(t *testing.T, f botSetFixture) string {
	t.Helper()
	var db string
	if err := f.admin.QueryRow(f.ctx, "SELECT currentDatabase()").Scan(&db); err != nil {
		t.Fatalf("current database: %v", err)
	}
	return db
}

func f15180Review(t *testing.T, f botSetFixture, org string, repo uuid.UUID, number uint32, reviewer, reviewerType string, synced time.Time) {
	t.Helper()
	if err := f.admin.Exec(f.ctx, `INSERT INTO git_pull_request_reviews (repo_id, number, review_id, reviewer, state, submitted_at, last_synced, org_id, reviewer_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		repo, number, fmt.Sprintf("review-%d", number), reviewer, "COMMENTED", synced, synced, org, reviewerType); err != nil {
		t.Fatalf("seed review %d: %v", number, err)
	}
}

func f15180PullRequest(t *testing.T, f botSetFixture, org string, repo uuid.UUID, number uint32, name, authorType string, synced time.Time) {
	t.Helper()
	if err := f.admin.Exec(f.ctx, `INSERT INTO git_pull_requests (repo_id, number, author_name, author_email, created_at, last_synced, org_id, author_type) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		repo, number, name, (*string)(nil), synced, synced, org, authorType); err != nil {
		t.Fatalf("seed pull request %d: %v", number, err)
	}
}

func f15180Edge(t *testing.T, f botSetFixture, org string, repo uuid.UUID, day time.Time, reviewer, author string) {
	t.Helper()
	if err := f.admin.Exec(f.ctx, `INSERT INTO review_edges_daily (repo_id, day, reviewer, author, reviews_count, computed_at, org_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		repo, day, reviewer, author, uint32(1), time.Date(2030, 4, 1, 6, 0, 0, 0, time.UTC), org); err != nil {
		t.Fatalf("seed edge %s>%s: %v", reviewer, author, err)
	}
}

// f15180Seed writes the synthetic fixture and returns its two repositories and the org A window pair count. With cross false it
// leaves out the two cross-role rows (the unexercised arm).
func f15180Seed(t *testing.T, f botSetFixture, cross bool) (uuid.UUID, uuid.UUID, uint64) {
	t.Helper()
	r1, r2 := uuid.New(), uuid.New()
	t0 := time.Date(2030, 1, 5, 9, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	day := func(d int) time.Time { return time.Date(2030, 2, d, 0, 0, 0, 0, time.UTC) }
	// The provider flags (org A): a one-role bot per role, a both-roles bot, two bot -> user keys, a plain user.
	// With cross: a bot as a reviewer only (on r1) and a bot as a pull request author only (on r2).
	if cross {
		f15180Review(t, f, f15180OrgA, r1, 1, "rv-bot", "bot", t0)
		f15180PullRequest(t, f, f15180OrgA, r2, 2, "pr-bot", "bot", t0)
	}
	f15180Review(t, f, f15180OrgA, r1, 3, "both-bot", "bot", t0)
	f15180PullRequest(t, f, f15180OrgA, r1, 4, "both-bot", "bot", t0)
	f15180Review(t, f, f15180OrgA, r1, 5, "now-user", "bot", t0)
	f15180Review(t, f, f15180OrgA, r1, 5, "now-user", "user", t1)
	f15180PullRequest(t, f, f15180OrgA, r1, 6, "pr-now-user", "bot", t0)
	f15180PullRequest(t, f, f15180OrgA, r1, 6, "pr-now-user", "user", t1)
	f15180Review(t, f, f15180OrgA, r1, 7, "dev-a", "user", t0)
	// Another org: a bot reviewer on the same repository, and a user pull request.
	f15180Review(t, f, f15180OrgB, r1, 8, "elsewhere-bot", "bot", t0)
	f15180PullRequest(t, f, f15180OrgB, r1, 9, "dev-x", "user", t0)
	// The edges of org A in the window (2030-01-01 .. 2030-03-31), in order: the reviewer-only bot as the OTHER end (author) and
	// the author-only bot as the OTHER end (reviewer), both counted and cut; the both-roles bot in each role (not a one-role key);
	// the two bot -> user keys (not bots); a bot flagged in another org only; the [bot] suffix rule (not the flag rule); a plain
	// pair; the author-only bot as a reviewer on a repository where it is not flagged.
	edges := [][3]any{
		{r1, "dev-a", "rv-bot"},
		{r2, "pr-bot", "dev-b"},
		{r1, "both-bot", "dev-c"},
		{r1, "dev-c", "both-bot"},
		{r1, "dev-d", "now-user"},
		{r1, "pr-now-user", "dev-d"},
		{r1, "dev-e", "elsewhere-bot"},
		{r1, "helper[bot]", "dev-a"},
		{r1, "dev-a", "dev-b"},
		{r1, "pr-bot", "dev-b"},
	}
	for i, edge := range edges {
		f15180Edge(t, f, f15180OrgA, edge[0].(uuid.UUID), day(i+1), edge[1].(string), edge[2].(string))
	}
	// Out of the window, and another org.
	f15180Edge(t, f, f15180OrgA, r1, time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC), "dev-a", "rv-bot")
	f15180Edge(t, f, f15180OrgB, r1, day(1), "dev-x", "elsewhere-bot")
	return r1, r2, uint64(len(edges))
}

func TestF15180Form_ReadBackPassesOnASyntheticCrossRoleBot(t *testing.T) {
	f := newBotSetFixture(t)
	r1, r2, windowPairs := f15180Seed(t, f, true)
	statements := f15180Statements(t, f15180Database(t, f))
	results := make([][]f15180Row, len(statements))
	reads := make([]uint64, len(statements))
	for i, statement := range statements {
		rows, readRows, err := f15180Run(t, f, statement)
		if err != nil {
			t.Fatalf("statement %d: %v", i, err)
		}
		results[i], reads[i] = rows, readRows
	}
	s0, stmtR, stmt0, stmt1, stmt2, stmt3 := results[0], results[1], results[2], results[3], results[4], results[5]
	sizes := map[string][2]uint64{}
	t.Run("S0 three tables with rows", func(t *testing.T) {
		if len(s0) != 3 {
			t.Fatalf("S0 rows %d, want 3: %v", len(s0), s0)
		}
		for _, row := range s0 {
			if f15180Uint(t, row, "table_rows") == 0 {
				t.Errorf("S0 %s table_rows 0", row["table"])
			}
			sizes[row["table"]] = [2]uint64{f15180Uint(t, row, "table_rows"), f15180Uint(t, row, "active_parts")}
		}
	})
	t.Run("stmtR one replica on the one-node CI ClickHouse", func(t *testing.T) {
		if len(stmtR) != 1 || stmtR[0]["replicas"] != "1" {
			t.Errorf("stmtR %v, want replicas 1", stmtR)
		}
	})
	t.Run("stmt0 ORG-1 and the window control", func(t *testing.T) {
		if len(stmt0) != 1 {
			t.Fatalf("stmt0 rows %d", len(stmt0))
		}
		row := stmt0[0]
		for _, column := range []string{"edges_orgs", "reviews_orgs", "prs_orgs"} {
			if row[column] != "1" {
				t.Errorf("stmt0 %s = %s, want 1", column, row[column])
			}
		}
		if got := f15180Uint(t, row, "window_pairs"); got != windowPairs {
			t.Errorf("stmt0 window_pairs = %d, want %d (> 0)", got, windowPairs)
		}
	})
	t.Run("stmt1 counts exactly the two one-role bots seen as the other end", func(t *testing.T) {
		if len(stmt1) != 1 {
			t.Fatalf("stmt1 rows %d", len(stmt1))
		}
		row := stmt1[0]
		want := map[string]string{"cross_end_rows": "2", "cross_pairs": "2", "cross_keys": "2", "reviewer_only_as_author": "1", "author_only_as_reviewer": "1"}
		for column, value := range want {
			if row[column] != value {
				t.Errorf("stmt1 %s = %s, want %s", column, row[column], value)
			}
		}
		if !regexp.MustCompile("^[0-9a-f]{8}$").MatchString(row["sample_key8"]) {
			t.Errorf("stmt1 sample_key8 = %q, want 8 lowercase hex", row["sample_key8"])
		}
		var want8 string
		if err := f.admin.QueryRow(f.ctx, `SELECT substring(lower(hex(least(cityHash64(?, 'rv-bot'), cityHash64(?, 'pr-bot')))), 1, 8)`, r1.String(), r2.String()).Scan(&want8); err != nil {
			t.Fatalf("expected hash: %v", err)
		}
		if row["sample_key8"] != want8 {
			t.Errorf("stmt1 sample_key8 = %s, want %s (the min hash of the two seeded keys)", row["sample_key8"], want8)
		}
	})
	t.Run("stmt2 the pin statement keeps none of them", func(t *testing.T) {
		if len(stmt2) != 1 || stmt2[0]["cross_pairs_kept_at_pin"] != "0" {
			t.Errorf("stmt2 %v, want cross_pairs_kept_at_pin 0", stmt2)
		}
	})
	t.Run("stmt3 the control keeps all of them", func(t *testing.T) {
		if len(stmt1) != 1 || len(stmt3) != 1 || stmt3[0]["cross_pairs_kept_without_flag_rule"] != stmt1[0]["cross_pairs"] {
			t.Errorf("stmt3 %v, want cross_pairs_kept_without_flag_rule = the stmt1 cross_pairs (%v)", stmt3, stmt1)
		}
	})
	t.Run("each data statement reads within its scans", func(t *testing.T) {
		var partRows uint64
		if err := f.admin.QueryRow(f.ctx, "SELECT toUInt64(count()) FROM system.parts").Scan(&partRows); err != nil {
			t.Fatalf("count system.parts: %v", err)
		}
		edges, reviews, prs := sizes["review_edges_daily"], sizes["git_pull_request_reviews"], sizes["git_pull_requests"]
		for i, weights := range f15180Weights {
			g := edges[0]*weights[0] + reviews[0]*weights[1] + prs[0]*weights[2]
			// The gate reads system.parts in 4 scalar subqueries; system.parts lists every part on the server.
			bound := g + g/10 + 4*partRows + 4
			t.Logf("stmt%d read_rows %d, weighted rows G %d, server parts %d, bound %d", i, reads[i+2], g, partRows, bound)
			if reads[i+2] == 0 || reads[i+2] > bound {
				t.Errorf("stmt%d read_rows %d, want 1..%d", i, reads[i+2], bound)
			}
		}
	})
}

func TestF15180Form_EachCostGateStopsAtCapZero(t *testing.T) {
	f := newBotSetFixture(t)
	f15180Seed(t, f, true)
	statements := f15180Statements(t, f15180Database(t, f))
	for i, statement := range statements[2:] {
		t.Run(fmt.Sprintf("stmt%d", i), func(t *testing.T) {
			if strings.Count(statement, " > 20000000") != 1 || strings.Count(statement, "'STOP-COST-GATE'") != 1 {
				t.Fatalf("stmt%d holds %d rows caps and %d gate names, want 1 and 1", i, strings.Count(statement, " > 20000000"), strings.Count(statement, "'STOP-COST-GATE'"))
			}
			mutant := strings.Replace(statement, " > 20000000", " > 0", 1)
			if _, _, err := f15180Run(t, f, mutant); err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
				t.Errorf("stmt%d with its rows cap at 0 did not stop with STOP-COST-GATE: %v", i, err)
			}
		})
	}
}

func TestF15180Form_TheStatementsCanFail(t *testing.T) {
	t.Run("no cross-role bot: stmt1 reads NOT EXERCISED", func(t *testing.T) {
		f := newBotSetFixture(t)
		f15180Seed(t, f, false)
		statements := f15180Statements(t, f15180Database(t, f))
		rows, _, err := f15180Run(t, f, statements[3])
		if err != nil {
			t.Fatalf("stmt1: %v", err)
		}
		if len(rows) != 1 || rows[0]["cross_pairs"] != "0" {
			t.Errorf("stmt1 %v, want cross_pairs 0 (the both-roles, bot -> user, other-org and [bot] rows are not one-role bots)", rows)
		}
	})
	t.Run("the pin statement without its author NOT IN keeps the reviewer-only bot", func(t *testing.T) {
		f := newBotSetFixture(t)
		f15180Seed(t, f, true)
		statements := f15180Statements(t, f15180Database(t, f))
		stmt2 := statements[4]
		const blockEnd = "WHERE bot_key != '' AND bot_key != 'unknown'\n              )"
		start := strings.Index(stmt2, "AND (repo_id, author) NOT IN (")
		if start < 0 {
			t.Fatal("stmt2 holds no author NOT IN block")
		}
		// The first end of a bot set after the author NOT IN closes that block (its first branch ends before UNION ALL).
		end := strings.Index(stmt2[start:], blockEnd)
		if end < 0 {
			t.Fatal("stmt2 author NOT IN block has no end")
		}
		cut := start + end + len(blockEnd)
		mutant := stmt2[:start] + stmt2[cut:]
		rows, _, err := f15180Run(t, f, mutant)
		if err != nil {
			t.Fatalf("stmt2 mutant: %v", err)
		}
		if len(rows) != 1 || rows[0]["cross_pairs_kept_at_pin"] != "1" {
			t.Errorf("stmt2 without the author NOT IN: %v, want cross_pairs_kept_at_pin 1 (the reviewer-only bot as an author)", rows)
		}
	})
}
