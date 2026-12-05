//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// DO NOT MERGE (CHAOS-14919 FORM exec leg). The three run files of FORM-14919-RATE-3, .f0 copies: the lane run files with
// the org prefix swapped to f0f0f0f0 and nothing else (each sha256 is checked). Each runs as ONE call, as the prod ClickHouse
// connector runs it, on the chain head with synthetic rows (synthetic repo ids, days and hours relative to now): the pass
// path, every gate fired (code 395 before any data), the org, window, version, retraction, distinct-run and LIMIT rules
// mutated, and a second org under the prefix shown by the ORG-1 column.
const rate14919Stmt1SHA256 = "74822450c27aa6e847bc9beeadd68c88a317a54d3b8e96417a869276294db878"

const rate14919Stmt1 = `-- stmt1 R replica and size gate, controls. WANT "R|replicas=<1..10>|pr_rows_max=<n > 0>|md_rows_max=<n > 0>".
WITH
    (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) NOT BETWEEN 1 AND 10, 'STOP-REPLICA-GATE')
              + throwIf((SELECT max(r)
               FROM (SELECT hostName() AS h, sum(rows) AS r
                     FROM clusterAllReplicas('default', system.parts)
                     WHERE database = currentDatabase() AND table = 'ci_pipeline_runs' AND active
                     GROUP BY h)) >= 12000000, 'STOP-COST-GATE-PR')
              + throwIf((SELECT max(r)
               FROM (SELECT hostName() AS h, sum(rows) AS r
                     FROM clusterAllReplicas('default', system.parts)
                     WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active
                     GROUP BY h)) >= 4000000, 'STOP-COST-GATE-MD')) AS cost_gate,
    (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
    (SELECT max(r)
     FROM (SELECT hostName() AS h, sum(rows) AS r
           FROM clusterAllReplicas('default', system.parts)
           WHERE database = currentDatabase() AND table = 'ci_pipeline_runs' AND active
           GROUP BY h)) AS pr_rows_max,
    (SELECT max(r)
     FROM (SELECT hostName() AS h, sum(rows) AS r
           FROM clusterAllReplicas('default', system.parts)
           WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active
           GROUP BY h)) AS md_rows_max
SELECT concat('R|replicas=', toString(n_rep), '|pr_rows_max=', toString(pr_rows_max),
              '|md_rows_max=', toString(md_rows_max)) AS line
WHERE cost_gate = 0
`

const rate14919Stmt2SHA256 = "98879eccf039f76a9aa603fed2641f73752922f395b4b6b39b1b3df8f20b1e29"

const rate14919Stmt2 = `-- stmt2 DAY cases per day per repo over the last 30 days (newest row of each (repo, day), a retracted day reads absent). INFO.
WITH
    (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) NOT BETWEEN 1 AND 10, 'STOP-REPLICA-GATE')
              + throwIf((SELECT max(r)
               FROM (SELECT hostName() AS h, sum(rows) AS r
                     FROM clusterAllReplicas('default', system.parts)
                     WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active
                     GROUP BY h)) >= 4000000, 'STOP-COST-GATE-MD')) AS cost_gate
SELECT concat('DAY|repo=', left(toString(repo_id), 8), '|orgs=', toString(uniqExact(org_id)), '|days=', toString(count()),
              '|last_day_age_d=', toString(dateDiff('day', max(day), today())),
              '|cases_sum=', toString(sum(c)), '|cases_max_day=', toString(max(c)),
              '|cases_mean_day=', toString(round(avg(c)))) AS line
FROM (SELECT org_id, repo_id, day, argMax(total_cases, computed_at) AS c, argMax(retracted, computed_at) AS rt
      FROM testops_test_metrics_daily
      WHERE cost_gate = 0 AND startsWith(org_id, 'f0f0f0f0') AND day >= today() - 30
      GROUP BY org_id, repo_id, day)
WHERE rt = 0
GROUP BY repo_id
ORDER BY sum(c) DESC, repo_id
LIMIT 5
`

const rate14919Stmt3SHA256 = "5912e01a3062fbb5722b6fc596a2602377177ffc5fa42ed18024ca08fb5bdc13"

const rate14919Stmt3 = `-- stmt3 RUNH runs started per hour per repo over the last 30 days (hours with >= 1 run). INFO.
WITH
    (SELECT throwIf((SELECT count() FROM clusterAllReplicas('default', system.one)) NOT BETWEEN 1 AND 10, 'STOP-REPLICA-GATE')
              + throwIf((SELECT max(r)
               FROM (SELECT hostName() AS h, sum(rows) AS r
                     FROM clusterAllReplicas('default', system.parts)
                     WHERE database = currentDatabase() AND table = 'ci_pipeline_runs' AND active
                     GROUP BY h)) >= 12000000, 'STOP-COST-GATE-PR')) AS cost_gate
SELECT concat('RUNH|repo=', left(toString(repo_id), 8), '|orgs=', toString(uniqExact(org_id)), '|hours=', toString(count()), '|runs=', toString(sum(n)),
              '|runs_p50_h=', toString(quantileExact(0.5)(n)), '|runs_p95_h=', toString(quantileExact(0.95)(n)),
              '|runs_max_h=', toString(max(n)), '|last_run_age_d=', toString(dateDiff('day', max(hr), now()))) AS line
FROM (SELECT org_id, repo_id, toStartOfHour(started_at) AS hr, uniqExact(run_id) AS n
      FROM ci_pipeline_runs
      WHERE cost_gate = 0 AND startsWith(org_id, 'f0f0f0f0') AND started_at >= now() - INTERVAL 30 DAY
      GROUP BY org_id, repo_id, hr)
GROUP BY repo_id
ORDER BY sum(n) DESC, repo_id
LIMIT 5
`

const rate14919Org = "f0f0f0f0-1491-4000-8000-000000000001"

const rate14919OrgTwin = "f0f0f0f0-1491-4000-8000-000000000009"

const rate14919OrgOther = "e0e0e0e0-1491-4000-8000-000000000002"

type rate14919CH struct {
	ctx  context.Context
	conn driver.Conn
}

func rate14919Lines(ctx context.Context, conn driver.Conn, statement string) ([]string, error) {
	rows, err := conn.Query(ctx, statement)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		lines = append(lines, line)
	}
	return lines, rows.Err()
}

func (h *rate14919CH) exec(t *testing.T, statement string) {
	t.Helper()
	if err := h.conn.Exec(h.ctx, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func (h *rate14919CH) count(t *testing.T, statement string) uint64 {
	t.Helper()
	var n uint64
	if err := h.conn.QueryRow(h.ctx, statement).Scan(&n); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return n
}

func (h *rate14919CH) text(t *testing.T, statement string) string {
	t.Helper()
	var s string
	if err := h.conn.QueryRow(h.ctx, statement).Scan(&s); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return s
}

// rate14919Mutate replaces old with next; the text must hold old exactly n times.
func rate14919Mutate(t *testing.T, label, text, old, next string, n int) string {
	t.Helper()
	if got := strings.Count(text, old); got != n {
		t.Fatalf("%s: the text holds %q %d time(s), want %d", label, old, got, n)
	}
	return strings.ReplaceAll(text, old, next)
}

// runText runs one statement as one call, logs "RATE14919CH <label> <id> ..." with its query_log type and read_rows.
func (h *rate14919CH) runText(t *testing.T, label, id, statement string) ([]string, string, uint64, error) {
	t.Helper()
	comment := fmt.Sprintf("rate14919ch-%s-%s-%d", id, strings.ReplaceAll(label, " ", "_"), time.Now().UnixNano())
	qctx := clickhouse.Context(h.ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}))
	lines, err := rate14919Lines(qctx, h.conn, statement)
	h.exec(t, "SYSTEM FLUSH LOGS")
	var typ string
	var readRows uint64
	if qerr := h.conn.QueryRow(h.ctx, "SELECT toString(type), read_rows FROM system.query_log WHERE log_comment = ? AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1", comment).Scan(&typ, &readRows); qerr != nil {
		t.Errorf("RATE14919CH %s %s: no query_log row: %v", label, id, qerr)
	}
	if err != nil {
		t.Logf("RATE14919CH %s %s error type=%s read_rows=%d: %v", label, id, typ, readRows, err)
		return lines, typ, readRows, err
	}
	t.Logf("RATE14919CH %s %s type=%s read_rows=%d", label, id, typ, readRows)
	for index, line := range lines {
		t.Logf("RATE14919CH %s %s line %d %s", label, id, index, line)
	}
	return lines, typ, readRows, nil
}

func (h *rate14919CH) run(t *testing.T, label, id, statement string) ([]string, uint64) {
	t.Helper()
	lines, _, readRows, err := h.runText(t, label, id, statement)
	if err != nil {
		t.Fatalf("RATE14919CH %s %s: %v", label, id, err)
	}
	return lines, readRows
}

// fire sets one gate literal so the gate holds and wants its named stop (code 395) before any data is read.
func (h *rate14919CH) fire(t *testing.T, id, statement, old, next, stop string) {
	t.Helper()
	_, typ, readRows, err := h.runText(t, "fire", id, rate14919Mutate(t, "fire "+id, statement, old, next, 1))
	if err == nil || !strings.Contains(err.Error(), stop) || !strings.Contains(err.Error(), "395") {
		t.Errorf("RATE14919CH fire %s %q: err = %v, want code 395 %s", id, old, err, stop)
	}
	if typ != "ExceptionBeforeStart" {
		t.Errorf("RATE14919CH fire %s %q: query_log type %s read_rows %d, want ExceptionBeforeStart", id, old, typ, readRows)
	}
}

func rate14919Same(t *testing.T, label string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("RATE14919CH %s =\n%s\nwant\n%s", label, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func rate14919Changed(t *testing.T, label string, got, pass []string) {
	t.Helper()
	if strings.Join(got, "\n") == strings.Join(pass, "\n") {
		t.Errorf("RATE14919CH MUTANT %s SURVIVED", label)
	}
}

func TestFormExec14919RateClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	texts := map[string]string{"stmt1": rate14919Stmt1, "stmt2": rate14919Stmt2, "stmt3": rate14919Stmt3}
	shas := map[string]string{"stmt1": rate14919Stmt1SHA256, "stmt2": rate14919Stmt2SHA256, "stmt3": rate14919Stmt3SHA256}
	// The connector shape: ONE SELECT per call, <= 14,000 chars, no closing ';', no session or write verb outside literals.
	verbs := regexp.MustCompile(`(?i)\b(SET|SETTINGS|INSERT|ALTER|DROP|CREATE|TRUNCATE|EXPLAIN|FORMAT|OPTIMIZE|GRANT|KILL)\b`)
	literals := regexp.MustCompile(`'[^']*'`)
	for _, id := range []string{"stmt1", "stmt2", "stmt3"} {
		text := texts[id]
		sum := sha256.Sum256([]byte(text))
		if got := hex.EncodeToString(sum[:]); got != shas[id] {
			t.Fatalf("%s sha256 = %s, want %s (run/FORM-14919-RATE-3-%s.f0.sql)", id, got, shas[id], id)
		}
		if !strings.HasPrefix(text, "-- "+id+" ") || len(text) > 14000 || strings.Contains(text, ";") {
			t.Errorf("%s: not one statement under its marker, <= 14,000 chars, without ';'", id)
		}
		if found := verbs.FindAllString(literals.ReplaceAllString(text, "''"), -1); len(found) != 0 {
			t.Errorf("%s holds %v", id, found)
		}
		if strings.Count(text, "startsWith(org_id, 'f0f0f0f0')") != map[string]int{"stmt1": 0, "stmt2": 1, "stmt3": 1}[id] {
			t.Errorf("%s: the org prefix filter count is wrong", id)
		}
	}

	instance, err := containers.StartClickHouseIsolated(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	h := &rate14919CH{ctx: ctx, conn: conn}
	t.Logf("RATE14919CH ClickHouse version %s", h.text(t, "SELECT version()"))
	db, database, err := chmigrate.NewConnDB(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := chmigrate.LoadBaseline()
	if err != nil {
		t.Fatal(err)
	}
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chmigrate.Upgrade(ctx, db, baseline, chain); err != nil {
		t.Fatalf("upgrade %s to the head: %v", database, err)
	}

	// Fixtures, one part per INSERT (merges stopped, so the row versions stay apart).
	h.exec(t, "SYSTEM STOP MERGES testops_test_metrics_daily")
	h.exec(t, "SYSTEM STOP MERGES ci_pipeline_runs")
	repo := func(kind string, n int) string { return fmt.Sprintf("%s%06x-1491-4000-8000-%012x", kind, n, n) }
	daily := func(org string, n, dayAgo, cases, computedAgoHours, retracted int) {
		h.exec(t, fmt.Sprintf("INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, total_cases, computed_at, retracted) VALUES ('%s', toUUID('%s'), today() - %d, %d, now() - toIntervalHour(%d), %d)",
			org, repo("d1", n), dayAgo, cases, computedAgoHours, retracted))
	}
	// Daily repo 1: days 13, 14 (two versions: the older 5000, the newer 2000), 15; day 16 retracted by its newest row; day 40
	// outside the window. Repos 2-6 one day each; repo 6 falls under LIMIT 5. Repo 7 in another org.
	daily(rate14919Org, 1, 13, 1000, 1, 0)
	daily(rate14919Org, 1, 14, 5000, 2, 0)
	daily(rate14919Org, 1, 14, 2000, 1, 0)
	daily(rate14919Org, 1, 15, 3000, 1, 0)
	daily(rate14919Org, 1, 16, 7000, 2, 0)
	daily(rate14919Org, 1, 16, 7000, 1, 1)
	daily(rate14919Org, 1, 40, 99999, 1, 0)
	for n, cases := range map[int]int{2: 5000, 3: 4000, 4: 3000, 5: 2000, 6: 1000} {
		daily(rate14919Org, n, n-1, cases, 1, 0)
	}
	daily(rate14919OrgOther, 7, 1, 100000, 1, 0)

	t0 := h.text(t, "SELECT toString(toStartOfHour(now('UTC') - INTERVAL 10 DAY))")
	runs := func(org string, n int, prefix string, hoursBack, from, count, syncedAgoMinutes int) {
		h.exec(t, fmt.Sprintf("INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, started_at, last_synced) SELECT '%s', toUUID('%s'), concat('%s-', toString(number)), toDateTime64('%s', 3, 'UTC') - toIntervalHour(%d) + toIntervalMinute(10), now64(3) - toIntervalMinute(%d) FROM numbers(%d, %d)",
			org, repo("b2", n), prefix, t0, hoursBack, syncedAgoMinutes, from, count))
	}
	// Run repo 1: hour t0 = 5 runs + 2 of them again (row versions), t0 - 1 h = 1 run, t0 - 2 h = 3 runs, t0 - 30 d = 50 runs
	// (outside the window). Repos 2-6 one hour each; repo 6 falls under LIMIT 5. Repo 7 in another org.
	runs(rate14919Org, 1, "a", 0, 0, 5, 30)
	runs(rate14919Org, 1, "a", 0, 0, 2, 10)
	runs(rate14919Org, 1, "b", 1, 0, 1, 30)
	runs(rate14919Org, 1, "c", 2, 0, 3, 30)
	runs(rate14919Org, 1, "d", 720, 0, 50, 30)
	for n, count := range map[int]int{2: 8, 3: 7, 4: 6, 5: 4, 6: 2} {
		runs(rate14919Org, n, "e", 0, 0, count, 30)
	}
	runs(rate14919OrgOther, 7, "f", 0, 0, 100, 30)

	prRows := h.count(t, "SELECT count() FROM ci_pipeline_runs")
	mdRows := h.count(t, "SELECT count() FROM testops_test_metrics_daily")
	allParts := h.count(t, "SELECT count() FROM system.parts")
	if prRows != 188 || mdRows != 13 {
		t.Fatalf("fixture: ci_pipeline_runs %d rows, testops_test_metrics_daily %d rows, want 188 and 13", prRows, mdRows)
	}
	age := h.count(t, fmt.Sprintf("SELECT toUInt64(dateDiff('day', toDateTime64('%s', 3, 'UTC'), now()))", t0))

	pass1, readRows := h.run(t, "pass", "stmt1", rate14919Stmt1)
	rate14919Same(t, "pass stmt1", pass1, []string{fmt.Sprintf("R|replicas=1|pr_rows_max=%d|md_rows_max=%d", prRows, mdRows)})
	if readRows > 4*allParts+20 {
		t.Errorf("pass stmt1 read_rows = %d, want <= 4P + 20 = %d", readRows, 4*allParts+20)
	}
	pass2, readRows := h.run(t, "pass", "stmt2", rate14919Stmt2)
	rate14919Same(t, "pass stmt2", pass2, []string{
		"DAY|repo=d1000001|orgs=1|days=3|last_day_age_d=13|cases_sum=6000|cases_max_day=3000|cases_mean_day=2000",
		"DAY|repo=d1000002|orgs=1|days=1|last_day_age_d=1|cases_sum=5000|cases_max_day=5000|cases_mean_day=5000",
		"DAY|repo=d1000003|orgs=1|days=1|last_day_age_d=2|cases_sum=4000|cases_max_day=4000|cases_mean_day=4000",
		"DAY|repo=d1000004|orgs=1|days=1|last_day_age_d=3|cases_sum=3000|cases_max_day=3000|cases_mean_day=3000",
		"DAY|repo=d1000005|orgs=1|days=1|last_day_age_d=4|cases_sum=2000|cases_max_day=2000|cases_mean_day=2000",
	})
	if readRows == 0 || readRows > mdRows+allParts+10 {
		t.Errorf("pass stmt2 read_rows = %d, want in [1, R + P + 10 = %d]", readRows, mdRows+allParts+10)
	}
	pass3, readRows := h.run(t, "pass", "stmt3", rate14919Stmt3)
	runLine := func(n, hours, total, p50, p95, peak int) string {
		return fmt.Sprintf("RUNH|repo=b2%06x|orgs=1|hours=%d|runs=%d|runs_p50_h=%d|runs_p95_h=%d|runs_max_h=%d|last_run_age_d=%d", n, hours, total, p50, p95, peak, age)
	}
	rate14919Same(t, "pass stmt3", pass3, []string{runLine(1, 3, 9, 3, 5, 5), runLine(2, 1, 8, 8, 8, 8), runLine(3, 1, 7, 7, 7, 7), runLine(4, 1, 6, 6, 6, 6), runLine(5, 1, 4, 4, 4, 4)})
	if readRows == 0 || readRows > prRows+allParts+10 {
		t.Errorf("pass stmt3 read_rows = %d, want in [1, R + P + 10 = %d]", readRows, prRows+allParts+10)
	}

	// Every gate fires before any data is read.
	h.fire(t, "stmt1", rate14919Stmt1, "NOT BETWEEN 1 AND 10", "NOT BETWEEN 0 AND 0", "STOP-REPLICA-GATE")
	h.fire(t, "stmt1", rate14919Stmt1, ">= 12000000", ">= 0", "STOP-COST-GATE-PR")
	h.fire(t, "stmt1", rate14919Stmt1, ">= 4000000", ">= 0", "STOP-COST-GATE-MD")
	h.fire(t, "stmt2", rate14919Stmt2, "NOT BETWEEN 1 AND 10", "NOT BETWEEN 0 AND 0", "STOP-REPLICA-GATE")
	h.fire(t, "stmt2", rate14919Stmt2, ">= 4000000", ">= 0", "STOP-COST-GATE-MD")
	h.fire(t, "stmt3", rate14919Stmt3, "NOT BETWEEN 1 AND 10", "NOT BETWEEN 0 AND 0", "STOP-REPLICA-GATE")
	h.fire(t, "stmt3", rate14919Stmt3, ">= 12000000", ">= 0", "STOP-COST-GATE-PR")

	// Rule mutants: each changes the lines.
	for _, mutant := range []struct {
		name, id, old, next string
	}{
		{"stmt2-other-org", "stmt2", "'f0f0f0f0'", "'e0e0e0e0'"},
		{"stmt2-window", "stmt2", "today() - 30", "today() - 60"},
		{"stmt2-any-version", "stmt2", "argMax(total_cases, computed_at)", "max(total_cases)"},
		{"stmt2-retracted-kept", "stmt2", "WHERE rt = 0", "WHERE rt >= 0"},
		{"stmt2-limit", "stmt2", "LIMIT 5", "LIMIT 6"},
		{"stmt3-other-org", "stmt3", "'f0f0f0f0'", "'e0e0e0e0'"},
		{"stmt3-window", "stmt3", "INTERVAL 30 DAY", "INTERVAL 60 DAY"},
		{"stmt3-row-versions", "stmt3", "uniqExact(run_id)", "count()"},
		{"stmt3-limit", "stmt3", "LIMIT 5", "LIMIT 6"},
	} {
		pass := map[string][]string{"stmt2": pass2, "stmt3": pass3}[mutant.id]
		got, _ := h.run(t, "mut_"+mutant.name, mutant.id, rate14919Mutate(t, mutant.name, texts[mutant.id], mutant.old, mutant.next, 1))
		rate14919Changed(t, mutant.name, got, pass)
	}

	// A second org under the prefix on repo 2 of each table: ORG-1 shows orgs=2 on that line.
	h.exec(t, fmt.Sprintf("INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, total_cases, computed_at, retracted) VALUES ('%s', toUUID('%s'), today() - 1, 10, now(), 0)", rate14919OrgTwin, repo("d1", 2)))
	runs(rate14919OrgTwin, 2, "g", 0, 0, 1, 30)
	twin2, _ := h.run(t, "twin_org", "stmt2", rate14919Stmt2)
	twin3, _ := h.run(t, "twin_org", "stmt3", rate14919Stmt3)
	if len(twin2) < 2 || !strings.HasPrefix(twin2[1], "DAY|repo=d1000002|orgs=2|") {
		t.Errorf("twin_org stmt2 = %v, want repo d1000002 with orgs=2", twin2)
	}
	if len(twin3) < 2 || !strings.HasPrefix(twin3[1], "RUNH|repo=b2000002|orgs=2|") {
		t.Errorf("twin_org stmt3 = %v, want repo b2000002 with orgs=2", twin3)
	}
}
