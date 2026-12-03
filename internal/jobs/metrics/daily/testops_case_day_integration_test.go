//go:build integration

package daily

// CHAOS-13930: the case reads take the day of a case row from ONE read of the suite rows (testopspooled.CaseSuiteDays), the
// newest-attempt and retired-slot rule computed there by window functions. These cells hold that read to the fragment rule it
// re-states, and to the cost of the reads it replaces.

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/testops"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/testopspooled"
)

const (
	caseDayRunRetired, caseDayRunTwoSlot, caseDayRunLegacy, caseDayRunStraddle = "43600013931", "43600013932", "43600013933", "43600013934"

	// caseDayBaseReaderFile is `git show bb9944d52c55:internal/jobs/metrics/daily/testops_native_clickhouse.go` (blob
	// 6afce2acffe29dec13ac0068ddd798eae620ab4c), the reader before CHAOS-13930, pinned by its sha256.
	caseDayBaseReaderFile   = "chaos13930_base_testops_native_clickhouse.go.txt"
	caseDayBaseReaderSHA256 = "b8dfde9f72c111679db664aa6649d6ba268ccf821e69faa250d510c5e0e253d2"
)

// caseDayFixture syncs, into one org on f3's day D, a run with a retired slot and a kept flaky slot, a run with a slot carried on
// D and a slot re-run on D+1, the same run shape with attempt 1 re-keyed as pre-slot rows, and a slot whose suites straddle
// midnight.
func caseDayFixture(t *testing.T, e *f3Env, org string) {
	t.Helper()
	day := time.Date(2026, 7, 22, 0, 0, 0, 0, time.UTC)
	retiredTwoAttemptRun(t, e.stack, org, caseDayRunRetired, day, true)
	first, second := f3TwoSlotAttempts(t)
	e.stack.pass(t, org, caseDayRunTwoSlot, day.Add(10*time.Hour), first)
	e.stack.pass(t, org, caseDayRunTwoSlot, day.Add(24*time.Hour), second)
	e.stack.pass(t, org, caseDayRunLegacy, day.Add(10*time.Hour), first)
	e.toLegacyBy(org, caseDayRunLegacy, 1, func(suite string) string { return map[string]string{"pkg/a": "9501", "pkg/b": "9502"}[suite] })
	e.stack.pass(t, org, caseDayRunLegacy, day.Add(24*time.Hour), second)
	report := legacyF3Zip(t, `<testsuites>`+
		`<testsuite name="pkg/q1" time="1" timestamp="2026-07-22T23:58:00Z">`+f3Case("TestQ1", "passed")+`</testsuite>`+
		`<testsuite name="pkg/q2" time="1" timestamp="2026-07-23T00:02:00Z">`+f3Case("TestQ2", "failed")+`</testsuite>`+
		`</testsuites>`)
	e.stack.pass(t, org, caseDayRunStraddle, day.Add(23*time.Hour), attemptsRunState{attempt: 1, started: "2026-07-22T23:50:00Z",
		updated: "2026-07-22T23:59:50Z", artifacts: []attemptsArtifact{{9901, "go-test-q", "2026-07-22T23:59:30Z", false, report}}})
}

func (e *f3Env) keys(query string, args ...any) []string {
	e.t.Helper()
	rows, err := e.stack.conn.Query(e.ctx, query, args...)
	if err != nil {
		e.t.Fatalf("%v\n%s", err, query)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var run, suite string
		if err := rows.Scan(&run, &suite); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, run+"/"+suite)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

// The windowed rule of CaseSuiteRows keeps exactly the rows SuiteRowsNewestAttempt keeps (kept_slotted, legacy_kept) and the rows
// SuiteRowsNotRetired keeps (slot_alive, legacy_alive), over the same runs: the runs with a suite in the window.
func TestCaseSuiteRowsKeepTheFragmentRule(t *testing.T) {
	e := f3Start(t)
	org := "case-day-parity-" + uuid.NewString()[:8]
	caseDayFixture(t, e, org)
	repo := e.stack.repoID(t, org)
	day := time.Date(2026, 7, 22, 0, 0, 0, 0, time.UTC)
	args := testopsCaseArgs(org, repo, "", day.AddDate(0, 0, -29), day, day.Add(48*time.Hour))
	scope := testopspooled.Scope{RepoIDsParam: "repo_ids", WindowStartParam: "history_start", WindowEndParam: "end"}
	rows := testopspooled.CaseSuiteRows(testopspooled.CaseDays{RepoIDsParam: "repo_ids", RunsFromParam: "history_start", StartParam: "start",
		EndParam: "end", HistoryStartParam: "history_start"})
	source := `SELECT s.run_id, s.suite_id FROM test_suite_results AS s FINAL WHERE s.org_id = {org_id:String} AND s.repo_id IN {repo_ids:Array(UUID)}
  AND s.run_id IN (SELECT run_id` + testopspooled.SuiteWindowSource("repo_ids", "history_start", "end") + `) AND `
	all := e.keys(`SELECT run_id, suite_id FROM `+rows, args...)
	for _, c := range []struct {
		name, fragment, flags string
	}{
		{"kept", testopspooled.SuiteRowsNewestAttempt("s", scope), "kept_slotted = 1 OR legacy_kept = 1"},
		{"alive", testopspooled.SuiteRowsNotRetired("s", scope), "slot_alive = 1 OR legacy_alive = 1"},
	} {
		want := e.keys(source+c.fragment, args...)
		got := e.keys(`SELECT run_id, suite_id FROM `+rows+` WHERE `+c.flags, args...)
		t.Logf("F13930PARITY %s: fragment %d rows, windowed %d rows, of %d", c.name, len(want), len(got), len(all))
		if len(want) == 0 || len(want) == len(all) {
			t.Fatalf("%s: the fragment keeps %d of %d rows; the fixture does not test the rule", c.name, len(want), len(all))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: the windowed rule keeps\n%v\nthe fragment keeps\n%v", c.name, got, want)
		}
	}
}

// caseDayStatementCost is the rows read and the peak memory of the one statement that holds marker, logged under comment.
func (e *f3Env) caseDayStatementCost(comment, marker string) (readRows, memory uint64) {
	e.t.Helper()
	var statements, unbound uint64
	if err := e.stack.conn.QueryRow(e.ctx, `SELECT count(), sum(read_rows), toUInt64(max(memory_usage)),
  countIf(NOT (Settings['max_threads'] = '4' OR (Settings['max_threads'] = '' AND (SELECT value FROM system.settings WHERE name = 'max_threads') IN ('4', 'auto(4)'))))
FROM system.query_log WHERE log_comment = ? AND type = 'QueryFinish' AND position(query, ?) > 0`, comment, marker).
		Scan(&statements, &readRows, &memory, &unbound); err != nil {
		e.t.Fatal(err)
	}
	if statements != 1 {
		e.t.Fatalf("%s: query_log holds %d finished statements with %q, want 1", comment, statements, marker)
	}
	if unbound != 0 {
		e.t.Fatalf("%s: the statement did not run at max_threads 4; its peak would measure the runner, not the statement", comment)
	}
	return readRows, memory
}

// The case reads after CHAOS-13930 read no more rows than the reads they replace, and peak at most 25 % + 4 MiB above them, on one
// fixture (one container, merges stopped) at the same max_threads. The base statements are the base source's own text.
func TestTestopsCaseDayReadCostAgainstThePin(t *testing.T) {
	e := f3Start(t)
	org := "case-day-cost-" + uuid.NewString()[:8]
	// The fixture's pre-slot re-key runs ALTER ... DELETE with mutations_sync, which waits on merges: stop them after it.
	caseDayFixture(t, e, org)
	for _, table := range []string{"test_suite_results", "test_case_results", "ci_pipeline_runs"} {
		e.exec("SYSTEM STOP MERGES " + table)
	}
	repo := e.stack.repoID(t, org)
	e.exec(`INSERT INTO repos (id, repo, provider, org_id, settings, created_at, last_synced) VALUES (?, 'acme/api', 'github', ?, ?, now(), now())`,
		repo.String(), org, `{"default_branch":"main"}`)
	day := time.Date(2026, 7, 22, 0, 0, 0, 0, time.UTC)
	historyStart, start, end := day.AddDate(0, 0, -29), day, day.Add(24*time.Hour)
	values := map[string]string{
		"offDefaultCTE":                  offDefaultRunsCTE,
		"offDefaultRunsCTE":              offDefaultRunsCTE,
		"offDefaultExclusion":            "\n        AND run_id NOT IN (SELECT run_id FROM off_default)",
		"testopsKeptSuitesToday":         testopsKeptSuitesToday,
		"testopsCaseSuitesNotRetired":    testopsCaseSuitesNotRetired,
		"testopsHistorySuitesNotRetired": testopspooled.SuiteRowsNotRetired("", testopspooled.Scope{RepoIDsParam: "repo_ids", WindowStartParam: "history_start", WindowEndParam: "start"}),
	}
	caseArgs := testopsCaseArgs(org, repo, "main", historyStart, start, end)
	run := func(comment string, statement func(context.Context) error) {
		t.Helper()
		ctx := clickhouse.Context(e.ctx, clickhouse.WithSettings(clickhouse.Settings{"max_threads": 4, "log_comment": comment}))
		if err := statement(ctx); err != nil {
			t.Fatalf("%s: %v", comment, err)
		}
	}
	drain := func(sql string, args []any) func(context.Context) error {
		return func(ctx context.Context) error {
			rows, err := e.stack.conn.Query(ctx, sql, args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
			}
			return rows.Err()
		}
	}
	id := uuid.NewString()[:8]
	cells := []struct {
		name       string
		base, head func(context.Context) error
	}{
		{"case aggregate",
			drain(pinnedReaderSQL(t, caseDayBaseReaderFile, caseDayBaseReaderSHA256, "loadNativeTestopsCaseAggregate", values),
				append(slices.Clone(caseArgs), clickhouse.Named("failure_statuses", testopsFailureStatuses))),
			func(ctx context.Context) error {
				_, err := loadNativeTestopsCaseAggregate(ctx, e.stack.conn, testops.NewTestAccumulator(repo, "", nil), org, repo, historyStart, start, end)
				return err
			}},
		{"off-default check",
			drain(pinnedReaderSQL(t, caseDayBaseReaderFile, caseDayBaseReaderSHA256, "hasNativeTestopsOffDefaultCaseToday", values), caseArgs),
			func(ctx context.Context) error {
				_, err := hasNativeTestopsOffDefaultCaseToday(ctx, e.stack.conn, org, repo, "main", historyStart, start, end)
				return err
			}},
	}
	for index, cell := range cells {
		run(fmt.Sprintf("f13930-base-%d-%s", index, id), cell.base)
		run(fmt.Sprintf("f13930-head-%d-%s", index, id), cell.head)
	}
	e.exec("SYSTEM FLUSH LOGS")
	for index, cell := range cells {
		baseRows, baseMemory := e.caseDayStatementCost(fmt.Sprintf("f13930-base-%d-%s", index, id), "test_case_results")
		headRows, headMemory := e.caseDayStatementCost(fmt.Sprintf("f13930-head-%d-%s", index, id), "test_case_results")
		t.Logf("F13930COST %s: base read_rows=%d memory=%d | head read_rows=%d memory=%d", cell.name, baseRows, baseMemory, headRows, headMemory)
		if headRows > baseRows {
			t.Errorf("%s: head reads %d rows, the base %d; want no more", cell.name, headRows, baseRows)
		}
		// The fixed per-query allocation dominates at this 17-row fixture; scaling is guarded by the 2 x 16,385-suite cell.
		if limit := baseMemory + baseMemory/4 + 4<<20; headMemory > limit {
			t.Errorf("%s: head peak %d bytes, the base %d; want at most 125 %% + 4 MiB", cell.name, headMemory, baseMemory)
		}
	}
}
