//go:build integration

package analytics

// CHAOS-14832: the raw arm of testopspooled.SuiteRunsSource takes "a newest attempt lists the id" and "a retired slot lists the
// id" per legacy row. The text before the change (ops aee03d35, verbatim below) took them as run-wide id arrays, a window
// aggregate over (repo_id, run_id) that puts the run's whole array on every row of the run: memory rows x ids. The memory
// cell reads one run of 12,000 slotted suites that each list one legacy id, plus their 12,000 legacy rows, under
// max_memory_usage 1 GiB: the head read is served with the rule applied and a peak under 256 MiB; the window-array text is
// refused (the product shape, about 24,000 rows x 12,000 ids). The differential cell serves the head and the window-array
// text on runs whose slotted rows list several legacy ids each (newest and older attempts, a retired slot, a retracted row,
// a second run with the same suite ids), on a co-owned repository and a repository of one owner: the same rows, and the
// same TEAM, ORG and REPO series.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	stdclickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/graph/model"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/testopspooled"
)

// suiteRunsSourceWindowArrays is testopspooled.SuiteRunsSource at ops aee03d35, rendered by a named test at that commit.
const suiteRunsSourceWindowArrays = `(
    SELECT org_id, repo_id, service_id, day, duration_sample
    FROM (
        SELECT
            org_id,
            repo_id,
            stored_service_id AS service_id,
            day,
            stored_duration AS duration_sample
        FROM (
            SELECT org_id, repo_id, day, pooled_samples_stored, pooled_service_ids, pooled_durations
            FROM testops_test_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
            LIMIT 1 BY org_id, repo_id, day
        )
        ARRAY JOIN pooled_service_ids AS stored_service_id, pooled_durations AS stored_duration
        WHERE pooled_samples_stored = 1
        UNION ALL
        SELECT org_id, repo_id, service_id, day, duration_sample
        FROM (
            SELECT org_id, repo_id, service_id, day, duration_sample, suite_id, report_slot, retracted, run_attempt, newest_attempt,
                slot_retired,
                groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND run_attempt = newest_attempt) OVER (PARTITION BY repo_id, run_id) AS newest_legacy_ids,
                groupUniqArrayArrayIf(legacy_suite_ids, report_slot != '' AND slot_retired = 1) OVER (PARTITION BY repo_id, run_id) AS retired_legacy_ids
            FROM (
                SELECT org_id, repo_id, run_id, service_id, suite_id, report_slot, retracted, run_attempt, legacy_suite_ids,
                    toDate(coalesce(started_at, finished_at)) AS day,
                    if(duration_seconds >= 0, duration_seconds, NULL) AS duration_sample,
                    max(run_attempt) OVER (PARTITION BY repo_id, run_id, report_slot) AS newest_attempt,
                    argMax(retracted, (run_attempt, last_synced, retracted)) OVER (PARTITION BY repo_id, run_id, report_slot) AS slot_retired
                FROM test_suite_results FINAL
                WHERE org_id = {org_id:String}
                  AND repo_id IN (SELECT repo_id FROM (SELECT repo_id, day FROM (
            SELECT org_id, repo_id, day, pooled_samples_stored
            FROM testops_test_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
            LIMIT 1 BY org_id, repo_id, day
        ) WHERE pooled_samples_stored != 1 AND (repo_id, day) NOT IN (
            SELECT repo_id, day FROM testops_test_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            GROUP BY repo_id, day
            HAVING tupleElement(max((computed_at, 1 - retracted)), 2) = 0)))
            )
        )
        WHERE day >= {start_date:Date} AND day < {end_date:Date}
          AND (repo_id, day) IN (SELECT repo_id, day FROM (
            SELECT org_id, repo_id, day, pooled_samples_stored
            FROM testops_test_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            ORDER BY computed_at DESC, cityHash64(tuple(*)) DESC
            LIMIT 1 BY org_id, repo_id, day
        ) WHERE pooled_samples_stored != 1 AND (repo_id, day) NOT IN (
            SELECT repo_id, day FROM testops_test_metrics_daily
            WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
            GROUP BY repo_id, day
            HAVING tupleElement(max((computed_at, 1 - retracted)), 2) = 0))
          AND ((report_slot != '' AND run_attempt = newest_attempt AND retracted = 0 AND slot_retired = 0)
            OR (report_slot = '' AND NOT has(newest_legacy_ids, suite_id) AND NOT has(retired_legacy_ids, suite_id)))
    )
    WHERE (repo_id, day) IN (
        SELECT repo_id, day FROM testops_test_metrics_daily
        WHERE org_id = {org_id:String} AND day >= {start_date:Date} AND day < {end_date:Date}
        GROUP BY repo_id, day
        HAVING (tupleElement(max((testops_test_metrics_daily.computed_at, 1 - testops_test_metrics_daily.retracted)), 2) = 1))
) AS testops_suite_runs`

const suiteRunsSourceWindowArraysSHA256 = "236f91e6da74ee1b88310b06c5641dc201ca94846c63b75234d9d59306ced7d0"

func checkWindowArraysText(t *testing.T) {
	t.Helper()
	if sum := sha256.Sum256([]byte(suiteRunsSourceWindowArrays)); hex.EncodeToString(sum[:]) != suiteRunsSourceWindowArraysSHA256 {
		t.Fatalf("the window-array reference text changed: sha256 %x", sum)
	}
}

// legacyIDsParams are the bound parameters of a pooled read of the window of tsInput.
func legacyIDsParams(org string) []any {
	return []any{stdclickhouse.Named("org_id", org), stdclickhouse.Named("start_date", "2026-01-01"), stdclickhouse.Named("end_date", "2026-01-07")}
}

func TestTestopsPooledSuiteLegacyIdReadIsLinearInRowsAndIds(t *testing.T) {
	checkWindowArraysText(t)
	e := startOwnersEnv(t)
	const org = "f0f0f0f0-0000-4000-8000-000000014832"
	const repo = "f0f0f0f0-0000-4000-8000-00000014832a"
	const slotted, plain = 12_000, 100
	const memoryLimit, memoryCap = 1 << 30, 256 << 20
	var version string
	if err := e.admin.QueryRow(e.ctx, `SELECT version()`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	// One run: slotted suites of one slot (attempt 1), each listing one legacy id; the legacy rows of those ids (listed by the
	// newest attempt: not served); plain legacy rows no slot lists (served). Every row starts on day1 with a duration.
	e.exec(fmt.Sprintf(`INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count,
  skipped_count, duration_seconds, started_at, finished_at, org_id, last_synced, report_slot, run_attempt, legacy_suite_ids)
SELECT toUUID('%s'), 'r-14832', concat('c14832-slot-', toString(number)), 'pkg', 1, 1, 0, 0, toFloat64(number %% 600),
  addMilliseconds(toDateTime64('2026-01-02 00:00:00', 3, 'UTC'), number), NULL, '%s', toDateTime64('2026-01-09 00:00:00', 3, 'UTC'),
  'slot', 1, [concat('c14832-legacy-', toString(number))]
FROM numbers(%d)`, repo, org, slotted))
	e.exec(fmt.Sprintf(`INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count,
  skipped_count, duration_seconds, started_at, finished_at, org_id, last_synced, report_slot, run_attempt)
SELECT toUUID('%s'), 'r-14832', if(number < %d, concat('c14832-legacy-', toString(number)), concat('c14832-plain-', toString(number))),
  'pkg', 1, 1, 0, 0, toFloat64(number %% 600), addMilliseconds(toDateTime64('2026-01-02 00:00:00', 3, 'UTC'), number), NULL, '%s',
  toDateTime64('2026-01-09 00:00:00', 3, 'UTC'), '', 0
FROM numbers(%d)`, repo, slotted, org, slotted+plain))
	// day1's newest daily row holds no samples: the raw arm reads the run.
	e.exec(`INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, computed_at) VALUES (?, ?, ?, now())`, repo, day1, org)
	var ids uint64
	if err := e.admin.QueryRow(e.ctx, `SELECT sum(length(legacy_suite_ids)) FROM test_suite_results FINAL WHERE org_id = ?`, org).Scan(&ids); err != nil {
		t.Fatal(err)
	}
	if ids != slotted {
		t.Fatalf("control: the run lists %d legacy ids, want %d", ids, slotted)
	}

	read := func(label, source string) (samples, memory uint64, err error) {
		t.Helper()
		id := "c14832-" + label + "-" + uuid.NewString()[:8]
		ctx := stdclickhouse.Context(e.ctx, stdclickhouse.WithQueryID(id))
		err = e.admin.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s SETTINGS max_rows_to_read = 0, max_threads = 4, max_memory_usage = %d", source, memoryLimit),
			legacyIDsParams(org)...).Scan(&samples)
		if err != nil {
			t.Logf("CELL14832 %s %s: refused under max_memory_usage %d: %v", version, label, memoryLimit, err)
			return 0, 0, err
		}
		e.exec(`SYSTEM FLUSH LOGS`)
		if qerr := e.admin.QueryRow(e.ctx, `SELECT memory_usage FROM system.query_log WHERE query_id = ? AND type = 'QueryFinish'`, id).Scan(&memory); qerr != nil {
			t.Fatalf("%s query_log: %v", label, qerr)
		}
		t.Logf("CELL14832 %s %s: %d samples, peak memory_usage %d bytes (%d rows, %d listed ids)", version, label, samples, memory, 2*slotted+plain, ids)
		return samples, memory, nil
	}

	samples, memory, err := read("head", testopspooled.SuiteRunsSource)
	if err != nil {
		t.Errorf("%s: the pooled suite read is refused under max_memory_usage %d on %d rows listing %d ids: %v; want served (memory linear in rows + ids)",
			version, memoryLimit, 2*slotted+plain, ids, err)
	} else {
		if samples != slotted+plain {
			t.Errorf("%s: the pooled suite read serves %d samples, want %d (the slotted suites and the unlisted legacy rows; a listed legacy row is not a sample)",
				version, samples, slotted+plain)
		}
		if memory > memoryCap {
			t.Errorf("%s: the pooled suite read uses %d bytes, want at most %d", version, memory, memoryCap)
		}
	}
	// The planted defect: the window-array text holds the run's id array on each row. The cell must see it refused.
	if _, memory, err := read("window-arrays", suiteRunsSourceWindowArrays); err == nil {
		t.Errorf("MUTANT14832 window-arrays red=false: the window-array text is served at peak %d bytes under max_memory_usage %d: the fixture does not reach the rows x ids shape",
			memory, memoryLimit)
	} else if !strings.Contains(err.Error(), "241") && !strings.Contains(err.Error(), "MEMORY_LIMIT_EXCEEDED") {
		t.Errorf("MUTANT14832 window-arrays: refused for another reason than memory: %v", err)
	} else {
		t.Logf("MUTANT14832 window-arrays red=true")
	}
}

func TestTestopsPooledSuiteLegacyIdsServeTheWindowArrayReadersRows(t *testing.T) {
	checkWindowArraysText(t)
	e := startOwnersEnv(t)
	const org = "f0f0f0f0-0000-4000-8000-000000014833"
	const coOwned, single = "f0f0f0f0-0000-4000-8000-00000014833a", "f0f0f0f0-0000-4000-8000-00000014833b"
	e.repo(org, coOwned, "acme/co-owned")
	e.owner(org, "team-a", coOwned, "acme/co-owned", 1, openFrom(), nil)
	e.owner(org, "team-b", coOwned, "acme/co-owned", 0, openFrom(), nil)
	e.repo(org, single, "acme/single")
	e.owner(org, "team-a", single, "acme/single", 1, openFrom(), nil)

	type suiteRow struct {
		run, suite, slot string
		attempt          uint32
		retracted        uint8
		legacy           []string
		synced           string
		duration         float64
	}
	seed := func(repo string, base float64) {
		t.Helper()
		rows := []suiteRow{
			// Slot a: attempt 1 lists L1-L5; attempt 2 (the newest) lists L1, L6, L7 and L6, L10; a retracted row of attempt 2.
			{"r1", "a1", "a", 1, 0, []string{"L1", "L2", "L3"}, "2026-01-09 00:00:00", 1},
			{"r1", "a2", "a", 1, 0, []string{"L4", "L5"}, "2026-01-09 00:00:00", 2},
			{"r1", "a3", "a", 2, 0, []string{"L1", "L6", "L7"}, "2026-01-09 01:00:00", 3},
			{"r1", "a4", "a", 2, 0, []string{"L6", "L10"}, "2026-01-09 01:00:00", 4},
			{"r1", "a5", "a", 2, 1, []string{}, "2026-01-09 00:30:00", 5},
			// Slot b: retired (its newest row is a retraction row); its live row lists L8, L9.
			{"r1", "b1", "b", 1, 0, []string{"L8", "L9"}, "2026-01-09 00:00:00", 6},
			{"r1", "b2", "b", 1, 1, []string{}, "2026-01-09 02:00:00", 7},
			// Slot c: kept, lists no id.
			{"r1", "c1", "c", 1, 0, []string{}, "2026-01-09 00:00:00", 8},
		}
		for i := 1; i <= 11; i++ {
			rows = append(rows, suiteRow{"r1", fmt.Sprintf("L%d", i), "", 0, 0, []string{}, "2026-01-09 00:00:00", float64(10 + i)})
		}
		// Run r2 holds the same legacy suite ids and no slot: every one is served (the rule is per run).
		for i := 1; i <= 3; i++ {
			rows = append(rows, suiteRow{"r2", fmt.Sprintf("L%d", i), "", 0, 0, []string{}, "2026-01-09 00:00:00", float64(30 + i)})
		}
		for i, r := range rows {
			e.exec(`INSERT INTO test_suite_results (repo_id, run_id, suite_id, suite_name, total_count, passed_count, failed_count, skipped_count,
  duration_seconds, started_at, org_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids)
VALUES (?, ?, ?, ?, 1, 1, 0, 0, ?, toDateTime64(?, 3, 'UTC'), ?, toDateTime64(?, 3, 'UTC'), ?, ?, ?, ?)`,
				repo, r.run, r.suite, r.suite, base+r.duration, fmt.Sprintf("2026-01-02 01:%02d:00.000", i), org, r.synced+".000", r.slot, r.attempt, r.retracted, r.legacy)
		}
		e.exec(`INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, computed_at) VALUES (?, ?, ?, now())`, repo, day1, org)
	}
	seed(coOwned, 0)
	seed(single, 100)
	// day2 is stored by the writer (the stored arm), so the window mixes both arms.
	e.durations(org, coOwned, day2, 40, 50)
	e.durations(org, single, day2, 60)
	e.write(org, day2, coOwned, single)

	rowsOf := func(source string) []string {
		t.Helper()
		result, err := e.admin.Query(e.ctx, "SELECT toString(tuple(org_id, toString(repo_id), service_id, day, duration_sample)) FROM "+source, legacyIDsParams(org)...)
		if err != nil {
			t.Fatal(err)
		}
		defer result.Close()
		var out []string
		for result.Next() {
			var row string
			if err := result.Scan(&row); err != nil {
				t.Fatal(err)
			}
			out = append(out, row)
		}
		if err := result.Err(); err != nil {
			t.Fatal(err)
		}
		slices.Sort(out)
		return out
	}
	type servedSeries struct {
		teams map[string][]*float64
		org   []*float64
		repos map[string][]*float64
	}
	render := func(values []*float64) string {
		parts := make([]string, len(values))
		for i, v := range values {
			parts[i] = str(v)
		}
		return strings.Join(parts, " ")
	}
	text := func(s servedSeries) string {
		var lines []string
		for team, values := range s.teams {
			lines = append(lines, "TEAM "+team+": "+render(values))
		}
		for repo, values := range s.repos {
			lines = append(lines, "REPO "+repo+": "+render(values))
		}
		slices.Sort(lines)
		return strings.Join(append(lines, "ORG: "+render(s.org)), "\n")
	}
	served := func(source string) servedSeries {
		t.Helper()
		saved := pooledSuiteRunsSource
		pooledSuiteRunsSource = source
		defer func() { pooledSuiteRunsSource = saved }()
		teams, orgValues := e.series(org, model.MeasureInputTestSuiteDurationP95, nil)
		return servedSeries{teams: teams, org: orgValues, repos: e.repoSeries(org, model.MeasureInputTestSuiteDurationP95, "team-a")}
	}

	headRows, oldRows := rowsOf(testopspooled.SuiteRunsSource), rowsOf(suiteRunsSourceWindowArrays)
	t.Logf("CELL14832 rows: head %d, window arrays %d", len(headRows), len(oldRows))
	if len(oldRows) == 0 {
		t.Fatal("control: the window-array text serves no row, so the cell compares nothing")
	}
	if !reflect.DeepEqual(headRows, oldRows) {
		t.Errorf("the source serves\n%s\nwant the window-array reader's\n%s", strings.Join(headRows, "\n"), strings.Join(oldRows, "\n"))
	}
	// Each clause of the listed flags decides a row of the fixture: an id listed only by an older attempt (L2-L5) is served,
	// and run r2's legacy rows are served although r1 lists their ids.
	for _, m := range []struct{ rule, old, new string }{
		{"listed-by-newest-attempt", "AND run_attempt = newest_attempt)) OVER (PARTITION BY repo_id, run_id, entry_key)", ")) OVER (PARTITION BY repo_id, run_id, entry_key)"},
		{"listed-by-retired-slot", "AND slot_retired = 1)) OVER (PARTITION BY repo_id, run_id, entry_key)", ")) OVER (PARTITION BY repo_id, run_id, entry_key)"},
		{"listed-per-run", "PARTITION BY repo_id, run_id, entry_key) AS listed_newest", "PARTITION BY repo_id, entry_key) AS listed_newest"},
	} {
		if got := strings.Count(testopspooled.SuiteRunsSource, m.old); got != 1 {
			t.Fatalf("MUTANT14832 %s: SuiteRunsSource holds %q %d times, want 1", m.rule, m.old, got)
		}
		mutated := rowsOf(strings.Replace(testopspooled.SuiteRunsSource, m.old, m.new, 1))
		red := !reflect.DeepEqual(mutated, headRows)
		t.Logf("MUTANT14832 %s red=%v: rows %d -> %d", m.rule, red, len(headRows), len(mutated))
		if !red {
			t.Errorf("MUTANT14832 %s stayed green: the fixture does not exercise the clause", m.rule)
		}
	}
	head, old := text(served(testopspooled.SuiteRunsSource)), text(served(suiteRunsSourceWindowArrays))
	t.Logf("CELL14832 served series (head):\n%s", head)
	if head != old {
		t.Errorf("the served TEST_SUITE_DURATION_P95 series are\n%s\nwant the window-array reader's\n%s", head, old)
	}
	if !strings.Contains(head, "TEAM team-b:") || !strings.Contains(head, "TEAM team-a:") {
		t.Errorf("control: the series miss an owner of the co-owned repository:\n%s", head)
	}
}
