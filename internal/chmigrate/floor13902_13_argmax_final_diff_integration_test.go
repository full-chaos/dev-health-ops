//go:build integration

package chmigrate_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// Throwaway exec proof of FLOOR-13902-13 (CHAOS-13902, card -38; PLAN-13902-38-2 C1, acp read-13902-38-acp-1 R1): not for merge.
// TestFloor13902v13ArgMaxEqualsFinal runs each stmt2 / stmt6 set part of FLOOR-13902-13 (a per-run argMax, no FINAL) and the same part
// with the FLOOR-13902-12 raw arms put back (FINAL; f13Final) on the same planted rows and compares every output row (all columns but
// read_at). A payload tie at the max version must STOP the argMax part (code 395 STOP-TIE-13902).

// f13Planted = true in push 1 of the leg (red first): the compared copy of the argMax arms takes started_at as its version key, so the
// cell must FAIL with "DIFF PLANTED-WRONG-KEY P1". false from push 2: the same wrong key is a mutant that must differ from FINAL.
const f13Planted = true

// f13LastSynced = the ci_pipeline_runs last_synced of the generateRandom fixtures (f6Scale specials): ms steps over 25 days, so two
// versions of one run almost never share a version (an equal version with another payload is a STOP-TIE-13902 by design).
const f13LastSynced = "fromUnixTimestamp64Milli(toInt64(1790812800000 + rand64(31) % 2160000000), 'UTC')"

// f13FinalArms2 / f13FinalArms6 = the FLOOR-13902-12 raw arms (the FULL OUTER JOIN right side) of a stmt2 / stmt6 set part, <N> = the
// part count, <P> = the part (the -12 text, prefix swapped).
const f13FinalArms2 = `    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % <N> = <P> AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % <N> = <P> AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id`

const f13FinalArms6 = `    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % <N> = <P> AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % <N> = <P>) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % <N> = <P>) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo`

// f13Info (-13): the SIZE-13902-6 calls of the stmt2 / stmt6 sets (calls 6, 7) also print the INFO rows (META per table of the set).
func f13Info(label string) bool { return label == "stmt2" || label == "stmt6" }

// f13Final = a stmt2 / stmt6 set part of FLOOR-13902-13 with its raw arms put back to the FLOOR-13902-12 text (FINAL, the same run_id
// hash); the gate and every other line unchanged.
func f13Final(t *testing.T, label, text string) string {
	t.Helper()
	sp := f6Specs[label]
	arms := f13FinalArms2
	if sp.n == 4 {
		arms = f13FinalArms6
	}
	const open, end = "  FULL OUTER JOIN (\n", "\n  ) AS r ON "
	a, b := strings.Index(text, open), strings.Index(text, end)
	if strings.Count(text, open) != 1 || strings.Count(text, end) != 1 || b < a {
		t.Fatalf("%s: the raw arms are not found once", label)
	}
	return text[:a+len(open)] + strings.NewReplacer("<N>", fmt.Sprint(sp.n), "<P>", fmt.Sprint(sp.part)).Replace(arms) + text[b:]
}

// f13WrongKey = the argMax arms with started_at as the version key in both picks (the planted wrong key; no tie STOP on P1).
func f13WrongKey(t *testing.T, text string) string {
	t.Helper()
	out := strings.NewReplacer("argMax(pl, (last_synced, pl))", "argMax(pl, (started_at, pl))",
		"argMin(pl, (-toUnixTimestamp64Milli(last_synced), pl))", "argMin(pl, (-toUnixTimestamp64Milli(started_at), pl))").Replace(text)
	if out == text {
		t.Fatalf("wrong-key mutant: no argMax / argMin key found")
	}
	return out
}

func TestFloor13902v13ArgMaxEqualsFinal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-13", f6Form, f6SHA256)
	forms := f6Split(t)
	var labels []string
	for _, ss := range f11Sets[1:] {
		labels = append(labels, ss.parts...)
	}
	for _, label := range labels {
		body := chmigrate.StripLineComments(forms[label])
		if strings.Contains(body, " FINAL") || strings.Count(body, "throwIf(") != 4 {
			t.Fatalf("%s: want no FINAL and 4 throwIf (cost, memory, 2 tie) in the SQL", label)
		}
		if strings.Count(body, "WHERE throwIf(rk.hi != rk.lo, 'STOP-TIE-13902') = 0\n")+strings.Count(body, "WHERE throwIf(pk.hi != pk.lo, 'STOP-TIE-13902') = 0)") != 2 {
			t.Fatalf("%s: each tie throwIf must be the whole WHERE of its arm (acp R1)", label)
		}
		if f13Final(t, label, forms[label]) == forms[label] {
			t.Fatalf("%s: f13Final changed nothing", label)
		}
	}
	conn := f3Schema(t, ctx, f6Tables())
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	exec := func(sql string) {
		t.Helper()
		if err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	tables := []string{"ci_pipeline_runs", "coverage_snapshots", "cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability",
		"testops_quality_drag", "testops_release_confidence", "testops_coverage_metrics_daily"}
	reset := func() {
		for _, table := range tables {
			exec("TRUNCATE TABLE " + table)
		}
	}
	// rows: every output row of one statement as one line (all columns but read_at), sorted; and the family rows (f6Family).
	rows := func(phase, label, text string) ([]string, []string, error) {
		got, err := run.query(phase, label, f6Fill(t, text, "2020-01-01", f3RunDayN), 0, nil)
		var out []string
		for _, r := range got {
			var kv []string
			for k, v := range r {
				if k != "read_at" {
					kv = append(kv, k+"="+v)
				}
			}
			sort.Strings(kv)
			out = append(out, strings.Join(kv, " "))
		}
		sort.Strings(out)
		return out, f6Family(got), err
	}
	repo := func(i int) string { return fmt.Sprintf("d1300000-0000-4000-8000-0000000000%02d", i) }
	cpr := func(vals ...string) string {
		return "INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, status, started_at, finished_at, last_synced) VALUES " + strings.Join(vals, ", ")
	}
	row := func(r int, id, status, started, finished, synced string) string {
		f := "NULL"
		if finished != "" {
			f = "'" + finished + "'"
		}
		return fmt.Sprintf("('%s', '%s', '%s', '%s', '%s', %s, '%s')", fOrg, repo(r), id, status, started, f, synced)
	}
	stored := func(r int) {
		for _, table := range []string{"cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_coverage_metrics_daily"} {
			exec(fmt.Sprintf("INSERT INTO %s (org_id, repo_id, day, computed_at, retracted) VALUES ('%s', '%s', '2026-10-25', '2026-10-26 01:00:00', 0)", table, fOrg, repo(r)))
		}
	}
	// diff: every part, the argMax text (the planted wrong key in push 1) vs the FINAL text; then the MERGE of each set's parts =
	// the FLOOR-13902-10 statement (FINAL, no split).
	diff := func(c string) {
		for _, ss := range f11Sets[1:] {
			var parts [][]string
			for _, label := range ss.parts {
				text, tag := forms[label], "DIFF"
				if f13Planted {
					text, tag = f13WrongKey(t, text), "DIFF PLANTED-WRONG-KEY"
				}
				a, fa, errA := rows(c+"-ARGMAX", label, text)
				b, _, errB := rows(c+"-FINAL", label, f13Final(t, label, forms[label]))
				if errA != nil || errB != nil {
					t.Errorf("%s %s %s: argMax err %v, FINAL err %v", tag, c, label, errA, errB)
					continue
				}
				if strings.Join(a, "\n") != strings.Join(b, "\n") {
					t.Errorf("%s %s %s: argMax rows:\n %s\n FINAL rows:\n %s", tag, c, label, strings.Join(a, "\n "), strings.Join(b, "\n "))
				} else {
					t.Logf("EQUAL %s %s: %d rows, argMax = FINAL (every column but read_at)", c, label, len(a))
				}
				parts = append(parts, fa)
			}
			_, want, err := rows(c+"-F10", ss.ref, ss.text)
			if err != nil {
				t.Fatalf("%s FLOOR-13902-10 %s: %v", c, ss.ref, err)
			}
			if m := f11Merge(t, parts); strings.Join(m, "\n") != strings.Join(want, "\n") {
				t.Errorf("MERGE %s %s: FLOOR-13902-10 rows:\n %s\n MERGE of %v:\n %s", c, ss.ref, strings.Join(want, "\n "), ss.parts, strings.Join(m, "\n "))
			} else {
				t.Logf("MERGE %s: FLOOR-13902-10 %s = the MERGE of %v: %d family rows", c, strings.TrimPrefix(ss.ref, "f10"), ss.parts, len(m))
			}
		}
	}
	// tie: the part of each set that holds run r STOPs with code 395 STOP-TIE-13902; every other part runs (INFO: the FINAL rows).
	tie := func(c, id string) {
		for _, ss := range f11Sets[1:] {
			for _, label := range ss.parts {
				sp := f6Specs[label]
				var h uint64
				if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT cityHash64('%s') %% %d", id, sp.n)).Scan(&h); err != nil {
					t.Fatal(err)
				}
				_, _, err := rows(c+"-ARGMAX", label, forms[label])
				fin, _, errF := rows(c+"-FINAL", label, f13Final(t, label, forms[label]))
				switch {
				case int(h) == sp.part && (err == nil || !strings.Contains(err.Error(), "STOP-TIE-13902") || !strings.Contains(err.Error(), "395")):
					t.Errorf("TIE %s %s (holds run %s): err %v, want code 395 STOP-TIE-13902 (FINAL rows %v, err %v)", c, label, id, err, fin, errF)
				case int(h) != sp.part && err != nil:
					t.Errorf("TIE %s %s (not its part): err %v, want rows", c, label, err)
				case int(h) == sp.part:
					t.Logf("TIE %s %s: code 395 STOP-TIE-13902; the FINAL form gave (INFO, an insert-order pick): %s", c, label, strings.Join(fin, " | "))
				}
			}
		}
	}

	// P1 duplicate versions of one (org, repo, run): FINAL keeps the max last_synced row (started / finished 2026-03-04); a wrong key
	// (started_at) keeps 2026-03-05.
	reset()
	stored(1)
	exec(cpr(row(1, "p1", "success", "2026-03-05 10:00:00", "2026-03-05 10:30:00", "2026-03-05 11:00:00"),
		row(1, "p1", "failure", "2026-03-03 10:00:00", "2026-03-03 10:30:00", "2026-03-06 11:00:00"),
		row(1, "p1", "success", "2026-03-04 10:00:00", "2026-03-04 10:30:00", "2026-03-07 11:00:00"),
		row(1, "p1b", "success", "2026-03-06 10:00:00", "2026-03-06 10:30:00", "2026-03-06 11:00:00")))
	diff("P1")
	if !f13Planted {
		changed := 0
		for _, ss := range f11Sets[1:] {
			for _, label := range ss.parts {
				a, _, errA := rows("P1-MUTANT", label, f13WrongKey(t, forms[label]))
				b, _, errB := rows("P1-FINAL", label, f13Final(t, label, forms[label]))
				if errA == nil && errB == nil && strings.Join(a, "\n") != strings.Join(b, "\n") {
					changed++
				}
			}
		}
		if changed == 0 {
			t.Errorf("MUTANT PLANTED-WRONG-KEY P1: every part equal to FINAL with started_at as the version key: the cell compares nothing")
		} else {
			t.Logf("MUTANT PLANTED-WRONG-KEY P1: %d parts differ from FINAL with started_at as the version key", changed)
		}
	}
	// P2 delete and status (no tombstone column: baseline/head.json:241 / :261, status 'deleted' only): latest deleted (also ' Deleted '),
	// older live = excluded; latest live, older deleted = included; latest running / queued / finished_at NULL = not finished; a repo
	// whose every run is excluded has no raw row (HAVING countIf = the FINAL WHERE).
	reset()
	stored(2)
	exec(cpr(row(2, "d1", "success", "2026-02-01 10:00:00", "2026-02-01 10:30:00", "2026-02-01 11:00:00"),
		row(2, "d1", " Deleted ", "2026-02-01 10:00:00", "2026-02-01 10:30:00", "2026-02-02 11:00:00"),
		row(2, "d2", "deleted", "2026-02-10 10:00:00", "2026-02-10 10:30:00", "2026-02-10 11:00:00"),
		row(2, "d2", "success", "2026-02-11 10:00:00", "2026-02-11 10:30:00", "2026-02-11 11:00:00"),
		row(2, "d3", "success", "2026-02-05 10:00:00", "2026-02-05 10:30:00", "2026-02-05 11:00:00"),
		row(2, "d3", "running", "2026-02-05 10:00:00", "", "2026-02-06 11:00:00"),
		row(2, "d4", "queued", "2026-02-04 10:00:00", "2026-02-04 10:30:00", "2026-02-04 11:00:00"),
		row(2, "d5", "success", "2026-02-03 10:00:00", "", "2026-02-03 11:00:00"),
		row(3, "d6", "success", "2026-02-02 10:00:00", "2026-02-02 10:30:00", "2026-02-02 11:00:00"),
		row(3, "d6", "deleted", "2026-02-02 10:00:00", "2026-02-02 10:30:00", "2026-02-03 11:00:00")))
	diff("P2")
	// P3 one run split over data parts: 3 versions in 3 INSERTs (merges stopped: 3 active parts hold it), then after OPTIMIZE FINAL (1 part).
	reset()
	stored(4)
	exec(cpr(row(4, "p3", "success", "2026-01-20 10:00:00", "2026-01-20 10:30:00", "2026-01-20 11:00:00")))
	exec(cpr(row(4, "p3", "deleted", "2026-01-21 10:00:00", "2026-01-21 10:30:00", "2026-01-21 11:00:00")))
	exec(cpr(row(4, "p3", "success", "2026-01-22 10:00:00", "2026-01-22 10:30:00", "2026-01-22 11:00:00")))
	partsOf := func() uint64 {
		var n uint64
		if err := conn.QueryRow(ctx, "SELECT uniqExact(_part) FROM ci_pipeline_runs WHERE run_id = 'p3'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := partsOf(); n != 3 {
		t.Fatalf("P3: run p3 in %d active parts, want 3", n)
	}
	diff("P3")
	exec("SYSTEM START MERGES ci_pipeline_runs")
	exec("OPTIMIZE TABLE ci_pipeline_runs FINAL")
	exec("SYSTEM STOP MERGES ci_pipeline_runs")
	if n := partsOf(); n != 1 {
		t.Fatalf("P3 after OPTIMIZE FINAL: run p3 in %d parts, want 1", n)
	}
	diff("P3-OPTIMIZED")
	// P4 equal-version ties with another payload: success / deleted; deleted / canceled (the tie key the status filter drops: acp R1);
	// the same status, started_at differs. Each its own run, alone in the table.
	for _, c := range []struct{ name, id, a, b string }{
		{"P4a", "t1", row(5, "t1", "success", "2026-01-10 10:00:00", "2026-01-10 10:30:00", "2026-01-10 11:00:00"), row(5, "t1", "deleted", "2026-01-10 10:00:00", "2026-01-10 10:30:00", "2026-01-10 11:00:00")},
		{"P4b", "t2", row(5, "t2", "deleted", "2026-01-10 10:00:00", "2026-01-10 10:30:00", "2026-01-10 11:00:00"), row(5, "t2", "canceled", "2026-01-10 10:00:00", "2026-01-10 10:30:00", "2026-01-10 11:00:00")},
		{"P4c", "t3", row(5, "t3", "success", "2026-01-11 10:00:00", "2026-01-11 10:30:00", "2026-01-12 11:00:00"), row(5, "t3", "success", "2026-01-12 10:00:00", "2026-01-12 10:30:00", "2026-01-12 11:00:00")},
	} {
		reset()
		stored(5)
		exec(cpr(c.a))
		exec(cpr(c.b))
		tie(c.name, c.id)
	}
	// P5 equal-version tie, the same payload (an identical row sent twice): no STOP, rows = FINAL.
	reset()
	stored(6)
	exec(cpr(row(6, "i1", "success", "2026-01-15 10:00:00", "2026-01-15 10:30:00", "2026-01-15 11:00:00")))
	exec(cpr(row(6, "i1", "success", "2026-01-15 10:00:00", "2026-01-15 10:30:00", "2026-01-15 11:00:00")))
	diff("P5")
	// P7 the stmt6 join: coverage_snapshots with 2 versions of one snapshot and 2 snapshots of one run; the run's latest
	// ci_pipeline_runs version is deleted (the coverage side has no status filter: FINAL counts it, so must argMax); a snapshot
	// run with no ci_pipeline_runs row drops out of the INNER JOIN.
	reset()
	stored(7)
	exec(cpr(row(7, "c7", "success", "2026-04-02 10:00:00", "2026-04-02 10:30:00", "2026-04-02 11:00:00"),
		row(7, "c7", "deleted", "2026-04-01 10:00:00", "2026-04-01 10:30:00", "2026-04-03 11:00:00")))
	exec(fmt.Sprintf("INSERT INTO coverage_snapshots (org_id, repo_id, run_id, snapshot_id, last_synced) VALUES "+
		"('%[1]s', '%[2]s', 'c7', 's1', '2026-04-02 12:00:00'), ('%[1]s', '%[2]s', 'c7', 's1', '2026-04-03 12:00:00'), "+
		"('%[1]s', '%[2]s', 'c7', 's2', '2026-04-03 13:00:00'), ('%[1]s', '%[2]s', 'c8', 's1', '2026-04-04 12:00:00')", fOrg, repo(7)))
	diff("P7")
	// S1 random seed (the f6Scale shape, 3 data parts per table): 3,000 runs in 5 repos, ~6.7 versions per run.
	reset()
	stored(8)
	special := map[string]string{"run_id": "concat('r', toString(rand(10) % 3000))", "last_synced": f13LastSynced}
	f6Scale(t, ctx, conn, "ci_pipeline_runs", 20001, 3, 7000, f6Repos("d9", 5), special, "")
	f6Scale(t, ctx, conn, "coverage_snapshots", 6000, 3, 7100, f6Repos("d9", 5), map[string]string{"run_id": special["run_id"]}, "")
	diff("S1")
}
