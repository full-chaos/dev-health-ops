//go:build integration

package daily

// CHAOS-13902 card -40 K3: the CI copy of the lane form CTL-13902-1 (the untouched control of testops_test_metrics_daily; one
// statement, numbers only). Every prod literal is swapped: the org prefix -> f0f0f0f0, the run range -> 2030-01-01 ..
// 2030-12-31 (the lane file = this text with the swap undone). The cell executes the statement and
// proves it: the same rows give the same four values twice; any new stored version of an org row in range (a retiring row of
// zeros, a newer row with another value) changes them; a row of another org or out of range does not; read_rows <= read_rows_cap;
// the cost gate fires (STOP-COST-GATE) on a mutant with a cap of 1 row.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
)

const ctl13902FormSHA256 = "4d74606c5cc2405c4d45988ab401ab25dc8474eb6db0d6b1143392916835d34b"

const ctl13902Form = `-- CTL-13902-1: the untouched control of testops_test_metrics_daily for CARD-13902-recompute-40 (K3; CHAOS-13902 option (b); lane
--   l13902-39, 2026-12-03). ClickHouse, SELECT only, no SET, ONE statement (cut marker '-- stmt1 '). The out is numbers only:
--   rows_raw (every stored version, no FINAL), rows_final (FINAL), max_computed_at (FINAL), final_hash (the sum of cityHash64 of the
--   text of each FINAL row, toString(tuple(*)): a NULL column hashes as text, so the sum is never NULL), read_rows_cap. Scope: org prefix f0f0f0f0 (8 hex, never a full id), days 2030-01-01 ..
--   2030-12-31 (the card run range). Cost gate in the statement: the active parts of the table hold < 9,000,000 rows, else
--   STOP-COST-GATE; read_rows_cap = 2 x those rows (the raw and the FINAL scan) + 10 x the active parts + 100 (the system.parts reads;
--   CI: read_rows 7 > 2 x 3 rows without that margin) <= 18.1 M at the gate before any scan (scalar subquery in WITH, used in both
--   WHEREs). pm runs it at step 0 (label S0, the baseline), after the RUNS-PASS of every chunk (labels C1..C8) and after pass 2
--   (P2); chunk-start.sh --ctl-read <LABEL> checks the out and compares it with S0: any change = STOP.
-- stmt1 CTL testops_test_metrics_daily untouched (raw + FINAL, numbers only)
WITH
    (SELECT throwIf(sum(rows) >= 9000000, 'STOP-COST-GATE') FROM system.parts
     WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active) AS cost_gate,
    (SELECT 2 * sum(rows) + 10 * count() + 100 FROM system.parts
     WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active) AS rows_cap
SELECT
    toString(raw.rows_raw) AS rows_raw,
    toString(fin.rows_final) AS rows_final,
    toString(fin.max_computed_at) AS max_computed_at,
    toString(fin.final_hash) AS final_hash,
    toString(rows_cap) AS read_rows_cap
FROM
    (SELECT count() AS rows_raw FROM testops_test_metrics_daily
     WHERE cost_gate = 0 AND startsWith(org_id, 'f0f0f0f0')
       AND day >= toDate('2030-01-01') AND day <= toDate('2030-12-31')) AS raw
CROSS JOIN
    (SELECT count() AS rows_final, max(computed_at) AS max_computed_at, sum(cityHash64(toString(tuple(*)))) AS final_hash
     FROM testops_test_metrics_daily FINAL
     WHERE cost_gate = 0 AND startsWith(org_id, 'f0f0f0f0')
       AND day >= toDate('2030-01-01') AND day <= toDate('2030-12-31')) AS fin;
`

// ctl13902Statement is the text the card sends: from the line that starts with "-- stmt1 " to the end, without the closing ";"
// (the card cut rule; the header names the marker inside a comment line, which is not a start line).
func ctl13902Statement(t *testing.T, form string) string {
	t.Helper()
	at := strings.Index(form, "\n-- stmt1 ")
	if at < 0 {
		t.Fatal("the form has no line that starts with '-- stmt1 '")
	}
	return strings.TrimSuffix(strings.TrimSpace(form[at+1:]), ";")
}

type ctl13902Read struct{ rowsRaw, rowsFinal, maxComputedAt, finalHash, readRowsCap string }

func (read ctl13902Read) values() string {
	return read.rowsRaw + "/" + read.rowsFinal + "/" + read.maxComputedAt + "/" + read.finalHash
}

func runCTL13902(t *testing.T, stack attemptsStack, statement string) (ctl13902Read, uint64, error) {
	t.Helper()
	id := "chaos13902-ctl-" + uuid.NewString()
	var read ctl13902Read
	err := stack.conn.QueryRow(clickhouse.Context(stack.ctx, clickhouse.WithQueryID(id)), statement).
		Scan(&read.rowsRaw, &read.rowsFinal, &read.maxComputedAt, &read.finalHash, &read.readRowsCap)
	if err != nil {
		return read, 0, err
	}
	if err := stack.conn.Exec(stack.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatal(err)
	}
	var readRows uint64
	if err := stack.conn.QueryRow(stack.ctx, `SELECT toUInt64(sum(read_rows)) FROM system.query_log WHERE query_id = ? AND type = 'QueryFinish'`, id).
		Scan(&readRows); err != nil {
		t.Fatal(err)
	}
	return read, readRows, nil
}

func TestCTL13902FormSeesEveryChangeOfTheStoredTestRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	env := startRetiredStack(t, ctx)
	stack := env.stack
	sum := sha256.Sum256([]byte(ctl13902Form))
	if got := hex.EncodeToString(sum[:]); got != ctl13902FormSHA256 {
		t.Fatalf("the CI copy of CTL-13902-1 changed: sha256 %s, pinned %s", got, ctl13902FormSHA256)
	}
	statement := ctl13902Statement(t, ctl13902Form)
	if len(statement) > 14000 || strings.Count(statement, ";") != 0 {
		t.Fatalf("the statement is %d chars with %d ';' inside, want <= 14000 and one statement", len(statement), strings.Count(statement, ";"))
	}
	org := "f0f0f0f0-0000-4000-8000-000000000001"
	repoA, repoB := uuid.New(), uuid.New()
	day := time.Date(2030, 6, 15, 0, 0, 0, 0, time.UTC)
	insert := func(t *testing.T, orgID string, repo uuid.UUID, rowDay time.Time, totalCases uint32, retracted uint8, computedAt time.Time) {
		t.Helper()
		if err := stack.conn.Exec(stack.ctx, `INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, total_cases, retracted, computed_at) VALUES (?, ?, ?, ?, ?, ?)`,
			repo, rowDay, orgID, totalCases, retracted, computedAt); err != nil {
			t.Fatal(err)
		}
	}
	at := func(hour int) time.Time { return time.Date(2030, 7, 1, hour, 0, 0, 0, time.UTC) }
	insert(t, org, repoA, day, 10, 0, at(1))
	insert(t, org, repoA, day, 11, 0, at(2))
	insert(t, org, repoB, day, 20, 0, at(1))
	read := func(t *testing.T) ctl13902Read {
		t.Helper()
		got, readRows, err := runCTL13902(t, stack, statement)
		if err != nil {
			t.Fatalf("CTL-13902-1: %v", err)
		}
		if readRows == 0 || got.readRowsCap == "" || readRows > parseCTLUint(t, got.readRowsCap) {
			t.Errorf("read_rows %d, read_rows_cap %s: want 1..cap", readRows, got.readRowsCap)
		}
		return got
	}

	t.Run("same-rows-same-values", func(t *testing.T) {
		first, second := read(t), read(t)
		if first.values() != second.values() || first.rowsRaw != "3" || first.rowsFinal != "2" {
			t.Errorf("two reads of the same rows: %s then %s; want equal, rows_raw 3, rows_final 2", first.values(), second.values())
		}
		if first.finalHash == "" || first.finalHash == "0" || strings.Trim(first.finalHash, "0123456789") != "" {
			t.Errorf("final_hash %q over rows whose Nullable columns are NULL: want a number, never NULL or 0", first.finalHash)
		}
	})
	t.Run("other-org-and-out-of-range-unseen", func(t *testing.T) {
		before := read(t)
		insert(t, "a0a0a0a0-0000-4000-8000-000000000002", repoA, day, 99, 0, at(5))
		insert(t, org, repoA, time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC), 99, 0, at(5))
		if after := read(t); after.values() != before.values() {
			t.Errorf("a row of another org or out of the range changed the values: %s -> %s", before.values(), after.values())
		}
	})
	for _, arm := range []struct {
		name  string
		write func(t *testing.T)
	}{
		{"retiring-row-of-zeros", func(t *testing.T) { insert(t, org, repoB, day, 0, 1, at(3)) }},
		{"newer-row-another-value", func(t *testing.T) { insert(t, org, repoA, day, 12, 0, at(4)) }},
		{"same-time-another-value", func(t *testing.T) { insert(t, org, repoA, day, 13, 0, at(4)) }},
		// The rows above leave every Nullable column NULL (team_id, service_id, the p50 / p95 durations). A newer version whose only
		// change is a Nullable column going from NULL to a value must change the values too: the hash reads the row text, not NULL.
		{"nullable-column-null-to-value", func(t *testing.T) {
			if err := stack.conn.Exec(stack.ctx, `INSERT INTO testops_test_metrics_daily (repo_id, day, org_id, total_cases, retracted, computed_at, team_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				repoB, day, org, uint32(0), uint8(1), at(3), "team-null-arm"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(arm.name, func(t *testing.T) {
			before := read(t)
			arm.write(t)
			if after := read(t); after.values() == before.values() {
				t.Errorf("%s: the values did not change (%s): the control would pass a touched table", arm.name, after.values())
			}
		})
	}
	t.Run("cost-gate-fires", func(t *testing.T) {
		mutant := strings.Replace(statement, "sum(rows) >= 9000000", "sum(rows) >= 1", 1)
		if mutant == statement {
			t.Fatal("the statement has no 'sum(rows) >= 9000000' cost gate to mutate")
		}
		if _, _, err := runCTL13902(t, stack, mutant); err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
			t.Errorf("the cost gate with a cap of 1 row did not fire: %v", err)
		}
	})
}

func parseCTLUint(t *testing.T, text string) uint64 {
	t.Helper()
	var value uint64
	for _, r := range text {
		if r < '0' || r > '9' {
			t.Fatalf("not a number: %q", text)
		}
		value = value*10 + uint64(r-'0')
	}
	return value
}
