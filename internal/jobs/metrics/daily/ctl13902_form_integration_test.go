//go:build integration

package daily

// CHAOS-13902 card -41 K3: the CI copy of the lane form CTL-13902-2 (the untouched control of testops_test_metrics_daily; one
// statement, numbers only). Every prod literal is swapped: the org prefix -> f0f0f0f0, the run range -> 2030-01-01 ..
// 2030-12-31 (the lane file = this text with the swap undone). The cell executes the statement and proves it: the same rows give
// the same four values twice; any new stored version of an org row in range (a retiring row of zeros, a newer row with another value,
// a Nullable column from NULL to a value) changes them; a row of another org or out of range does not; read_rows <= read_rows_cap; it
// records the replica count (1 on the one-node CI ClickHouse); each gate fires on its mutant: STOP-COST-GATE (rows per host),
// STOP-PARTS-GATE (active parts per host), STOP-REPLICA-GATE (replica count).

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

const ctl13902FormSHA256 = "65bcb9fa8548cbe77b73fc21ea0afef47720dc7dcaf604874ae43fb734c212c2"

const ctl13902Form = `-- CTL-13902-2: the untouched control of testops_test_metrics_daily for CARD-13902-recompute-41 (K3; CHAOS-13902 option (b); lane
--   l13902-39, 2026-12-04) = CTL-13902-1 with the acp read read-13902-40-acp-1 CHANGES 1-2. ClickHouse, SELECT only, no SET, ONE
--   statement (start line '-- stmt1 '). The out is numbers only: rows_raw (every stored version, no FINAL), rows_final (FINAL),
--   max_computed_at (FINAL), final_hash (the sum of cityHash64 of the text of each FINAL row, toString(tuple(*)): a NULL column hashes
--   as text, so the sum is never NULL), read_rows_cap, replicas. Scope: org prefix f0f0f0f0 (8 hex, never a full id), days 2030-01-01 ..
--   2030-12-31 (the card run range).
-- Gates (in the statement, before any scan: scalar subqueries in WITH, used in both data WHEREs):
--   replicas N = count() of clusterAllReplicas('default', system.one): STOP-REPLICA-GATE unless 1 <= N <= 10;
--   per host (clusterAllReplicas('default', system.parts), GROUP BY hostName(): system.parts is per replica on CH Cloud) R = the active
--   rows and P = the active parts of the table; R_max >= 6,000,000 = STOP-COST-GATE; P_max > 150,000 = STOP-PARTS-GATE.
-- read_rows_cap = 3 x R_max (the raw scan R + the FINAL scan, which can read a part twice: 2R) + 12 x P_max (FINAL 2P + the cluster
--   system.parts read N x P with N <= 10) + 100 (system.one, N rows). Worst case at the gates: 3 x 5,999,999 + 12 x 150,000 + 100 =
--   19,800,097 <= 20,000,000.
-- pm runs it at step 0 (label S0, the baseline), after the RUNS-PASS of every chunk (labels C1..C8) and after pass 2 (P2);
--   chunk-start.sh --ctl-read <LABEL> checks the out and compares the four values with S0: any change = STOP (replicas is recorded).
-- stmt1 CTL testops_test_metrics_daily untouched (raw + FINAL, numbers only, replicas recorded)
WITH
    (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
    (SELECT tuple(max(r), max(p))
     FROM (SELECT hostName() AS h, sum(rows) AS r, count() AS p
           FROM clusterAllReplicas('default', system.parts)
           WHERE database = currentDatabase() AND table = 'testops_test_metrics_daily' AND active
           GROUP BY h)) AS host_max,
    throwIf(n_rep < 1 OR n_rep > 10, 'STOP-REPLICA-GATE')
      + throwIf(tupleElement(host_max, 1) >= 6000000, 'STOP-COST-GATE')
      + throwIf(tupleElement(host_max, 2) > 150000, 'STOP-PARTS-GATE') AS gates
SELECT
    toString(raw.rows_raw) AS rows_raw,
    toString(fin.rows_final) AS rows_final,
    toString(fin.max_computed_at) AS max_computed_at,
    toString(fin.final_hash) AS final_hash,
    toString(3 * tupleElement(host_max, 1) + 12 * tupleElement(host_max, 2) + 100) AS read_rows_cap,
    toString(n_rep) AS replicas
FROM
    (SELECT count() AS rows_raw FROM testops_test_metrics_daily
     WHERE gates = 0 AND startsWith(org_id, 'f0f0f0f0')
       AND day >= toDate('2030-01-01') AND day <= toDate('2030-12-31')) AS raw
CROSS JOIN
    (SELECT count() AS rows_final, max(computed_at) AS max_computed_at, sum(cityHash64(toString(tuple(*)))) AS final_hash
     FROM testops_test_metrics_daily FINAL
     WHERE gates = 0 AND startsWith(org_id, 'f0f0f0f0')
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

type ctl13902Read struct{ rowsRaw, rowsFinal, maxComputedAt, finalHash, readRowsCap, replicas string }

func (read ctl13902Read) values() string {
	return read.rowsRaw + "/" + read.rowsFinal + "/" + read.maxComputedAt + "/" + read.finalHash
}

func runCTL13902(t *testing.T, stack attemptsStack, statement string) (ctl13902Read, uint64, error) {
	t.Helper()
	id := "chaos13902-ctl-" + uuid.NewString()
	var read ctl13902Read
	err := stack.conn.QueryRow(clickhouse.Context(stack.ctx, clickhouse.WithQueryID(id)), statement).
		Scan(&read.rowsRaw, &read.rowsFinal, &read.maxComputedAt, &read.finalHash, &read.readRowsCap, &read.replicas)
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
		// The CI ClickHouse is one node: clusterAllReplicas('default', ...) reads its one replica, so the gates run through the cluster
		// table function and the statement records N = 1 (the per-host max of one host = its sum).
		if first.replicas != "1" {
			t.Errorf("replicas %q on the one-node CI ClickHouse, want 1", first.replicas)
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
	// Each gate fires on a mutant that lowers its bound below the stored rows: the cost gate (rows per host), the parts gate (active
	// parts per host) and the replica gate (replica count).
	for _, gate := range []struct{ name, bound, mutant, stop string }{
		{"cost-gate-fires", "tupleElement(host_max, 1) >= 6000000", "tupleElement(host_max, 1) >= 1", "STOP-COST-GATE"},
		{"parts-gate-fires", "tupleElement(host_max, 2) > 150000", "tupleElement(host_max, 2) > 0", "STOP-PARTS-GATE"},
		{"replica-gate-fires", "n_rep < 1 OR n_rep > 10", "n_rep < 1 OR n_rep > 0", "STOP-REPLICA-GATE"},
	} {
		t.Run(gate.name, func(t *testing.T) {
			mutant := strings.Replace(statement, gate.bound, gate.mutant, 1)
			if mutant == statement {
				t.Fatalf("the statement has no %q gate to mutate", gate.bound)
			}
			if _, _, err := runCTL13902(t, stack, mutant); err == nil || !strings.Contains(err.Error(), gate.stop) {
				t.Errorf("the mutant %q did not fire %s: %v", gate.mutant, gate.stop, err)
			}
		})
	}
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
