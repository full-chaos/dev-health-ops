//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// DO NOT MERGE. Throwaway CI exec proof of a prod read form (CHAOS-9600). form9600 is the form file byte for byte (it
// holds no org literal); its sha256 is pinned. Synthetic rows only.
const (
	form9600SHA256   = "5fde3339f2945848d6409fe2e11636b01bb2578dcd54e9c96d8c590ca087f7ec"
	form9600RowsCap  = "max_rows > 19000000"
	form9600BytesCap = "max_bytes > 4000000000"
	form9600PartsCap = "all_parts > 300000"
	form9600OneGate  = "!= 1, 'STOP-ONE-GATE'"
	form9600Major    = "major_min != 26"
	form9600Jira     = "startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:') AS j"
	form9600Words    = "IN ('blocks', 'relates_to', 'duplicates', 'other')"
)

const form9600 = `-- FORM-9600-LINKS-3 (ClickHouse, prod, read-only). CHAOS-9600 step 1. Base: FORM-9600-LINKS-2.sql 74b6681a2a5b + the acp read of -2
--   (NOT CLEAN, 1 REQUIRED R1, text only, no SQL change). Shape: FORM-TEMPLATE-5.md 7fb32b16d35d (a) ClickHouse. SELECT only. No SET, no SETTINGS,
--   no EXPLAIN, no FORMAT, no FINAL, no write.
-- Status: EXECUTED on a CI leg only (synthetic rows, schema at the chain head): EXEC-PROOF-FORM-9600-LINKS-3.md. Prod: NOT RUN.
-- What: how many Jira link rows in work_item_dependencies (stored relationship_type 'other') hold the wordings "is caused by",
--   "causes" or a "regress" wording, per org ordinal and per semantics version, so the build (step 2) maps exactly
--   "is caused by" and "causes" and nothing else, and knows what the regression links are.
-- Writer cites at ops 7e3f35fa02a4, internal/providersync/jira_work_items_rows.go:
--   ends "jira:" + key :565 :577 (item id :134), relationship_type_raw = the link type outward / inward text, else its name,
--   stored raw (no trim, no lower) :555-562 :570, relationship_semantics_version 'canonical-blocks.v2' :787, jiraRelationship
--   compares strings.ToLower(strings.TrimSpace(raw)) :793 and gives blocks / relates_to / duplicates / other :794-806
--   ('blocked_by' is turned to 'blocks' :567-569 :579-581). Column default 'legacy.v1': history/071_blocker_direction_projection.sql:3.
-- Output: counts, days, org ordinals, the semantics version, and the four writer words of jiraRelationship (stmt2, any other
--   stored relationship_type is put in a bucket). No customer string, no id, no 8-hex literal, no query text.
-- NAME RULE (R1, decision b): n = lowerUTF8 of relationship_type_raw with the Go unicode.IsSpace set cut at both ends
--   (replaceRegexpAll, the class = every rune where unicode.IsSpace is true: U+0009-U+000D, U+0020, U+0085, U+00A0, U+1680,
--   U+2000-U+200A, U+2028-U+2029, U+202F, U+205F, U+3000) = the writer's strings.ToLower(strings.TrimSpace(..)) :793.
-- ORG RULE (R2): every org is read. No org literal. org_ord = dense_rank() OVER (ORDER BY org_id) over the orgs of the whole
--   table, stmt1 and stmt3 read every row (no WHERE but the gate), so the same org has the same org_ord in both. stmt2 sums
--   over orgs (column orgs).
-- SEMANTICS (decision c): stmt1, stmt2 and stmt3 each split their out by relationship_semantics_version (column semantics).
--
-- CUT RULE (how to split this file into calls): one statement per call, in file order. A statement ends at the first line
--   whose text, with its trailing "--" comment part cut off, ends with a semicolon. No semicolon is in a string or a comment.
--   The comment lines above a statement go with it. Five statements: stmtR, stmt0, stmt1, stmt2, stmt3.
-- RUN RULE: each statement once, in order. A SQL error (STOP-ONE-GATE, STOP-CH-MAJOR and STOP-COST-GATE included) = STOP.
--   A timeout = STOP, no re-run. A WANT miss = STOP the rest, acp reads.
--
-- COST GATE (R4): stmt1..stmt3 each start with ONE scalar-subquery throwIf over clusterAllReplicas('default', system.parts) of
--   work_item_dependencies, summed per host (hostName()): max host rows > 19,000,000 OR max host bytes on disk > 4,000,000,000
--   OR the active parts of all replicas together > 300,000 = 'STOP-COST-GATE'. The engine runs it once, at analysis, before
--   any table read. cost_gate = 0 is in the WHERE of the one data FROM. The database name is a scalar subquery
--   (SELECT currentDatabase()): the initiator computes it and sends the value, so each replica filters on the database of the
--   session, not on its own default.
-- WORK MATH (budget 20,000,000 rows per statement, N = stmtR replicas, A = stmt0 all_parts = the system.parts rows of the
--   table on all N replicas, M = stmt0 max_part_rows >= the rows on the replica that serves the read):
--   stmt1..stmt3 each read work_item_dependencies x 1 (no FINAL, no JOIN, no CTE, no data scalar subquery, no IN subquery)
--   + the gate reads system.parts x 1 through all replicas (A) + system.one x 1 (the database name):
--   M + A + 1 <= 19,000,000 + 300,000 + 1 = 19,300,001 < 20,000,000,
--   for every N. (The -1 gate, 3 system.parts reads, through all replicas: 19,000,000 + 3 x N x 100,000, N = 4 gives
--   20,200,000, over. So -2 reads system.parts once and caps the parts of all replicas together.)
--   stmtR reads system.one N + 2. stmt0 reads system.parts A + system.one 3.
--   LOW: the stmtR and stmt0 gates are system.one gates (STOP-ONE-GATE): they cannot fire on cost. stmt0's read (A rows of
--   system.parts) has no cap: a cap needs the same read. stmt1..stmt3 STOP when A > 300,000.
--   read_rows WANT (client "Processed N rows" or query_log read_rows) for stmt1..stmt3: STOP only when read_rows > 19,300,001
--   (the own-gate bound) or read_rows > 2 x M + A + 2 (a second scan of the table). M + A + 2 < read_rows <= 2 x M + A + 2 =
--   INFO "drift" (the table took inserts after stmt0, M and A are from stmt0), no STOP, acp reads it after the run.

-- stmtR replicas and ClickHouse major (decision d). WANT 1 row, replicas = replica_rows >= 1, major_min = major_max = 26,
--   major_gate = 0 (any other major on any replica = STOP-CH-MAJOR). Record N = replicas.
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-ONE-GATE')) AS cost_gate
SELECT uniqExact(hostName()) AS replicas, count() AS replica_rows,
  min(toUInt32OrZero(splitByChar('.', version())[1])) AS major_min,
  max(toUInt32OrZero(splitByChar('.', version())[1])) AS major_max,
  throwIf(major_min != 26 OR major_max != 26, 'STOP-CH-MAJOR') AS major_gate
FROM clusterAllReplicas('default', system.one)
WHERE cost_gate = 0;

-- stmt0 sizes per replica, system.parts through all replicas (R4). WANT 1 row, replicas = stmtR replicas, max_part_rows > 0,
--   all_parts > 0. max_part_rows > 19,000,000, max_part_bytes > 4,000,000,000 or all_parts > 300,000 = the stmt1..stmt3
--   gates STOP: the FORM then gets a day bound (a new -N).
WITH (SELECT throwIf((SELECT count() FROM system.one) != 1, 'STOP-ONE-GATE')) AS cost_gate
SELECT uniqExact(host) AS replicas, min(host_rows) AS min_part_rows, max(host_rows) AS max_part_rows,
  max(host_bytes) AS max_part_bytes, min(host_parts) AS min_parts, max(host_parts) AS max_parts, sum(host_parts) AS all_parts
FROM (SELECT hostName() AS host, sum(rows) AS host_rows, sum(bytes_on_disk) AS host_bytes, count() AS host_parts
  FROM clusterAllReplicas('default', system.parts)
  WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_item_dependencies'
  GROUP BY host)
WHERE cost_gate = 0;

-- stmt1 orgs (R2). One row per org ordinal and semantics version. WANT >= 1 row, < 1000 rows (1000 = cut, STOP),
--   jira_other_rows <= jira_rows <= rows_all_versions. INFO: sum(rows_all_versions) vs stmt0 M (the table can take inserts
--   between calls, a sum over M = INFO "drift", no STOP). rows_all_versions counts unmerged versions too (ReplacingMergeTree, no FINAL).
WITH (SELECT throwIf(max_rows > 19000000 OR max_bytes > 4000000000 OR all_parts > 300000, 'STOP-COST-GATE')
  FROM (SELECT max(host_rows) AS max_rows, max(host_bytes) AS max_bytes, sum(host_parts) AS all_parts
    FROM (SELECT hostName() AS host, sum(rows) AS host_rows, sum(bytes_on_disk) AS host_bytes, count() AS host_parts
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_item_dependencies'
      GROUP BY host))) AS cost_gate, startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:') AS j
SELECT dense_rank() OVER (ORDER BY org_id) AS org_ord, relationship_semantics_version AS semantics,
  count() AS rows_all_versions, countIf(j) AS jira_rows, countIf(j AND relationship_type = 'other') AS jira_other_rows
FROM work_item_dependencies
WHERE cost_gate = 0
GROUP BY org_id, semantics
ORDER BY org_ord, semantics
LIMIT 1000;

-- stmt2 CONTROL: the Jira dependency rows (both ends "jira:") of all orgs by semantics version and type bucket (R6).
--   type_bucket = relationship_type when it is one of the four words jiraRelationship returns (:794-806), else a bucket on
--   lowerUTF8(relationship_type), first hit wins: 'caused' = bucket:caused_by, 'cause' = bucket:causes, 'regress' =
--   bucket:regress, else bucket:other. legacy.v1 rows have no closed writer vocabulary, so no other stored word is printed.
--   WANT >= 1 row with semantics = 'canonical-blocks.v2' and rows_all_versions > 0, else STOP (no Jira link rows to map).
--   WANT < 100 rows (100 = cut, STOP). INFO: per semantics, the type_bucket 'other' rows = sum of stmt3 other_rows.
--   pairs = distinct (org, source, target).
WITH (SELECT throwIf(max_rows > 19000000 OR max_bytes > 4000000000 OR all_parts > 300000, 'STOP-COST-GATE')
  FROM (SELECT max(host_rows) AS max_rows, max(host_bytes) AS max_bytes, sum(host_parts) AS all_parts
    FROM (SELECT hostName() AS host, sum(rows) AS host_rows, sum(bytes_on_disk) AS host_bytes, count() AS host_parts
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_item_dependencies'
      GROUP BY host))) AS cost_gate, startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:') AS j
SELECT relationship_semantics_version AS semantics,
  multiIf(relationship_type IN ('blocks', 'relates_to', 'duplicates', 'other'), relationship_type,
    position(lowerUTF8(relationship_type), 'caused') > 0, 'bucket:caused_by',
    position(lowerUTF8(relationship_type), 'cause') > 0, 'bucket:causes',
    position(lowerUTF8(relationship_type), 'regress') > 0, 'bucket:regress', 'bucket:other') AS type_bucket,
  uniqExact(org_id) AS orgs, count() AS rows_all_versions,
  uniqExact(org_id, source_work_item_id, target_work_item_id) AS pairs, toDate(max(last_synced)) AS last_day
FROM work_item_dependencies
WHERE j AND cost_gate = 0
GROUP BY semantics, type_bucket
ORDER BY semantics, type_bucket
LIMIT 100;

-- stmt3 THE ANSWER (R3, R5): per org ordinal and semantics version, on the stored 'other' Jira rows (o), exact match of n
--   (NAME RULE) to the two owner names, plus the regression wordings. INFO the same (org_ord, semantics) rows as stmt1, with
--   jira_rows and other_rows = stmt1 jira_rows and jira_other_rows (a difference = INFO "drift", no STOP, acp reads). rows_* and pairs_* may be 0 (0 = prod stores that name
--   nowhere today). rows_other_cause_words = other wordings that hold "cause" (e.g. "was caused by"): they stay 'other' in the
--   build. rows_regress / pairs_regress / regress_names = 'other' Jira rows whose n holds "regress" (R5),
--   rows_regress_typed = Jira rows of any other stored type whose n holds "regress". other_names = the count of every
--   wording but the two (no wording is printed: decision a).
WITH (SELECT throwIf(max_rows > 19000000 OR max_bytes > 4000000000 OR all_parts > 300000, 'STOP-COST-GATE')
  FROM (SELECT max(host_rows) AS max_rows, max(host_bytes) AS max_bytes, sum(host_parts) AS all_parts
    FROM (SELECT hostName() AS host, sum(rows) AS host_rows, sum(bytes_on_disk) AS host_bytes, count() AS host_parts
      FROM clusterAllReplicas('default', system.parts)
      WHERE active AND database = (SELECT currentDatabase()) AND table = 'work_item_dependencies'
      GROUP BY host))) AS cost_gate, startsWith(source_work_item_id, 'jira:') AND startsWith(target_work_item_id, 'jira:') AS j, j AND relationship_type = 'other' AS o,
  lowerUTF8(replaceRegexpAll(relationship_type_raw, '^[\\x{0009}-\\x{000D}\\x{0020}\\x{0085}\\x{00A0}\\x{1680}\\x{2000}-\\x{200A}\\x{2028}-\\x{2029}\\x{202F}\\x{205F}\\x{3000}]+|[\\x{0009}-\\x{000D}\\x{0020}\\x{0085}\\x{00A0}\\x{1680}\\x{2000}-\\x{200A}\\x{2028}-\\x{2029}\\x{202F}\\x{205F}\\x{3000}]+$', '')) AS n
SELECT dense_rank() OVER (ORDER BY org_id) AS org_ord, relationship_semantics_version AS semantics,
  countIf(j) AS jira_rows,
  countIf(o) AS other_rows,
  countIf(o AND n = 'is caused by') AS rows_is_caused_by,
  uniqExactIf(source_work_item_id, target_work_item_id, o AND n = 'is caused by') AS pairs_is_caused_by,
  countIf(o AND n = 'causes') AS rows_causes,
  uniqExactIf(source_work_item_id, target_work_item_id, o AND n = 'causes') AS pairs_causes,
  countIf(o AND n NOT IN ('is caused by', 'causes') AND position(n, 'cause') > 0) AS rows_other_cause_words,
  uniqExactIf(n, o AND n NOT IN ('is caused by', 'causes') AND position(n, 'cause') > 0) AS other_cause_words,
  countIf(o AND position(n, 'regress') > 0) AS rows_regress,
  uniqExactIf(source_work_item_id, target_work_item_id, o AND position(n, 'regress') > 0) AS pairs_regress,
  uniqExactIf(n, o AND position(n, 'regress') > 0) AS regress_names,
  countIf(j AND NOT o AND position(n, 'regress') > 0) AS rows_regress_typed,
  countIf(o AND n NOT IN ('is caused by', 'causes')) AS rows_other_names,
  uniqExactIf(n, o AND n NOT IN ('is caused by', 'causes')) AS other_names
FROM work_item_dependencies
WHERE cost_gate = 0
GROUP BY org_id, semantics
ORDER BY org_ord, semantics
LIMIT 1000;
`

// Org f0f0f0f0 holds every arm, org e1e1e1e1 holds the same first pair (cross-org control), org d2d2d2d2 holds no Jira
// row. Merges are stopped; each INSERT is one part (4 parts). The second version of jira:ACME-1 -> jira:ACME-2 in org
// f0f0f0f0 is its own INSERT, so it stays an unmerged version. Name arms: tab, U+00A0 and U+3000 at an end (R1).
var form9600Fixture = []string{
	"SYSTEM STOP MERGES work_item_dependencies",
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-01 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-3', 'jira:ACME-4', 'other', 'Is Caused By', '2026-08-02 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-2', 'jira:ACME-1', 'other', ' Causes ', '2026-08-03 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-5', 'jira:ACME-6', 'other', 'was caused by', '2026-08-03 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-7', 'jira:ACME-8', 'other', 'clones', '2026-08-02 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-8', 'jira:ACME-7', 'other', 'is cloned by', '2026-08-02 12:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-9', 'jira:ACME-10', 'other', 'Custom Link Name That Runs Past Forty Characters', '2026-08-04 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-11', 'jira:ACME-12', 'blocks', 'blocks', '2026-08-04 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-13', 'jira:ACME-12', 'relates_to', 'relates to', '2026-08-04 12:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-14', 'jira:ACME-15', 'other', 'causes', '2026-07-20 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('gh:acme/widget#1', 'gh:acme/widget#2', 'other', 'causes', '2026-08-06 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-16', 'gh:acme/widget#3', 'other', 'causes', '2026-08-06 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-17', 'jira:ACME-18', 'other', '\tcauses', '2026-08-07 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-19', 'jira:ACME-20', 'other', 'is caused by\xC2\xA0', '2026-08-07 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-25', 'jira:ACME-26', 'other', '\xE3\x80\x80Causes', '2026-08-07 12:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-21', 'jira:ACME-22', 'other', 'is regressed by', '2026-08-08 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-29', 'jira:ACME-30', 'relates_to', 'relates to regression', '2026-08-08 11:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2'),
('jira:ACME-23', 'jira:ACME-24', 'other', 'Regression', '2026-07-21 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('jira:ACME-27', 'jira:ACME-28', 'Caused By', 'caused by', '2026-07-22 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('jira:ACME-31', 'jira:ACME-32', 'blocks', 'blocks', '2026-07-23 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('jira:ACME-33', 'jira:ACME-34', 'Custom Words', 'custom words', '2026-07-24 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('jira:ACME-35', 'jira:ACME-36', 'Causes', 'causes', '2026-07-25 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1'),
('jira:ACME-37', 'jira:ACME-38', 'Regressed', 'is regressed by', '2026-07-26 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'legacy.v1')`,
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-05 10:00:00.000', 'f0f0f0f0-0000-4000-8000-000000000001', 'canonical-blocks.v2')`,
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('jira:ACME-1', 'jira:ACME-2', 'other', 'is caused by', '2026-08-01 09:00:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2'),
('jira:ACME-20', 'jira:ACME-21', 'other', 'is caused by', '2026-08-01 09:30:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2'),
('jira:ACME-22', 'jira:ACME-23', 'other', 'clones', '2026-08-01 09:45:00.000', 'e1e1e1e1-0000-4000-8000-000000000002', 'canonical-blocks.v2')`,
	`INSERT INTO work_item_dependencies (source_work_item_id, target_work_item_id, relationship_type, relationship_type_raw, last_synced, org_id, relationship_semantics_version) VALUES
('gh:acme/widget#5', 'gh:acme/widget#6', 'blocks', 'blocks', '2026-08-09 10:00:00.000', 'd2d2d2d2-0000-4000-8000-000000000003', 'canonical-blocks.v2')`,
}

type form9600Statement struct{ label, text string }

// form9600Split is the form's CUT RULE: a statement ends at the first line whose code part (line comment cut off) ends
// with a semicolon. It fails on a semicolon in a comment part.
func form9600Split(t *testing.T, body string) []form9600Statement {
	t.Helper()
	var out []form9600Statement
	var chunk []string
	for _, line := range strings.Split(body, "\n") {
		chunk = append(chunk, line)
		code := strings.TrimSpace(chmigrate.StripLineComments(line))
		if comment := strings.TrimPrefix(line, chmigrate.StripLineComments(line)); strings.Contains(comment, ";") {
			t.Fatalf("a semicolon in a comment: %q", line)
		}
		if strings.Count(code, ";") > 1 || (strings.Contains(code, ";") && !strings.HasSuffix(code, ";")) {
			t.Fatalf("a semicolon inside a code line: %q", line)
		}
		if !strings.HasSuffix(code, ";") {
			continue
		}
		label := ""
		for _, l := range chunk {
			if s := strings.TrimSpace(l); strings.HasPrefix(s, "-- stmt") {
				label = strings.Fields(strings.TrimPrefix(s, "-- "))[0]
				break
			}
		}
		text := strings.TrimSuffix(strings.TrimRight(strings.Join(chunk, "\n"), " \t\n"), ";")
		out = append(out, form9600Statement{label: label, text: text})
		chunk = nil
	}
	if rest := strings.TrimSpace(chmigrate.StripLineComments(strings.Join(chunk, "\n"))); rest != "" {
		t.Fatalf("text after the last statement: %q", rest)
	}
	return out
}

// form9600SpaceClass is the RE2 class (as the form writes it, SQL-escaped) of every rune where unicode.IsSpace is true:
// the set strings.TrimSpace cuts.
func form9600SpaceClass() string {
	var b strings.Builder
	esc := func(r rune) string { return fmt.Sprintf(`\\x{%04X}`, r) }
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !unicode.IsSpace(r) {
			continue
		}
		end := r
		for end+1 <= unicode.MaxRune && unicode.IsSpace(end+1) {
			end++
		}
		b.WriteString(esc(r))
		if end > r {
			b.WriteString("-" + esc(end))
		}
		r = end
	}
	return b.String()
}

func form9600TrimCall() string {
	class := form9600SpaceClass()
	return "replaceRegexpAll(relationship_type_raw, '^[" + class + "]+|[" + class + "]+$', '')"
}

var form9600Gated = []string{"stmt1", "stmt2", "stmt3"}

// form9600Static checks the form text before any database: sha, cut, labels, banned words, gates, name rule, no org literal.
func form9600Static(t *testing.T) ([]form9600Statement, map[string]string) {
	t.Helper()
	sum := sha256.Sum256([]byte(form9600))
	if got := hex.EncodeToString(sum[:]); got != form9600SHA256 {
		t.Fatalf("form sha256 = %s, want %s", got, form9600SHA256)
	}
	if m := regexp.MustCompile(`'[0-9a-fA-F]{8}`).FindString(form9600); m != "" {
		t.Fatalf("form holds an 8-hex literal %q", m)
	}
	if strings.Contains(form9600, "startsWith(org_id") {
		t.Fatal("form holds an org filter: every org is read")
	}
	statements := form9600Split(t, form9600)
	byLabel := map[string]string{}
	labels := make([]string, 0, len(statements))
	for _, s := range statements {
		labels = append(labels, s.label)
		byLabel[s.label] = s.text
	}
	if strings.Join(labels, ",") != "stmtR,stmt0,stmt1,stmt2,stmt3" {
		t.Fatalf("form statements = %v", labels)
	}
	banned := regexp.MustCompile(`(?i)\b(SET|SETTINGS|EXPLAIN|FORMAT|INSERT|ALTER|DROP|CREATE|TRUNCATE|OPTIMIZE|FINAL)\b`)
	for _, s := range statements {
		code := chmigrate.StripLineComments(s.text)
		if m := banned.FindString(code); m != "" {
			t.Fatalf("%s holds %q", s.label, m)
		}
		if n := strings.Count(code, "cost_gate = 0"); n != 1 {
			t.Fatalf("%s: cost_gate = 0 %d times, want 1", s.label, n)
		}
	}
	for _, label := range []string{"stmtR", "stmt0"} {
		if n := strings.Count(byLabel[label], form9600OneGate); n != 1 {
			t.Fatalf("%s: %d system.one gates, want 1", label, n)
		}
	}
	if n := strings.Count(byLabel["stmtR"], "'STOP-CH-MAJOR'"); n != 1 {
		t.Fatalf("stmtR: STOP-CH-MAJOR %d times, want 1", n)
	}
	for _, label := range form9600Gated {
		text := byLabel[label]
		for _, c := range []string{form9600RowsCap, form9600BytesCap, form9600PartsCap, "'STOP-COST-GATE'",
			"FROM work_item_dependencies", "FROM clusterAllReplicas('default', system.parts)", "GROUP BY host", form9600Jira} {
			if n := strings.Count(text, c); n != 1 {
				t.Fatalf("%s: %q %d times, want 1", label, c, n)
			}
		}
		if n := strings.Count(chmigrate.StripLineComments(text), "FROM "); n != 4 {
			t.Fatalf("%s: %d FROM, want 4 (3 in the one gate read of system.parts + 1 data read)", label, n)
		}
		if !strings.Contains(text, "relationship_semantics_version AS semantics") {
			t.Fatalf("%s: no semantics column", label)
		}
	}
	if n := strings.Count(byLabel["stmt3"], form9600TrimCall()); n != 1 {
		t.Fatalf("stmt3: the unicode.IsSpace trim call %d times, want 1: %s", n, form9600TrimCall())
	}
	if strings.Contains(form9600, "trimBoth") {
		t.Fatal("form uses trimBoth (ASCII space only)")
	}
	return statements, byLabel
}

func TestForm9600LinksStaticShape(t *testing.T) {
	statements, _ := form9600Static(t)
	t.Logf("FORM9600 static: %d statements, sha256 %s, space class %s", len(statements), form9600SHA256, form9600SpaceClass())
}

func form9600Render(v any) string {
	value := reflect.ValueOf(v)
	for value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return "NULL"
		}
		value = value.Elem()
	}
	if ts, ok := value.Interface().(time.Time); ok {
		return ts.UTC().Format("2006-01-02")
	}
	return fmt.Sprint(value.Interface())
}

type form9600Result struct {
	cols     []string
	rows     []map[string]string
	readRows uint64
	err      error
}

func form9600Run(ctx context.Context, conn driver.Conn, text, comment string) form9600Result {
	var res form9600Result
	qctx := clickhouse.Context(ctx,
		clickhouse.WithSettings(clickhouse.Settings{"log_comment": comment}),
		clickhouse.WithProgress(func(p *clickhouse.Progress) { res.readRows += p.Rows }))
	rows, err := conn.Query(qctx, text)
	if err != nil {
		res.err = err
		return res
	}
	defer func() { _ = rows.Close() }()
	res.cols = rows.Columns()
	types := rows.ColumnTypes()
	for rows.Next() {
		cells := make([]any, len(types))
		for i, ct := range types {
			cells[i] = reflect.New(ct.ScanType()).Interface()
		}
		if err := rows.Scan(cells...); err != nil {
			res.err = err
			return res
		}
		row := map[string]string{}
		for i, name := range res.cols {
			row[name] = form9600Render(cells[i])
		}
		res.rows = append(res.rows, row)
	}
	res.err = rows.Err()
	return res
}

func form9600Line(label string, row map[string]string, cols []string) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, c+"="+row[c])
	}
	return label + " ROW " + strings.Join(parts, " ")
}

var form9600S3Keys = []string{"jira_rows", "other_rows", "rows_is_caused_by", "pairs_is_caused_by", "rows_causes", "pairs_causes",
	"rows_other_cause_words", "other_cause_words", "rows_regress", "pairs_regress", "regress_names", "rows_regress_typed",
	"rows_other_names", "other_names"}

// s3 is one stmt3 WANT row: every count 0 but the ones set in kv (key, value pairs).
func form9600S3(ord, sem string, kv ...string) map[string]string {
	row := map[string]string{"org_ord": ord, "semantics": sem}
	for _, k := range form9600S3Keys {
		row[k] = "0"
	}
	for i := 0; i+1 < len(kv); i += 2 {
		row[kv[i]] = kv[i+1]
	}
	return row
}

func TestForm9600LinksExecutesAtTheChainHead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	statements, byLabel := form9600Static(t)

	scratch := scratchDatabase(t)
	conn := openDatabase(t, scratch.URI, "")
	db, _, err := chmigrate.NewConnDB(ctx, conn)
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
	result, err := chmigrate.Upgrade(ctx, db, baseline, chain)
	if err != nil {
		t.Fatalf("real chain: %v", err)
	}
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("FORM9600 schema head %s, ClickHouse %s, form sha256 %s", result.Head, version, form9600SHA256)

	// NAME RULE on the engine: for every unicode.IsSpace rune and three non-space controls, the form's trim + lowerUTF8
	// gives the bytes of Go's strings.ToLower(strings.TrimSpace(..)).
	var probes, wants []string
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if unicode.IsSpace(r) || r == 0x180E || r == 0x200B || r == 0xFEFF {
			s := string(r) + "Is Caused By" + string(r)
			probes = append(probes, "unhex('"+strings.ToUpper(hex.EncodeToString([]byte(s)))+"')")
			wants = append(wants, strings.ToUpper(hex.EncodeToString([]byte(strings.ToLower(strings.TrimSpace(s))))))
		}
	}
	pattern := strings.TrimSuffix(strings.TrimPrefix(form9600TrimCall(), "replaceRegexpAll(relationship_type_raw, "), ", '')")
	var gotHex []string
	probe := "SELECT arrayMap(x -> hex(lowerUTF8(replaceRegexpAll(x, " + pattern + ", ''))), [" + strings.Join(probes, ", ") + "])"
	if err := conn.QueryRow(ctx, probe).Scan(&gotHex); err != nil {
		t.Fatalf("name rule probe: %v", err)
	}
	if !reflect.DeepEqual(gotHex, wants) {
		t.Errorf("NAME RULE: engine %v, Go %v", gotHex, wants)
	}
	t.Logf("NAME RULE probe: %d runes (%d unicode.IsSpace + 3 controls), engine = Go strings.ToLower(strings.TrimSpace): %v",
		len(wants), len(wants)-3, reflect.DeepEqual(gotHex, wants))

	for _, statement := range form9600Fixture {
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("fixture: %v\n%s", err, statement)
		}
	}

	stamp := time.Now().UnixNano()
	run := func(label, text, arm string) form9600Result {
		return form9600Run(ctx, conn, text, fmt.Sprintf("form9600-%s-%s-%d", label, arm, stamp))
	}
	num := func(s string) uint64 {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("not a count: %q", s)
		}
		return n
	}

	// PASS path at the real caps.
	pass := map[string]form9600Result{}
	for _, s := range statements {
		res := run(s.label, s.text, "pass")
		if res.err != nil {
			t.Fatalf("%s: SQL error: %v", s.label, res.err)
		}
		for _, row := range res.rows {
			t.Log(form9600Line(s.label, row, res.cols))
		}
		t.Logf("%s rows=%d read_rows=%d", s.label, len(res.rows), res.readRows)
		pass[s.label] = res
	}

	type want struct {
		label string
		rows  []map[string]string
	}
	check := func(arm string, w want, res form9600Result) {
		t.Helper()
		if res.err != nil {
			t.Errorf("%s %s: SQL error: %v", arm, w.label, res.err)
			return
		}
		if len(res.rows) != len(w.rows) {
			t.Errorf("%s %s: %d rows %v, want %d", arm, w.label, len(res.rows), res.rows, len(w.rows))
			return
		}
		for i, row := range w.rows {
			for k, v := range row {
				if res.rows[i][k] != v {
					t.Errorf("%s %s row %d: %s = %s, want %s", arm, w.label, i, k, res.rows[i][k], v)
				}
			}
		}
	}
	check("pass", want{"stmtR", []map[string]string{{"replicas": "1", "replica_rows": "1", "major_min": "26", "major_max": "26", "major_gate": "0"}}}, pass["stmtR"])
	check("pass", want{"stmt0", []map[string]string{{"replicas": "1", "min_part_rows": "28", "max_part_rows": "28",
		"min_parts": "4", "max_parts": "4", "all_parts": "4"}}}, pass["stmt0"])
	if len(pass["stmt0"].rows) != 1 {
		t.FailNow()
	}
	maxRows, allParts := num(pass["stmt0"].rows[0]["max_part_rows"]), num(pass["stmt0"].rows[0]["all_parts"])
	drift := maxRows + allParts + 2
	bound := 2*maxRows + allParts + 2
	const ownGate = 19300001

	const v2, v1 = "canonical-blocks.v2", "legacy.v1"
	s1 := func(ord, sem, all, jira, other string) map[string]string {
		return map[string]string{"org_ord": ord, "semantics": sem, "rows_all_versions": all, "jira_rows": jira, "jira_other_rows": other}
	}
	s2 := func(sem, bucket, orgs, rows, pairs, day string) map[string]string {
		return map[string]string{"semantics": sem, "type_bucket": bucket, "orgs": orgs, "rows_all_versions": rows, "pairs": pairs, "last_day": day}
	}
	s3 := form9600S3
	check("pass", want{"stmt1", []map[string]string{
		s1("1", v2, "1", "0", "0"), s1("2", v2, "3", "3", "3"), s1("3", v2, "17", "15", "12"), s1("3", v1, "7", "7", "2"),
	}}, pass["stmt1"])
	check("pass", want{"stmt2", []map[string]string{
		s2(v2, "blocks", "1", "1", "1", "2026-08-04"),
		s2(v2, "other", "2", "15", "14", "2026-08-08"),
		s2(v2, "relates_to", "1", "2", "2", "2026-08-08"),
		s2(v1, "blocks", "1", "1", "1", "2026-07-23"),
		s2(v1, "bucket:caused_by", "1", "1", "1", "2026-07-22"),
		s2(v1, "bucket:causes", "1", "1", "1", "2026-07-25"),
		s2(v1, "bucket:other", "1", "1", "1", "2026-07-24"),
		s2(v1, "bucket:regress", "1", "1", "1", "2026-07-26"),
		s2(v1, "other", "1", "2", "2", "2026-07-21"),
	}}, pass["stmt2"])
	orgB := s3("2", v2, "jira_rows", "3", "other_rows", "3", "rows_is_caused_by", "2", "pairs_is_caused_by", "2",
		"rows_other_names", "1", "other_names", "1")
	orgC := s3("1", v2)
	check("pass", want{"stmt3", []map[string]string{orgC, orgB,
		s3("3", v2, "jira_rows", "15", "other_rows", "12", "rows_is_caused_by", "4", "pairs_is_caused_by", "3",
			"rows_causes", "3", "pairs_causes", "3", "rows_other_cause_words", "1", "other_cause_words", "1",
			"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
			"rows_other_names", "5", "other_names", "5"),
		s3("3", v1, "jira_rows", "7", "other_rows", "2", "rows_causes", "1", "pairs_causes", "1",
			"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
			"rows_other_names", "1", "other_names", "1"),
	}}, pass["stmt3"])
	for _, label := range form9600Gated {
		got := pass[label].readRows
		if got > bound || got > ownGate {
			t.Errorf("%s: client read_rows %d over STOP bound min(2 x M + A + 2 = %d, %d)", label, got, bound, ownGate)
		}
		if got > drift {
			t.Logf("INFO drift %s: client read_rows %d over M + A + 2 = %d", label, got, drift)
		}
	}

	// Mutants: each edit must hit the text, and each must move the answer.
	mutate := func(label, from, to string) string {
		t.Helper()
		text := byLabel[label]
		if !strings.Contains(text, from) {
			t.Fatalf("mutant %s: %q not in the statement", label, from)
		}
		return strings.ReplaceAll(text, from, to)
	}
	for _, m := range []struct {
		arm, from, to string
		wants         []want
	}{
		{"M-trim", form9600TrimCall(), "trimBoth(relationship_type_raw)", []want{
			{"stmt3", []map[string]string{orgC, orgB,
				s3("3", v2, "jira_rows", "15", "other_rows", "12", "rows_is_caused_by", "3", "pairs_is_caused_by", "2",
					"rows_causes", "1", "pairs_causes", "1", "rows_other_cause_words", "4", "other_cause_words", "4",
					"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
					"rows_other_names", "8", "other_names", "8"),
				s3("3", v1, "jira_rows", "7", "other_rows", "2", "rows_causes", "1", "pairs_causes", "1",
					"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
					"rows_other_names", "1", "other_names", "1"),
			}},
		}},
		{"M-norm", "lowerUTF8(" + form9600TrimCall() + ")", "relationship_type_raw", []want{
			{"stmt3", []map[string]string{orgC, orgB,
				s3("3", v2, "jira_rows", "15", "other_rows", "12", "rows_is_caused_by", "2", "pairs_is_caused_by", "1",
					"rows_other_cause_words", "3", "other_cause_words", "3",
					"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
					"rows_other_names", "10", "other_names", "10"),
				s3("3", v1, "jira_rows", "7", "other_rows", "2", "rows_causes", "1", "pairs_causes", "1",
					"rows_regress_typed", "1", "rows_other_names", "1", "other_names", "1"),
			}},
		}},
		{"M-type", "relationship_type = 'other'", "relationship_type = 'other_mutant'", []want{
			{"stmt1", []map[string]string{
				s1("1", v2, "1", "0", "0"), s1("2", v2, "3", "3", "0"), s1("3", v2, "17", "15", "0"), s1("3", v1, "7", "7", "0"),
			}},
			{"stmt3", []map[string]string{orgC, s3("2", v2, "jira_rows", "3"),
				s3("3", v2, "jira_rows", "15", "rows_regress_typed", "2"),
				s3("3", v1, "jira_rows", "7", "rows_regress_typed", "2"),
			}},
		}},
		{"M-jira", "'jira:'", "'xjira:'", []want{
			{"stmt1", []map[string]string{
				s1("1", v2, "1", "0", "0"), s1("2", v2, "3", "0", "0"), s1("3", v2, "17", "0", "0"), s1("3", v1, "7", "0", "0"),
			}},
			{"stmt2", nil},
			{"stmt3", []map[string]string{orgC, s3("2", v2), s3("3", v2), s3("3", v1)}},
		}},
		{"M-jira-drop", form9600Jira, "1 AS j", []want{
			{"stmt3", []map[string]string{s3("1", v2, "jira_rows", "1"), orgB,
				s3("3", v2, "jira_rows", "17", "other_rows", "14", "rows_is_caused_by", "4", "pairs_is_caused_by", "3",
					"rows_causes", "5", "pairs_causes", "5", "rows_other_cause_words", "1", "other_cause_words", "1",
					"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
					"rows_other_names", "5", "other_names", "5"),
				s3("3", v1, "jira_rows", "7", "other_rows", "2", "rows_causes", "1", "pairs_causes", "1",
					"rows_regress", "1", "pairs_regress", "1", "regress_names", "1", "rows_regress_typed", "1",
					"rows_other_names", "1", "other_names", "1"),
			}},
		}},
		{"M-ord", "OVER (ORDER BY org_id)", "OVER (ORDER BY org_id DESC)", []want{
			{"stmt1", []map[string]string{
				s1("1", v2, "17", "15", "12"), s1("1", v1, "7", "7", "2"), s1("2", v2, "3", "3", "3"), s1("3", v2, "1", "0", "0"),
			}},
		}},
		{"M-words", form9600Words, "IN ('blocks_mutant')", []want{
			{"stmt2", []map[string]string{
				s2(v2, "bucket:other", "2", "18", "17", "2026-08-08"),
				s2(v1, "bucket:caused_by", "1", "1", "1", "2026-07-22"),
				s2(v1, "bucket:causes", "1", "1", "1", "2026-07-25"),
				s2(v1, "bucket:other", "1", "4", "4", "2026-07-24"),
				s2(v1, "bucket:regress", "1", "1", "1", "2026-07-26"),
			}},
		}},
	} {
		for _, w := range m.wants {
			res := run(w.label, mutate(w.label, m.from, m.to), m.arm)
			for _, row := range res.rows {
				t.Log(m.arm + " " + form9600Line(w.label, row, res.cols))
			}
			t.Logf("%s %s rows=%d err=%v", m.arm, w.label, len(res.rows), res.err)
			check(m.arm, w, res)
		}
	}

	// Gate fires: ONE cap literal lowered to 0, the rest byte for byte. WANT code 395 with the gate text; the cost and
	// one gates must stop at analysis (query log ExceptionBeforeStart) with no data row read.
	type fire struct{ label, cap, comment string }
	var fires []fire
	fireOne := func(label, capName, from, to, wantText string) {
		t.Helper()
		comment := fmt.Sprintf("form9600-%s-gate-%s-%d", label, capName, stamp)
		res := form9600Run(ctx, conn, mutate(label, from, to), comment)
		if res.err == nil || !strings.Contains(res.err.Error(), wantText) || !strings.Contains(res.err.Error(), "395") {
			t.Errorf("GATE %s %s: err = %v, want code 395 %s", label, capName, res.err, wantText)
			return
		}
		t.Logf("GATE %s %s fired: client read_rows=%d error: %s", label, capName, res.readRows, strings.SplitN(res.err.Error(), "\n", 2)[0])
		fires = append(fires, fire{label, capName, comment})
	}
	fireOne("stmtR", "major", form9600Major, "major_min != 25", "STOP-CH-MAJOR")
	fireOne("stmtR", "one", form9600OneGate, "!= 0, 'STOP-ONE-GATE'", "STOP-ONE-GATE")
	fireOne("stmt0", "one", form9600OneGate, "!= 0, 'STOP-ONE-GATE'", "STOP-ONE-GATE")
	for _, label := range form9600Gated {
		fireOne(label, "rows", form9600RowsCap, "max_rows > 0", "STOP-COST-GATE")
		fireOne(label, "bytes", form9600BytesCap, "max_bytes > 0", "STOP-COST-GATE")
		fireOne(label, "parts", form9600PartsCap, "all_parts > 0", "STOP-COST-GATE")
	}
	if len(fires) != 12 {
		t.Errorf("gates fired %d times, want 12", len(fires))
	}
	if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("query log not readable: %v", err)
	}
	logRows := func(comment string) ([]string, uint64) {
		t.Helper()
		rows, err := conn.Query(ctx, `SELECT toString(type), read_rows FROM system.query_log
			WHERE log_comment = ? AND is_initial_query AND type != 'QueryStart' ORDER BY event_time_microseconds`, comment)
		if err != nil {
			t.Fatalf("query log: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var types []string
		var read uint64
		for rows.Next() {
			var kind string
			var n uint64
			if err := rows.Scan(&kind, &n); err != nil {
				t.Fatalf("query log scan: %v", err)
			}
			types = append(types, kind)
			read += n
		}
		return types, read
	}
	for _, f := range fires {
		types, read := logRows(f.comment)
		t.Logf("GATE %s %s query_log types=%v read_rows=%d", f.label, f.cap, types, read)
		if f.cap == "major" {
			continue
		}
		if len(types) != 1 || types[0] != "ExceptionBeforeStart" {
			t.Errorf("GATE %s %s: query_log types %v, want [ExceptionBeforeStart]", f.label, f.cap, types)
		}
		limit := allParts + 1
		if f.cap == "one" {
			limit = 3
		}
		if read > limit {
			t.Errorf("GATE %s %s: query_log read_rows %d, want <= %d (gate reads only)", f.label, f.cap, read, limit)
		}
	}
	for _, s := range statements {
		types, read := logRows(fmt.Sprintf("form9600-%s-pass-%d", s.label, stamp))
		t.Logf("PASS %s query_log types=%v read_rows=%d bound=%d", s.label, types, read, bound)
		if len(types) != 1 || types[0] != "QueryFinish" {
			t.Errorf("PASS %s: query_log types %v, want [QueryFinish]", s.label, types)
		}
		if s.label != "stmtR" && s.label != "stmt0" && (read > bound || read > ownGate) {
			t.Errorf("PASS %s: query_log read_rows %d, over STOP bound min(2 x M + A + 2 = %d, %d)", s.label, read, bound, ownGate)
		}
		if s.label != "stmtR" && s.label != "stmt0" && read > drift {
			t.Logf("INFO drift %s: query_log read_rows %d over M + A + 2 = %d", s.label, read, drift)
		}
	}
}
