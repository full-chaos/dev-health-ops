//go:build integration

package chmigrate_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// Throwaway exec proof of FLOOR-13902-17 (F1 key ranges; the cells of the F1 grid in floor13902_17_f1_integration_test.go) + SIZE-13902-8 (CHAOS-13902, card -39; -15: the 20 test-suite run parts, K 22, a T2 arm; -14: the stmt2 / stmt6 sets in 8 / 7 FINAL hash parts gated on the hashed scan u, K 15; stmt1 set K 9; file name and Test names keep -6 / v6 / v10): not for merge.
// f6Form = the lane file with every prod-derived literal swapped to a synthetic value (the org prefix -> f0f0f0f0, the Q0 window day ->
// 2031-01-02, its two times -> 03:04:00 and 03:07:00). Its sha256 is pinned. f10Stmt1 / f10Stmt2 / f10Stmt6 = the FLOOR-13902-10 stmt1 /
// stmt2 / stmt6 cuts (swapped, pinned): the reference of their hash parts (f11Sets). f9Stmt3 / f9Stmt4 = the FLOOR-13902-9 stmt3 / stmt4
// cuts (swapped, pinned): the reference of their parts (stmt3 + stmt17 + stmt18, stmt4 + stmt19). f6Size = SIZE-13902-8 (7 statements,
// swapped, pinned). It reuses the FLOOR-13902-5 cell (f3*) and FLOOR-13902-2 cell (floor2*) helpers.
const (
	f6SHA256 = "274d662a9211d7d64227e0b2a5f7d7e69125c237cde37b73f872040406632467"
	m1       = "7a7a7a7a-0000-4000-8000-00000000007a"
)

const f6Form = `-- FLOOR-13902-17: raw floor + gone-repository read of CHAOS-13902 (card -39), every family the recompute can ERASE.
--   ClickHouse, SELECT only. Lane l13902-38 (lead fcsup), 2026-12-03. Prod: NOT EXECUTED. Plan: PLAN-13902-38-10 / -11 / -12 (F1, pm ruling
--   after SIZE-13902-9 call 0: F1 for ALL three sets, one form).
-- Hunks vs FLOOR-13902-15 78246118a279 (FLOOR-13902-16 = the index / bytes bounds forms, VOID, never a lane file):
--   H1 this header block (NEW).
--   H2 the run-part set (stmt5, stmt8, stmt9..stmt16, stmt36..stmt45; N_max 20, K 22), the stmt2 set (stmt2, stmt23..stmt27, stmt31,
--      stmt32 + NEW stmt46, stmt47; N_max 10, K 18) and the stmt6 set (stmt6, stmt28..stmt30, stmt33..stmt35; N_max 7, K 15): the hash part
--      filters (cityHash64(run_id) % N = p, cityHash64(day) % N = p) -> F1 KEY RANGES: the placeholder F1_RAW_S<n> (in double braces) on the raw arms (the FINAL reads)
--      and F1_STO_S<n> on the stored arms of statement n. Gate: + mark ORG-1 (org_gate, STOP-ORG-MARKS, mergeTreeIndex of each raw
--      table, after the cost gate); u_part on the same atoms + the edge of each FINAL table; cost cap + the mergeTreeIndex rows, s + 2 per
--      raw table. The run-part stored arm keeps NO part filter (every part outputs every stored scope: the -15 MIN merge, ts_n 20, stays).
--   Every other statement (stmt1, stmt3, stmt4, stmt7, stmt17..stmt22), Q0 and the 18 output columns: byte-equal to FLOOR-13902-15.
-- F1 grid (constants, no data read for the bounds; nothing moves on an insert or a merge):
--   repo cell I of a row = the count of C_h <= repo_id, h = 1..15, C_h = toUUID('<h>0000000-0000-0000-<80 + 4h, hex>00-000000000000') (both
--   UUID halves rise with h, so the C_h order is the same whichever half ClickHouse compares first; CI F1-COVER checks it),
--   run cell J (depth D = 3..6): S_0 = '' (J 0 = run_id < '000'), S_j = (j - 1) as D digits (j = 1..10^D), S_(10^D+1) = ':' (every run_id
--   whose first byte is above '9'); J = the largest j with S_j <= run_id (byte order). Cell = I x (10^D + 2) + J: the cell order is the
--   key order inside one repo (a cell of several repos is one run_id range per repo: the edge counts the repos).
--   Part p = the cells [start_p, start_(p+1)) of the SIZE-13902-10 call-T tiling (start_0 = 0):
--     raw   lower (I, J) >= (i, j): repo_id >= C_(i+1) OR (repo_id >= C_i AND run_id >= S_j)   (none for (0, 0))
--     raw   upper (I, J) <  (i, j): repo_id <  C_(i+1) AND (repo_id <  C_i OR run_id <  S_j)   (none for the last part)
--     (C_0 = -inf, C_16 = +inf, S_0 = '': the side that is always true is left out). Stored: a repo's rows go to the part that holds its
--     cell (I, 0): lower repo_id >= C_i (j = 0) / repo_id >= C_(i+1) (j > 0); upper repo_id < C_i (j = 0) / repo_id < C_(i+1) (j > 0).
--   f1-fill.sh (l13902-scripts-24) checks the call-T out (exit 3 on any miss) and writes the atoms per statement; a part p >= N = '0'.
-- FORTY-SEVEN data statements, one per connector call, file order stmt1, stmt2, ..., stmt47 (cut marker '-- stmtN ' with the space); every
--   sent statement <= 14,000 chars AS FILLED (CI cell, longest D6 atoms). No prod value in this file (its CI copy is public).
-- FLOOR-13902-15: raw floor + gone-repository read of CHAOS-13902 (card -40 / -39, the lead picks), every family the recompute can ERASE.
--   ClickHouse, SELECT only. Lane l13902-38 (lead fcsup), 2026-12-03. Prod: NOT EXECUTED. Plan: PLAN-13902-38-5 (acp read OPEN).
-- Hunks vs FLOOR-13902-14 637a7c508eb0 (pushed at #7152 db9f30f7c97e; its K measure: Go run 47028684445, job 143988777865):
--   H1 this header block (NEW).
--   H2 the stmt5 set (the test-suite RUN parts) N 10 -> 20: stmt5, stmt8, stmt9..stmt16 = parts 0..9 and NEW stmt36..stmt45 = parts 10..19,
--      cityHash64(run_id) % 20 = p; K 16 -> 22 (push 2 T4 max slope 17.454 x 1.25; margin table PLAN-13902-38-5 s1: x1.5 worst part
--      18.75 M at N 20, u_limit 30,504,029). The text of each part = the FLOOR-13902-14 stmt5 text with the part number, the stmt literal,
--      the hash and the K (gate literal + its comment line).
--   Every other statement (stmt1..stmt4, stmt6, stmt7, stmt17..stmt35), Q0 and the 18 output columns: byte-equal to FLOOR-13902-14.
-- FORTY-FIVE data statements, one per connector call, file order stmt1, stmt2, ..., stmt45 (cut marker '-- stmtN ' with the space); every
--   sent statement <= 14,000 chars (CI cell). No prod value in this file (its CI copy is public).
-- FLOOR-13902-14: raw floor + gone-repository read of CHAOS-13902 (CARD-13902-recompute-39), every family the recompute can ERASE.
--   ClickHouse, SELECT only. Lane l13902-38 (lead fcsup), 2026-12-03. Prod: NOT EXECUTED. Plan: PLAN-13902-38-3 eec98c5da908 (acp READ OK).
--   acp FORM read of this file: OPEN.
-- Hunks vs FLOOR-13902-12 5d7af7128919 (frozen; card -37 STOP at SIZE-13902-5 call 6; FLOOR-13902-13 ead205035928 = the argMax shape, VOID,
--   never run on prod; its header is NOT carried):
--   H1 this header block (NEW).
--   H2 the stmt2 set = 8 hash parts (stmt2, stmt23..stmt27 + NEW stmt31, stmt32; cityHash64(.) % 8) and the stmt6 set = 7 hash parts
--      (stmt6, stmt28..stmt30 + NEW stmt33, stmt34, stmt35; % 7). Text below the WITH = the FLOOR-13902-12 part text (FINAL raw arms, no
--      dedup change) with the part filters % N = p and the stmt literal. Gate = the FLOOR-13902-11 gate shape: u_part = the hashed byteSize
--      scan of EVERY table of the part, ci_pipeline_runs included (no META term, no parts_columns read); K 15 (both sets); cost cap
--      k ci_pipeline_runs 3, coverage_snapshots 2, stored -10 k + 1; f 2; s = 1 (ORG-1) + the u_part scans: 7 (stmt2 set, 6 tables) /
--      4 (stmt6 set, 3 tables). s counts scans, not parts.
--   H3 stmt1, stmt20..stmt22: K 6 -> 9 (the gate literal and its comment line only).
--   Q0, stmt3..stmt5, stmt7..stmt19 and the 18 output columns: byte-equal to FLOOR-13902-12.
--   K = ceil(1.25 x the max FINAL T16 slope): stmt2 set 11.264 (FLOOR-13902-11 CI run 46892379401) -> 15; stmt6 set 8.733 (push 1 control,
--      run 47021039841) -> 11, 15 taken (pm); stmt1 set 7.038 (run 47021039841) -> 9. Margin table at x1.5: PLAN-13902-38-3 s2.
-- THIRTY-FIVE data statements, one per connector call, file order stmt1, stmt2, ..., stmt35 (cut marker '-- stmtN ' with the space); every
--   sent statement <= 14,000 chars (CI cell). No prod value in this file (its CI copy is public).
-- FLOOR-13902-12: raw floor + gone-repository read of CHAOS-13902 (CARD-13902-recompute-36), every family the recompute can ERASE.
--   ClickHouse, SELECT only. Lane l13902-35 (lead fcsup), 2026-12-02. Prod: NOT EXECUTED. acp FORM read: OPEN.
-- Hunks vs FLOOR-13902-11 aa6fdbd34f5e (never reported, never read; its header follows as history):
--   H1 this header block (NEW).
--   H2 stmt2, stmt23..stmt27 (the 6 hash parts of FLOOR-13902-10 stmt2) and stmt6, stmt28..stmt30 (the 4 hash parts of FLOOR-13902-10 stmt6):
--      the part header and the gate (WITH) only; the text below the WITH is byte-equal to FLOOR-13902-11. Gate change: u_part counts
--      ci_pipeline_runs WHOLE = mem_in.1, the parts_columns bytes of its named columns (every org, every active part, no hash; a Compact
--      part counts its whole data_uncompressed_bytes once, on its org_id row; = the FLOOR-13902-10 META rule for that table); every other
--      table of the part keeps its hashed SCAN term. Cost cap: k ci_pipeline_runs back to the FLOOR-13902-10 k 2 (no scan of it), the other
--      tables -10 k + 1; s 6 (stmt2 set) / 3 (stmt6 set); + 2 x the parts_columns rows of mem_in. K per set from the CI slopes of this
--      gate: K = ceil(1.25 x the max T16 slope of the set): stmt2 set max 5.688 -> K 8 (unchanged); stmt6 set max 3.819 -> K 5 (was 6)
--      (K measure run: PR #7152 head 6f1ddeb11eaa, Go run 46899147375; EXEC-PROOF-FLOOR-13902-12 / PEAK-13902-12).
--   Why (CI of FLOOR-13902-11 on PR #7152 head f424fe0c2bd0, Go run 46892379401, job 143501625260): the T16 slopes of the stmt2 / stmt6
--      hash parts against the hashed u_part were above K (stmt2 set up to 11.264 > K 8, stmt6 set up to 8.523 > K 6): the
--      ci_pipeline_runs FINAL read memory does not fall with the run_id hash, so a hashed term understates it. The stmt1 set (git
--      tables) fell with the hash: its T16 slopes <= 5.165 <= K 6, so stmt1, stmt20..stmt22 are byte-equal to FLOOR-13902-11.
--   Q0, stmt1, stmt3..stmt5, stmt7..stmt22 and the 18 output columns: byte-equal to FLOOR-13902-11 (= FLOOR-13902-10 where -11 kept them).
--   Worst case: a stmt2 / stmt6 part now counts all of ci_pipeline_runs; if that table holds most of the -10 u, a part cannot pass its
--   margin; SIZE-13902-5 calls 6-7 print the real part u before the fill, and a margin_ok 0 there is a SIZE STOP (the safe ending; the
--   gate is not loosened for it). Card -36 holds the worst-case numbers (no prod value in this file: its CI copy is public).
-- FLOOR-13902-11: raw floor + gone-repository read of CHAOS-13902 (CARD-13902-recompute-35), every family the recompute can ERASE.
--   ClickHouse, SELECT only. Lane l13902-35 (lead fcsup), 2026-12-02. Prod: NOT EXECUTED. acp FORM read: OPEN.
-- Hunks vs FLOOR-13902-10 b2d34d5a6057 (frozen):
--   H1 this header block (NEW), above the FLOOR-13902-10 header (kept unchanged: history; its "NINETEEN" and the stmt1 / stmt2 / stmt6
--      gate text there are history).
--   H2 stmt1 = PART 1 of 4 of FLOOR-13902-10 stmt1 (replaces it); H3 stmt2 = PART 1 of 6 of FLOOR-13902-10 stmt2 (replaces it);
--   H4 stmt6 = PART 1 of 4 of FLOOR-13902-10 stmt6 (replaces it); H5 NEW stmt20..stmt30 after stmt19: stmt20-22 = stmt1 parts 2-4,
--      stmt23-27 = stmt2 parts 2-6, stmt28-30 = stmt6 parts 2-4.
--   Q0, stmt3, stmt4, stmt5, stmt7..stmt19 and the 18 output columns: byte-equal to FLOOR-13902-10.
--   Items for the acp read (lead 2026-12-02):
--   (a) GATE KIND of the stmt1 / stmt2 / stmt6 hash parts: META u (system.parts_columns bytes of whole tables, every org) -> SCAN u
--       (u_part = sum(byteSize(the named columns)) of the org's rows the part reads, every version, no FINAL). The cost cap of a part counts
--       the new scans: k = the -10 k + 1 per table (each scan reads its table once more), s = 1 (ORG-1) + the scans (9 / 7 / 4), no PC term
--       (no parts_columns read). SIZE-13902-4 calls 5-7 (the grouped scans of the part u): own cap n_rep x (2 x PC + 3 x P +
--       ceil(1.25 x (marks x 8192 + PT)) + 2), own memory gate 1 x u_whole + B.
--   (b) FLOOR_MAX_AGE_S (l13902-lib.sh, l13902-scripts-19) 600 -> 1200: 30 calls per chunk (was 19) x ~30 s per connector call = ~900 s >
--       600 s; 1200 s = ~40 s per call.
--   (c) MERGE of the N parts of a split set (l13902-lib.sh floor_check and the CI cell f11Merge): per (family, scope) stored_first_day MIN
--       and stored_days SUM; per (raw_table, scope) raw_first_day MIN over every row of the set's parts; family '_raw' = a raw scope with
--       no stored row in its part. CI: the MERGE of the parts = the one-statement FLOOR-13902-10 rows on the same data (the PASS, QF1 and
--       ZERO fixtures, the S1-S3 generateRandom seeds, and join_use_nulls 1).
--   Run-time values (acp ruling 2026-12-02: the prod rolls run before card -35): SIZE-13902-4 and every gate read u, the k limits, the
--   parts and the caps live at run time; no pre-roll number is pinned here. ops main ddf4530e4456 vs c61a5456d9cb: no chmigrate change.
-- Why: SIZE-13902-3 call 1 on prod = STOP margin_ok 0 (u >= 0.8 x u_limit) for stmt1, stmt2 and stmt6 (card -35 s12 holds the u values and
--   the STOP file; no prod value is in this file: its CI copy is public).
-- Split of stmt1 / stmt2 / stmt6 (why a hash split, not a table split):
--   (a) The -10 gate u is META: the parts_columns bytes of whole tables, EVERY org. The STOP gives one u per statement, not per table.
--       A table split cannot pass the worst case: one table can hold the whole u of its statement (each STOP u is above 0.8 x u_limit),
--       and no row filter makes a META u smaller.
--   (b) The STOP rows show the stored side is not small: ci_pipeline_runs has the same 7 named columns in stmt2 and stmt6, so
--       u(stmt2) - u(stmt6) = (cicd + the 4 testops daily tables) - (coverage_snapshots + testops_coverage_metrics_daily) is a lower
--       bound of the stmt2 stored tables (card -35 s12: not small). A split of the raw side only (the run-part shape: stored whole in each
--       part) can fail.
--   (c) So EVERY table read of the statement is split in N hash parts and the gate u is a SCAN u that a part filter makes smaller:
--       part p reads the stored rows with cityHash64(day) % N = p (every stored key holds day: a key is whole in one part; a day is in
--       one part) and the raw rows with cityHash64(<key column>) % N = p, key column = git_commits hash, git_pull_requests number,
--       git_pull_request_reviews submitted_at (no FINAL), ci_pipeline_runs run_id, coverage_snapshots run_id (each FINAL key holds it:
--       every version of a key is in one part; the coverage join on (org_id, repo_id, run_id) stays inside the part).
--       u_part = the sum over the part's tables of sum(byteSize(the named columns)) of the org's rows the part reads (stored: [FROM, TO]
--       + the day hash; raw: the key hash), every version, no FINAL (= the FLOOR-13902-9 stmt5 u_part rule).
--   (d) N from the worst case (the org holds all of the STOP u, even hash; x 1.5 for byteSize: it counts org_id as a String, in a part
--       it is LowCardinality, so the scan u can be above the META share): N 4 (stmt1), 6 (stmt2), 4 (stmt6) put every part under
--       0.5 x u_limit (card -35 s12 table). This does not need the per-table split of u. SIZE-13902-4 calls 5-7 print the real u of every
--       part (the same scan, no day range, so >= the FLOOR u_part at any chunk) before the QF1 fill: WANT every margin_ok 1, no hand
--       decision.
--   (e) K of each part = the K of its -10 statement (6 / 8 / 6); CI slopes: PEAK-13902-11.md.
-- Rows of a part: FLOOR-13902-10 text below the WITH, with the part filters, the stmt literal, and FULL OUTER JOIN (was LEFT JOIN) of the
--   stored side p and the raw side r: a raw (raw_table, scope) of the part that no stored row of the part takes = ONE row family '_raw'
--   (raw_table, scope_id, raw_first_day; stored_first_day 'none', stored_days 0; join_use_nulls 0 or 1 gives the same rows).
-- Merge of the N parts (l13902-lib.sh floor_check; the CI cell does the same merge): per (family, scope): stored_first_day = MIN,
--   stored_days = SUM over the parts that hold it (the day sets are disjoint); per (raw_table, scope): raw_first_day = MIN over EVERY row
--   of the N parts with that raw_table and scope (any family, '_raw' too; 'none' only when no part has a raw row). Then the -10 rule per
--   (family, raw_table, scope). The merged rows = the FLOOR-13902-10 statement's rows (CI: EXEC-PROOF-FLOOR-13902-11.md, + a DROP-PART
--   mutant per part).
-- Cost cap of a part = n_rep x (f x ceil(1.25 x (sum(marks x k) x 8192 + P)) + (1 + s) x (2P + 1) + 1) over its tables (no parts_columns
--   read, so no PC term); k = the -10 k + 1 (the u_part scan reads each table once more); f 2; s = 1 (ORG-1) + the scans (8 / 6 / 3).
--   Every part reads ALL of the org's granules of its tables (the hash is not a key prefix): prod read work of these statements = N x.
-- THIRTY data statements, one per connector call, file order stmt1, stmt2, ..., stmt30 (the marker of statement N = the line that starts
--   with '-- stmtN' and a space; the sent text = from it to the first line after it that does not start with '--' and ends in ';').
--   Every sent statement <= 14,000 chars (CI cell).
-- FLOOR-13902-10: raw floor + gone-repository read of CHAOS-13902 (CARD-13902-recompute-33), every family the recompute can ERASE.
--   ClickHouse, SELECT only. = FLOOR-13902-9 6b5f6e2a0e84 (frozen) with every sent statement <= 14,000 chars (the CH connector took no
--   statement longer than 14,033 chars; the card -32 SIZE call of 43,563 chars ended "Internal server error" 2031-01-02; acp ruling + lead
--   scope add on card -32). The sent text of a statement = from its '-- stmtN ' line to the first line after it that does not start with
--   '--' and ends in ';' (card CH line form; comment lines are sent). FLOOR-13902-9 stmt3 (27,691 chars) is split by family in 3 parts:
--   stmt3 (part 1), stmt17 (part 2), stmt18 (part 3); FLOOR-13902-9 stmt4 (17,778 chars) by table in 2 parts: stmt4 (part 1), stmt19
--   (part 2). A part = the -9 statement text with only the arms of its families / tables (the ARRAY JOIN map keeps the lines of its
--   families) and the stmt literal of the part; its own cost gate and memory gate = the -9 formula (f, s, K, B) over the tables the
--   part reads (the Go spec rebuilds each WITH). The long comments of -9 stmt3 / stmt4 moved to this header (2 blocks at its end).
--   Q0, stmt1, stmt2, stmt5..stmt16 and the 18 output columns: byte-equal to FLOOR-13902-9. NINETEEN data statements (one per connector
--   call, file order stmt1, stmt2, ..., stmt19; the -9 text below says SIXTEEN: history). CI: EXEC-PROOF-FLOOR-13902-10.md (the union
--   of the parts' family rows = the -9 statement's rows; every sent statement <= 14,000 chars). Lane l13902-33 (lead fcsup), 2031-01-02.
--   Prod: NOT EXECUTED. acp FORM read: OPEN.
--   FINAL reads per part (acp: the split adds no second FINAL read of a table): stmt3 work_items FINAL once (f 2 covers its double
--   read of a part), stmt17 ai_attribution_resolved (a FINAL view over ai_attribution) once; stmt18, stmt4, stmt19: no FINAL. No table is
--   read with FINAL in two parts, and no part reads a table more often than the -9 statement did (k per part <= the -9 k). Each part's cap:
--   its own read_rows_cap = n_rep x (f x ceil(1.25 x (sum(marks x k) x 8192 + P)) + (1 + s) x (2P + 1) + 2 x PC + 1) over ITS tables
--   (stmt3 f 2 s 1, k user_metrics_daily 3, work_item_user_metrics_daily 2; stmt17 / stmt18 f 2 s 1, k 1 each (stmt18 keeps the -9 f 2
--   though it reads no FINAL: a higher cap, the safe side); stmt4 / stmt19 f 1 s 3, k repos 2). CI values per part: PEAK-13902-10.md.
--   The -9 header follows unchanged (history).
-- FLOOR-13902-9: raw floor + gone-repository read of CHAOS-13902 (CARD-13902-recompute-32), every family the recompute can ERASE.
--   ClickHouse, SELECT only. = FLOOR-13902-8 30ddfdedb0f2 (frozen) + acp read of card -31: REQ-1 the 10 test-suite RUN parts (stmt5,
--   stmt8, stmt9..stmt16) read test_suite_results ONCE (one FINAL read; -8 read it 3 times + u_part): cost cap k test_suite_results
--   3 = 2 (FINAL) + 1 (u_part), f 1, every factor named below (the cap at prod size: PEAK-13902-9 "Cap at prod"); REQ-3 K 16
--   in the 10 parts (was 12). Every other statement, Q0 and every output column: unchanged. SIZE-13902-2.sql (system tables only)
--   prints every gate's U and cost cap before Q-f1. Lane l13902-32 (lead fcsup), 2031-01-02.
--   FLOOR-13902-8 = FLOOR-13902-7 aace7d671a40 (frozen) + acp read of card -30 R1: the memory gate K = 6 (was 4) in EVERY
--   statement, K = 8 in stmt2, K = 12 in the 10 test-suite parts (CI: the stmt5 ADVERSE T16 two-point slope was 5.51 > 4; the repo-split stmt5 / stmt8
--   measured local slopes up to 9.58 at max_threads 16, PEAK-13902-8.md), and the test-suite shape split by RUN in 10 parts
--   (cityHash64(run_id) % 10: stmt5, stmt8, stmt9..stmt16; was 2 repo parts; prod: the org holds all test_suite_results
--   rows, in 3 repos, lead decision 2031-01-02). SIZE-13902-1.sql reads every gate's U before Q-f1. Lane l13902-31 (lead fcsup), 2031-01-02.
--   FLOOR-13902-7 = FLOOR-13902-6 c3bbc31cca54 (frozen) + stmt5 split by scope into stmt5 / stmt8 (lead decision 2031-01-02).
--   FLOOR-13902-6 = FLOOR-13902-5 6d68836bbee0 + the 2031-01-02 Q-f1 stmt2 memory STOP fix (acp ruling, BRIEF-l13902-29):
--   (a) FLOOR-13902-5 stmt2 is split by shape into stmt2 (ci_pipeline_runs), stmt5 + stmt8 (test_suite_results, the window arm
--   rewritten as GROUP BY + anti-join, equal rows; by scope in 2 parts: cityHash64(repo_id) % 2 = 0 / 1), stmt6 (coverage join),
--   stmt7 (deployments + incidents); (b) EVERY statement gets a memory gate (STOP-MEM-GATE) and its cost cap x the replica count;
--   (c) a head statement Q0 (Q-f1 only). (-8) SIXTEEN data statements
--   (one per connector call, file order stmt1, stmt2, ..., stmt16) run by pm per chunk at the run minute
--   right before 'chunk-start.sh <FROM> <TO> <DIGEST> --go' (card s4 step 1, (y)), and once right before the pass-2 batch
--   (chunk P2F). Lane l13902-29 (lead fcsup), 2031-01-02. Prod: NOT EXECUTED. CI exec + peaks: EXEC-PROOF-FLOOR-13902-8.md,
--   PEAK-13902-8.md. acp FORM read: OPEN. Code cites at ops 528cf9c8fd87 (= 3207ac6258c0 for these tables, card -28 (vv)).
-- Placeholders: {{FROM}} {{TO}} = the chunk bounds; {{FILL_ID}} = 12 hex written by the fill. Only
--   'chunk-start.sh --floor-sql <FROM> <TO>' fills them (ledger line FLOOR-FILL <C> fill=<id> sql_sha12=<..>). Q0 has none.
-- Why: SIZING-14285-6.out (e0d4de33c436 :7) raw git_commits start 2025-11-01, stored daily rows from 2025-07-26. A family
--   that ERASEs (writes zeros or retracted = 1 over a live stored key it does not produce, card s13) turns a day with live
--   stored keys and no raw source into zeros. Floor(T, S) = max(card --from 2026-04-17, first day of raw or input table T
--   for scope S, all days, read now). S = the repo when T has a repo key, else the org.
-- Output columns, every row (18): stmt, family (stored table), raw_table, scope_id (repo id CUT to its first 8 hex, or 'org';
--   no full id), raw_first_day ('none' = no raw row), stored_first_day (first stored day in [FROM, TO]), stored_days,
--   read_rows_cap, orgs (ORG-1: uniqExact(org_id) of one table of the statement, WANT 1), fam_rows (the statement's family
--   rows), scopes_full / scopes_cut (distinct full ids / 8-hex cuts of those rows: WANT equal), read_at (server now(), UTC,
--   to the second), fill_id (the fill nonce), gone_keys, gone_repos, gone_first_day, empty_repo_keys (stmt4 only; 0 / 'none'
--   in stmt1-3). Plus ONE control row per statement (family '_stmt', raw_table '_cap'). Joins use the full ids.
-- ERASE families and their raw / input (card s13):
--   stmt1 repo_metrics_daily (git commits, PRs, reviews: reviews are no source of its retire rule
--   repo_user_commit_native_executor.go:241-248, kept as a safe false-STOP source), user_metrics_daily (same 3; the
--   ic_finalize synthesized keys left out, see stmt3), commit_metrics, team_metrics_daily (commits), ai_impact_metrics_daily
--   (PRs; reviews only load after PRs or incidents exist, ai_impact_native_executor.go:133: a safe false-STOP source; the
--   incident arm is stmt3 ai_impact_metrics_daily.org).
--   stmt2/5/6/7/8 (FLOOR-13902-5 stmt2, split by shape) cicd (ci_pipeline_runs finished: writer cicd/clickhouse.go:51-57, testops/status_export.go:15 "deleted", :20-21
--   "running"/"queued", :36 NotOpenRunSQL), testops pipeline / coverage / release_confidence / quality_drag /
--   pipeline_stability (started arm != 'deleted': testops_native_clickhouse.go:126-130), testops_test (the kept suite rows of
--   the loader, testops_native_clickhouse.go:140, queryapi/testopspooled/fragments.go:113-122, :165-188), deploy (deployed_at,
--   canceled excluded as the loader: deploy_native_clickhouse.go:23-28, deploymentstatus.go:58 CanceledStatuses, :85-112
--   CanceledExclusionSQL rendered here as text), repo_change_failure_daily (deployments: the change-failure loader
--   LoadWorkGraphEdgeDeployments, work_graph_edges_native_clickhouse.go:164-167, day = coalesce(deployed_at, finished_at,
--   started_at, last_synced), called repo_user_commit_native_executor.go:132; canceled is "not a deployment"
--   change_failure_native_clickhouse.go:229-239; and incidents: LoadIncidentsStarted :136, incident_native_clickhouse.go:79,
--   an org-scope raw = the org's first started_at day, is_deleted 0: a stored repo with nothing to count gets zeros,
--   repouser/changefailure.go:11-41).
--   stmt3 (org scope): incident (keys hold repo_id; the floor is org-wide = lower or equal to any per-repo mapping floor =
--   fewer STOPs; said here, acp P3); the 6 work-item tables; team_complexity; team_cognitive_load (input user_metrics_daily
--   only: the executor takes user OR team rows, team_cognitive_load_native_executor.go:88-99, so this floor can only be
--   higher = safe); compounding_risk team; ai_governance (input view ai_attribution_resolved, ai_governance_native_clickhouse.go
--   :44); work_item_measure_capability (live = newest item_count > 0 per (provider, measure, window_end); retirement rows
--   work_item_measure_capability.go:186-245); ic_landscape_rolling_30d (live = teamkeytables ICLandscapeRolling30d LiveHaving,
--   teamkeytables.go:234-245, :517-538; zeros over points not produced, ic_finalize_native_executor.go:51-63) vs
--   user_metrics_daily.live AND work_item_user_metrics_daily.live (icfinalize/loader.go:115, :167, :260); user_metrics_daily.synth
--   (synthesized repo_id = UUIDv5(1b4e28ba-2fa1-11d2-883f-b9a761bde3fb, org_id || 0x1F || author_email), icfinalize/executor.go
--   :130, :159-160; retracted :64-84, stale_team_keys.go:404-425) vs work_item_user_metrics_daily.live;
--   ai_impact_metrics_daily.org (incidents, ai_impact_native_executor.go:120-130); benchmarking (retireDay over the SIX output
--   tables when the input window holds no live key and the run is full_org, benchmarking_finalize_native_executor.go:198-230;
--   empty run :162-177 / benchmarking_empty_run_retire.go:148-183; retireDay :187-201, tables :46-62, live key :74-80; inputs
--   testops pipeline / test / coverage stored live, benchmarking/run.go:14-25 + comparisons.go:17-21 -> run.go:229-250
--   InputTables, benchmarking/clickhouse.go:372-428 LiveInputKeys).
--   stmt4 GONE: the 8 repository tables of the full-org finalize (stmt4 header).
-- No ERASE (no row here; card s13 with cites): file_metrics_daily, file_hotspot_daily, review_edges_daily,
--   compounding_risk_daily scope repo, ai_workflow_*, work_graph_*_edges, work_item_team_attributions, work_item_cycle_times
--   (retracts only items with an OPEN raw copy, work_item_cycle_retract.go:207-300), ai_policy_events (insert only,
--   ai_governance_native_clickhouse.go:435-478; in no stale-key table set).
-- Cost gate per statement (SIZING-14285-6 D1-D3 shape, acp READ-SIZING-14285-6-1 OK) x n_rep (the replica count, ruling (2)):
--   read_rows_cap = n_rep x (f x ceil(1.25 x (sum(marks x k) x 8192 + P)) + (1 + s) x (2P + 1) + 2 x PC + 1) (s = the scalar
--   subqueries that use cost_gate: 1 in stmt1-3, stmt6, stmt7 (ORG-1), 2 in the test-suite parts stmt5, stmt8, stmt9-stmt16 (ORG-1, u_part), 3 in stmt4; PC = the parts_columns rows the memory gate
--   reads); throwIf(read_rows_cap >= 20000000). pm WANT: read_rows <= read_rows_cap.
--   The factors (-9, acp read of card -31 REQ-1): n_rep = the replica count (ruling (2)); marks x 8192 = the row bound of a table's
--   active parts (a granule holds at most index_granularity = 8192 rows, chmigrate baseline head.json); + P = one row more per part
--   (its last, partial granule); k = how many times the statement reads that table (a scalar arm counts); f = 2 when the statement
--   reads a table with FINAL (a FINAL read can read a part twice, PM-RULES s5), 1 in stmt4 and in the 10 test-suite parts (there the
--   FINAL double is inside k: test_suite_results k 3 = 2 x its ONE FINAL read + 1 u_part scan); 1.25 = the margin for parts that an
--   insert or a merge adds between the gate and the read; (1 + s) x (2P + 1) = the system.parts rows of the cap scalar and of the
--   s scalars that read it; 2 x PC = the parts_columns rows of mem_in (its sumIf and count()); + 1 = the system.one row of n_rep.
-- Memory gate per statement (ruling (3)): peak <= K x U + B (U, K, B: the statement's memory line, PEAK-13902-9.md); the gate
--   throws before any data read when the bound is 1 GiB or more, or when max_threads > 16 (the CI proof ran max_threads 1 and 16).
--   K = 6 in stmt1, stmt3, stmt4, stmt6, stmt7 (runs only when U < 111848107 bytes: 6 x U + B < 1 GiB); K = 8 in stmt2 (CI T16 slope
--   5.93, lead word 2031-01-02; runs only when U < 83886080 bytes); K = 16 in the 10 test-suite parts stmt5, stmt8,
--   stmt9-stmt16 (acp read of card -31 REQ-3; each runs only when U < 41943040 bytes); B = 402653184 (384 MiB) in every statement.
--   The CI peaks at 3 sizes (+ the ADVERSE, prod-band (U >= 14 MB per part) and one-part heavy sizes for the parts) and
--   the slope per statement (each slope <= its K): PEAK-13902-9.md, EXEC-PROOF-FLOOR-13902-9.md.
-- Moved from FLOOR-13902-9 (comment only, not sent): the stmt3 and stmt4 statement comments, as -9 had them (first line re-tagged so
--   that no header line starts with the cut marker '-- stmtN ').
--   [FLOOR-13902-9 stmt3, header moved here by -10] ORG-SCOPE families (no repo key on the raw side, or a stored input).
-- Stored (org-wide first stored day in the chunk): incident_metrics_daily and work_item_user_metrics_daily newest row per
--   key not retracted; work_item_metrics_daily, estimate_coverage_metrics_daily, work_item_state_durations_daily,
--   issue_type_metrics_daily, work_item_completion_daily, team_complexity_daily, team_cognitive_load_daily,
--   compounding_risk_daily (scope 'team'), ai_governance_coverage_daily: every stored row.
-- Raw / input (org-wide first day, ALL days): operational_incidents toDate(started_at) of the NEWEST revision per (org_id, id)
--   (ORDER BY org_id, id, source_revision DESC, source_conflict_key DESC, ingest_revision DESC LIMIT 1 BY org_id, id; no FINAL:
--   the engine is ReplacingMergeTree(ingest_revision) ORDER BY (org_id, id, source_revision, source_conflict_key), so FINAL keeps
--   one row PER REVISION), THEN is_deleted 0 and started_at not NULL: the loader's order (operationalordering.go:27 RevisionOrder,
--   :34-50 RevisionCurrentRows, postFilters after the selection; incident_native_clickhouse.go:181-186);
--   work_items FINAL toDate(created_at); repo_complexity_daily day (stored by a job this card does not run);
--   user_metrics_daily / repo_metrics_daily first LIVE day (the stored inputs of team_cognitive_load / compounding team);
--   ai_attribution FINAL toDate(observed_at), superseded_by IS NULL (= the view ai_attribution_resolved).
--   work_item_measure_capability (live = newest item_count > 0 per (provider, measure, window_end); day = window_end;
--   retirement rows work_item_measure_capability.go:186-245), ic_landscape_rolling_30d (day = as_of_day; live = the newest row
--   holds a measure (teamkeytables LiveHaving); zeros over points not produced, ic_finalize_native_executor.go:51-63) vs
--   user_metrics_daily.live AND work_item_user_metrics_daily.live (first day of a key whose newest row is not retracted, row views
--   '' and 'org' only, as the loader: icfinalize/loader.go:181 rowview.OrgPredicate, rowview.go:76-84), and
--   user_metrics_daily.synth (the ic_finalize synthesized keys, :64-84) vs work_item_user_metrics_daily.live.
--   benchmarking: the six output tables (day column per table, newest retracted 0 per key) vs the 3 testops input tables.
-- Cost gate k user_metrics_daily 3 (the .live input, the .synth family, the ORG-1 scalar), work_item_user_metrics_daily 2 (the
--   family + the .live input), every other table 1, f 2, s 1. Rows = FLOOR-13902-5 stmt3 (same text below the WITH).
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row) (ai_attribution: the columns the view ai_attribution_resolved reads, every org: it ranks every org's rows);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
--   [FLOOR-13902-9 stmt4, header moved here by -10] GONE (acp READ-CARD-13902-12-1 s3 (3): the full-org finalize, stale_team_keys_run.go:83-93, :290-333).
-- A run of the whole organization (daily-start with no --repo-id: full_org, daily/postgres.go:308-314) ends with
--   retractStaleTeamKeysOutsideRun (stale_team_keys.go:672-760) for the 8 OrganizationRunStaleKeyTables: a LIVE key of the day
--   (teamkeytables LiveHaving: newest row retracted 0 for user + testops x5, a measure != 0 / a nullable measure NOT NULL for
--   team and ai_impact; teamkeytables.go:517-538, the table specs :180-210, :291-345) whose repository (ScopeTuple = the
--   repo_id text, :596-606) is in no partition of the run AND not in the org's repositories (present = ClickHouseRepositoryDiscoverer
--   .RepositoryIDs: every repos id of the org, any version, + the nil id when a work item has no repository; daily/clickhouse.go
--   :85-125, :226-240) gets a row of zeros. Synthesized user keys are skipped (stale_team_keys.go:714-718). Raw rows of a gone
--   repository do not save its keys. For a full-org run partitions = the same discovery (stale_team_keys_run.go:301-307), so a
--   key is ERASED when its repo_id is not in held_repos. A snapshot-stamped table defers a gone key that is newer than the run's
--   snapshot (stale_team_keys.go:723-728); this statement counts it as gone too = more STOPs, the safe side (acp ruled it).
-- repo_id '' (legacy team_metrics_daily rows written before migration 080, wellbeing_native_clickhouse.go:276-284): '' is in
--   no partition and no repos id, so the rule zeroes such a live key too: counted as empty_repo_keys (lib: STOP, acp reads).
-- Rows: one per table (8, always), family gone:<table>, raw_table repos, scope org, raw_first_day 1970-01-01 (no day floor),
--   stored_first_day = first day of a live key in [FROM, TO] (the chunk FROM day when none), stored_days = live keys in [FROM, TO] (the
--   data control: their sum WANT > 0), gone_keys (WANT 0), gone_repos, gone_first_day, empty_repo_keys (WANT 0).
-- Cost gate k repos 2 (held_repos + ORG-1), every other table 1, f 1 (no FINAL), s 3 (ORG-1, held_repos, the nil-id check).
--   Rows = FLOOR-13902-5 stmt4 (same text below the WITH).
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
-- Q0 HEAD (acp ruling (4); run ONCE, as the first call of the -29 Q-f1, before stmt1; never per chunk, never in P2F). Read-only,
--   numbers only (no query / formatted_query / exception text selected): per replica (hostName()) and log_comment, the queries that
--   ended in [2031-01-02 03:04:00, 2031-01-02 03:07:00] UTC with exception_code 241 or an OvercommitTracker exception. WANT 1 row,
--   n = 1 (the FLOOR-13902-5 stmt2 STOP). More rows or n > 1 = a RECORD line + an acp read before any next statement.
-- Cost gate: ql_rows = the query_log rows of every replica in the active parts that hold 2031-01-02 (clusterAllReplicas('default',
--   system.parts)); throwIf(ql_rows >= 9000000). Work: the scan reads at most ql_rows + the parts rows: 2 x 9,000,000 + 2P + 1 < 20 M.
--   Memory: group keys = replicas x log_comments, count() state.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT sum(rows) FROM clusterAllReplicas('default', system.parts) WHERE active AND database = 'system' AND table = 'query_log'
      AND min_date <= toDate('2031-01-02') AND max_date >= toDate('2031-01-02')) AS ql_rows,
  (SELECT throwIf(ql_rows >= 9000000, 'STOP-COST-GATE')) AS cost_gate
SELECT hostName() AS host, log_comment, count() AS n, n_rep AS replicas, ql_rows AS read_rows_cap
FROM clusterAllReplicas('default', system.query_log)
WHERE event_date = toDate('2031-01-02') AND event_time >= toDateTime('2031-01-02 03:04:00', 'UTC')
  AND event_time <= toDateTime('2031-01-02 03:07:00', 'UTC') AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing')
  AND (exception_code = 241 OR position(exception, 'OvercommitTracker') > 0) AND cost_gate = 0
GROUP BY host, log_comment
ORDER BY host, log_comment;

-- stmt1 GIT families, PART 1 of 4 of FLOOR-13902-10 stmt1 (split by hash: stmt1, stmt20, stmt21, stmt22; part p = 0; each part
--   reads 1/4 of every table; FLOOR-13902-11 header "Split of stmt1 / stmt2 / stmt6"). Stored arms: the days with
--   cityHash64(day) % 4 = 0 (a stored key is whole in one part). Raw arms: the rows with git_commits cityHash64(hash), git_pull_requests cityHash64(number), git_pull_request_reviews cityHash64(submitted_at) % 4 = 0
--   (the FINAL key holds that column: every version of a key is in one part). The text below the WITH = FLOOR-13902-10 stmt1
--   with these part filters, the stmt literal 1, and FULL OUTER JOIN (was LEFT JOIN): a raw scope with no stored row of its raw
--   table in this part = one row family '_raw' (stored_first_day 'none', stored_days 0). l13902-lib.sh merges the 4 parts.
-- Cost gate: k ai_impact_metrics_daily 2, commit_metrics 2, git_commits 2, git_pull_request_reviews 2, git_pull_requests 2, repo_metrics_daily 3, team_metrics_daily 2, user_metrics_daily 2 (FLOOR-13902-10 k + 1: the u_part scan); f 2; s 9 (ORG-1 + 8 scans); no parts_columns read.
-- Memory gate: U = u_part = sum(byteSize(the named columns)) of the org's rows this part reads, every version, no FINAL (stored:
--   [FROM, TO] and the day hash; raw: the key hash) = the FLOOR-13902-9 stmt5 u_part rule; throwIf(9 x U + 402653184 >= 1 GiB OR (-14: K 9, was 6)
--   max_threads > 16, 'STOP-MEM-GATE'), after the cost gate.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ai_impact_metrics_daily', 2, table = 'commit_metrics', 2, table = 'git_commits', 2, table = 'git_pull_request_reviews', 2, table = 'git_pull_requests', 2, table = 'repo_metrics_daily', 3, table = 'team_metrics_daily', 2, table = 'user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  ((SELECT sum(byteSize(org_id, team_id, repo_id, work_type, attribution_bucket, day, computed_at, prs_total, prs_merged, ai_assisted_prs, agent_created_prs, human_prs, unknown_prs, agent_created_pr_count, rework_prs, followup_commits_count, revert_prs, incidents_count, test_gap_prs, leverage_prs_component, ai_assisted_pr_ratio, cycle_time_avg_hours, baseline_cycle_time_avg_hours, ai_cycle_time_delta_hours, reviews_per_pr, baseline_reviews_per_pr, ai_review_amplification, changes_requested_per_pr, rework_drag_rate, revert_rate, incident_drag_rate, test_gap_rate, leverage_cycle_time_component, leverage_review_component, leverage_rework_component, leverage_test_component, leverage_incident_component)) FROM ai_impact_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day)) FROM commit_metrics
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, hash, last_synced, committer_when)) FROM git_commits
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, submitted_at)) FROM git_pull_request_reviews
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, number, last_synced, created_at)) FROM git_pull_requests
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM repo_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, team_id, repo_id, day, computed_at, commits_count, after_hours_commits_count, weekend_commits_count, after_hours_commit_ratio, weekend_commit_ratio)) FROM team_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, author_email, day, retracted, computed_at)) FROM user_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND cost_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (9 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(1) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'repo_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'user_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND NOT k.synth GROUP BY k.repo_id
    UNION ALL
    SELECT 'commit_metrics' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 GROUP BY repo_id
    UNION ALL
    SELECT 'team_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 AND repo_id != '' GROUP BY repo_id
    UNION ALL
    SELECT 'ai_impact_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 0 GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'repo_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'user_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'commit_metrics', ['git_commits'],
                     st.s_family = 'team_metrics_daily', ['git_commits'],
                     st.s_family = 'ai_impact_metrics_daily', ['git_pull_requests', 'git_pull_request_reviews'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'git_commits' AS r_raw, toString(repo_id) AS r_scope, min(toDate(committer_when)) AS f, toUInt8(1) AS present
    FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 0 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_requests' AS r_raw, toString(repo_id) AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM git_pull_requests FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 0 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_request_reviews' AS r_raw, toString(repo_id) AS r_scope, min(toDate(submitted_at)) AS f, toUInt8(1) AS present
    FROM git_pull_request_reviews WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 0 GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(1) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt2 CI PIPELINE families, PART 1 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 0; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S2}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S2}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt2 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S2}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(2) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S2}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S2}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S2}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(2) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt3 ORG-SCOPE families, PART 1 of 3 of FLOOR-13902-9 stmt3 (split by family: stmt3, stmt17, stmt18; each <= 14,000 sent
--   chars). The -9 stmt3 comment (families, raw / input rules, cites) is in the file header, block "FLOOR-13902-9 stmt3". This part:
--   work_item_metrics_daily, work_item_user_metrics_daily, estimate_coverage_metrics_daily, work_item_state_durations_daily,
--   issue_type_metrics_daily, work_item_completion_daily, team_cognitive_load_daily, work_item_measure_capability,
--   ic_landscape_rolling_30d, user_metrics_daily.synth; raw / input: work_items, work_item_user_metrics_daily.live,
--   user_metrics_daily.live.
-- Cost gate k user_metrics_daily 3, work_item_user_metrics_daily 2, every other table 1, f 2, s 1 (the -9 stmt3 factors over the tables this part reads). Memory gate K 6, B 402653184,
--   U = the columns of the tables this part reads (-9 stmt3 rule). Rows = the -9 stmt3 rows of these families (same text below the WITH).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('estimate_coverage_metrics_daily', 'org_id'), ('estimate_coverage_metrics_daily', 'day'), ('ic_landscape_rolling_30d', 'org_id'), ('ic_landscape_rolling_30d', 'repo_id'), ('ic_landscape_rolling_30d', 'team_id'), ('ic_landscape_rolling_30d', 'map_name'), ('ic_landscape_rolling_30d', 'identity_id'), ('ic_landscape_rolling_30d', 'as_of_day'), ('ic_landscape_rolling_30d', 'computed_at'), ('ic_landscape_rolling_30d', 'x_raw'), ('ic_landscape_rolling_30d', 'y_raw'), ('ic_landscape_rolling_30d', 'x_norm'), ('ic_landscape_rolling_30d', 'y_norm'), ('ic_landscape_rolling_30d', 'churn_loc_30d'), ('ic_landscape_rolling_30d', 'delivery_units_30d'), ('ic_landscape_rolling_30d', 'wip_max_30d'), ('ic_landscape_rolling_30d', 'cycle_p50_30d_hours'), ('issue_type_metrics_daily', 'org_id'), ('issue_type_metrics_daily', 'day'), ('team_cognitive_load_daily', 'org_id'), ('team_cognitive_load_daily', 'day'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_item_completion_daily', 'org_id'), ('work_item_completion_daily', 'day'), ('work_item_measure_capability', 'org_id'), ('work_item_measure_capability', 'provider'), ('work_item_measure_capability', 'measure'), ('work_item_measure_capability', 'window_end'), ('work_item_measure_capability', 'item_count'), ('work_item_measure_capability', 'computed_at'), ('work_item_metrics_daily', 'org_id'), ('work_item_metrics_daily', 'day'), ('work_item_state_durations_daily', 'org_id'), ('work_item_state_durations_daily', 'day'), ('work_item_user_metrics_daily', 'org_id'), ('work_item_user_metrics_daily', 'provider'), ('work_item_user_metrics_daily', 'work_scope_id'), ('work_item_user_metrics_daily', 'user_identity'), ('work_item_user_metrics_daily', 'day'), ('work_item_user_metrics_daily', 'row_view'), ('work_item_user_metrics_daily', 'retracted'), ('work_item_user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'issue_type_metrics_daily', 'team_cognitive_load_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'user_metrics_daily', 3, table = 'work_item_user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'issue_type_metrics_daily', 'team_cognitive_load_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(3) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'work_item_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_user_metrics_daily' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT provider, work_scope_id, user_identity, day, row_view, argMax(retracted, computed_at) AS rt FROM work_item_user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY provider, work_scope_id, user_identity, day, row_view) AS k
    WHERE k.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'estimate_coverage_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM estimate_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_state_durations_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_state_durations_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'issue_type_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM issue_type_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_completion_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_completion_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'team_cognitive_load_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_cognitive_load_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_measure_capability' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT provider, measure, window_end AS day, argMax(item_count, computed_at) AS ic FROM work_item_measure_capability
          WHERE startsWith(org_id, 'f0f0f0f0') AND window_end >= toDate('{{FROM}}') AND window_end <= toDate('{{TO}}')
          GROUP BY provider, measure, window_end) AS k
    WHERE k.ic > 0 HAVING count() > 0
    UNION ALL
    SELECT 'ic_landscape_rolling_30d' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT as_of_day AS day FROM ic_landscape_rolling_30d
          WHERE startsWith(org_id, 'f0f0f0f0') AND as_of_day >= toDate('{{FROM}}') AND as_of_day <= toDate('{{TO}}')
          GROUP BY repo_id, team_id, map_name, identity_id, as_of_day
          HAVING argMax(x_raw, computed_at) != 0 OR argMax(y_raw, computed_at) != 0 OR argMax(x_norm, computed_at) != 0 OR argMax(y_norm, computed_at) != 0 OR argMax(churn_loc_30d, computed_at) != 0 OR argMax(delivery_units_30d, computed_at) != 0 OR argMax(wip_max_30d, computed_at) != 0 OR isNotNull(tupleElement(argMax(tuple(cycle_p50_30d_hours), computed_at), 1))) AS k
    HAVING count() > 0
    UNION ALL
    SELECT 'user_metrics_daily.synth' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND k.synth HAVING count() > 0
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'work_item_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_user_metrics_daily', ['work_items'],
                     st.s_family = 'estimate_coverage_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_state_durations_daily', ['work_items'],
                     st.s_family = 'issue_type_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_completion_daily', ['work_items'],
                     st.s_family = 'team_cognitive_load_daily', ['user_metrics_daily.live'],
                     st.s_family = 'work_item_measure_capability', ['work_items'],
                     st.s_family = 'ic_landscape_rolling_30d', ['user_metrics_daily.live', 'work_item_user_metrics_daily.live'],
                     st.s_family = 'user_metrics_daily.synth', ['work_item_user_metrics_daily.live'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'work_items' AS r_raw, 'org' AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM work_items FINAL WHERE startsWith(org_id, 'f0f0f0f0') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_user_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(w.day) AS f, toUInt8(1) AS present
    FROM (SELECT provider, work_scope_id, user_identity, day, row_view, argMax(retracted, computed_at) AS rt FROM work_item_user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND row_view IN ('', 'org') GROUP BY provider, work_scope_id, user_identity, day, row_view) AS w
    WHERE w.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'user_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(u.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt FROM user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, author_email, day) AS u WHERE u.rt = 0 HAVING count() > 0
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(3) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt4 GONE, PART 1 of 2 of FLOOR-13902-9 stmt4 (split by table: stmt4, stmt19; each <= 14,000 sent chars). The -9 stmt4
--   comment (rule, cites, rows) is in the file header, block "FLOOR-13902-9 stmt4". This part: gone:ai_impact_metrics_daily, gone:team_metrics_daily
--   (2 rows, always; with the other part = the 8 rows of -9 stmt4). Cost gate k repos 2, every other table 1, f 1, s 3 (held_repos,
--   the nil-id check and ORG-1 in each part). Memory gate K 6, B 402653184. Rows = the -9 stmt4 rows of these tables (same text below the WITH).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('repos', 'org_id'), ('repos', 'id'), ('team_metrics_daily', 'org_id'), ('team_metrics_daily', 'team_id'), ('team_metrics_daily', 'repo_id'), ('team_metrics_daily', 'day'), ('team_metrics_daily', 'computed_at'), ('team_metrics_daily', 'commits_count'), ('team_metrics_daily', 'after_hours_commits_count'), ('team_metrics_daily', 'weekend_commits_count'), ('team_metrics_daily', 'after_hours_commit_ratio'), ('team_metrics_daily', 'weekend_commit_ratio'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'work_items')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'repos', 2, 1)) * 8192 + count()) + 3, 4) + 4 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'work_items')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT arrayConcat(groupUniqArray(toString(id)),
     if((SELECT count() FROM work_items WHERE startsWith(org_id, 'f0f0f0f0') AND repo_id = toUUID('00000000-0000-0000-0000-000000000000') AND cost_gate = 0 AND mem_gate = 0) > 0, ['00000000-0000-0000-0000-000000000000'], []))
   FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS held_repos
SELECT o.stmt AS stmt, o.family AS family, if(o.family = '_stmt', '_cap', 'repos') AS raw_table, 'org' AS scope_id,
  if(o.family = '_stmt', 'none', '1970-01-01') AS raw_first_day,
  if(o.live_keys > 0, toString(o.live_first), '{{FROM}}') AS stored_first_day, toUInt64(o.live_keys) AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows, toUInt64(0) AS scopes_full, toUInt64(0) AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(o.gone_keys) AS gone_keys, toUInt64(o.gone_repos) AS gone_repos,
  if(o.gone_keys > 0, toString(o.gone_first), 'none') AS gone_first_day, toUInt64(o.empty_keys) AS empty_repo_keys
FROM (
  SELECT toUInt8(4) AS stmt, a.family AS family, a.live_keys AS live_keys, a.gone_keys AS gone_keys, a.gone_repos AS gone_repos,
    a.gone_first AS gone_first, a.live_first AS live_first, a.empty_keys AS empty_keys
  FROM (
    SELECT 'gone:ai_impact_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM ai_impact_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY team_id, repo_id, work_type, attribution_bucket, day
                HAVING argMax(prs_total, computed_at) != 0 OR argMax(prs_merged, computed_at) != 0 OR argMax(ai_assisted_prs, computed_at) != 0 OR argMax(agent_created_prs, computed_at) != 0 OR argMax(human_prs, computed_at) != 0 OR argMax(unknown_prs, computed_at) != 0 OR argMax(agent_created_pr_count, computed_at) != 0 OR argMax(rework_prs, computed_at) != 0 OR argMax(followup_commits_count, computed_at) != 0 OR argMax(revert_prs, computed_at) != 0 OR argMax(incidents_count, computed_at) != 0 OR argMax(test_gap_prs, computed_at) != 0 OR argMax(leverage_prs_component, computed_at) != 0 OR isNotNull(tupleElement(argMax(tuple(ai_assisted_pr_ratio), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(cycle_time_avg_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(baseline_cycle_time_avg_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(ai_cycle_time_delta_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(reviews_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(baseline_reviews_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(ai_review_amplification), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(changes_requested_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(rework_drag_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(revert_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(incident_drag_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(test_gap_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_cycle_time_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_review_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_rework_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_test_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_incident_component), computed_at), 1))) AS k) AS g
    UNION ALL
    SELECT 'gone:team_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM team_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY team_id, repo_id, day
                HAVING argMax(commits_count, computed_at) != 0 OR argMax(after_hours_commits_count, computed_at) != 0 OR argMax(weekend_commits_count, computed_at) != 0 OR argMax(after_hours_commit_ratio, computed_at) != 0 OR argMax(weekend_commit_ratio, computed_at) != 0) AS k) AS g
  ) AS a
  UNION ALL
  SELECT toUInt8(4) AS stmt, '_stmt' AS family, toUInt64(0) AS live_keys, toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos,
    toDate('1970-01-01') AS gone_first, toDate('1970-01-01') AS live_first, toUInt64(0) AS empty_keys
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt5 TESTOPS TEST family, RUN PART 0 of 20 (F1 key range, part p = 0 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S5}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S5}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(5) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S5}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(5) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt6 TESTOPS COVERAGE family, PART 1 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 0; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S6}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S6}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt6 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S6}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S6}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S6}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(6) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S6}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S6}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S6}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S6}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(6) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt7 DEPLOY families (scope = repo): FLOOR-13902-5 stmt2 split by shape (acp ruling (2)), this part = deploy_metrics_daily
--   (deployments.deployed) and repo_change_failure_daily (deployments.any + operational_incidents, the org-scope raw: the join
--   takes 'org' for it, the out keeps the repo cut). deployments FINAL GROUP BY repo_id; operational_incidents newest revision
--   per (org_id, id) (ORDER BY .. LIMIT 1 BY: a sort of the org's incident rows).
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text per family). Raw: the FLOOR-13902-5 stmt2 arm text.
-- Cost gate k deployments 2, deploy_metrics_daily 2 (+ ORG-1), every other table 1; f 2; s 1.
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('deploy_metrics_daily', 'org_id'), ('deploy_metrics_daily', 'repo_id'), ('deploy_metrics_daily', 'day'), ('deploy_metrics_daily', 'retracted'), ('deploy_metrics_daily', 'computed_at'), ('deployments', 'org_id'), ('deployments', 'repo_id'), ('deployments', 'deployment_id'), ('deployments', 'last_synced'), ('deployments', 'status'), ('deployments', 'deployed_at'), ('deployments', 'finished_at'), ('deployments', 'started_at'), ('operational_incidents', 'org_id'), ('operational_incidents', 'id'), ('operational_incidents', 'source_revision'), ('operational_incidents', 'source_conflict_key'), ('operational_incidents', 'ingest_revision'), ('operational_incidents', 'is_deleted'), ('operational_incidents', 'started_at'), ('repo_change_failure_daily', 'org_id'), ('repo_change_failure_daily', 'repo_id'), ('repo_change_failure_daily', 'day')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('deploy_metrics_daily', 'deployments', 'operational_incidents', 'repo_change_failure_daily')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'deploy_metrics_daily', 2, table = 'deployments', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('deploy_metrics_daily', 'deployments', 'operational_incidents', 'repo_change_failure_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM deploy_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(7) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw,
      if(raw_name = 'operational_incidents', 'org', st.s_scope) AS p_rscope
    FROM (
    SELECT 'deploy_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM deploy_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'repo_change_failure_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM repo_change_failure_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'deploy_metrics_daily', ['deployments.deployed'],
                     st.s_family = 'repo_change_failure_daily', ['deployments.any', 'operational_incidents'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'deployments.deployed' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(deployed_at))) AS f, toUInt8(1) AS present
    FROM deployments FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND deployed_at IS NOT NULL
      AND lowerUTF8(replaceRegexpAll(coalesce(status, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x20|\xC2\x85|\xC2\xA0|\xE1\x9A\x80|\xE2\x80\x80|\xE2\x80\x81|\xE2\x80\x82|\xE2\x80\x83|\xE2\x80\x84|\xE2\x80\x85|\xE2\x80\x86|\xE2\x80\x87|\xE2\x80\x88|\xE2\x80\x89|\xE2\x80\x8A|\xE2\x80\xA8|\xE2\x80\xA9|\xE2\x80\xAF|\xE2\x81\x9F|\xE3\x80\x80)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x20|\xC2\x85|\xC2\xA0|\xE1\x9A\x80|\xE2\x80\x80|\xE2\x80\x81|\xE2\x80\x82|\xE2\x80\x83|\xE2\x80\x84|\xE2\x80\x85|\xE2\x80\x86|\xE2\x80\x87|\xE2\x80\x88|\xE2\x80\x89|\xE2\x80\x8A|\xE2\x80\xA8|\xE2\x80\xA9|\xE2\x80\xAF|\xE2\x81\x9F|\xE3\x80\x80)+$', '')) NOT IN ('canceled', 'cancelled')
    GROUP BY repo_id
    UNION ALL
    SELECT 'deployments.any' AS r_raw, toString(repo_id) AS r_scope, min(toDate(coalesce(deployed_at, finished_at, started_at, last_synced))) AS f, toUInt8(1) AS present
    FROM deployments FINAL WHERE startsWith(org_id, 'f0f0f0f0')
      AND lowerUTF8(replaceRegexpAll(coalesce(status, ''), '^(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x20|\xC2\x85|\xC2\xA0|\xE1\x9A\x80|\xE2\x80\x80|\xE2\x80\x81|\xE2\x80\x82|\xE2\x80\x83|\xE2\x80\x84|\xE2\x80\x85|\xE2\x80\x86|\xE2\x80\x87|\xE2\x80\x88|\xE2\x80\x89|\xE2\x80\x8A|\xE2\x80\xA8|\xE2\x80\xA9|\xE2\x80\xAF|\xE2\x81\x9F|\xE3\x80\x80)+|(?:\\x09|\\x0a|\\x0b|\\x0c|\\x0d|\\x20|\xC2\x85|\xC2\xA0|\xE1\x9A\x80|\xE2\x80\x80|\xE2\x80\x81|\xE2\x80\x82|\xE2\x80\x83|\xE2\x80\x84|\xE2\x80\x85|\xE2\x80\x86|\xE2\x80\x87|\xE2\x80\x88|\xE2\x80\x89|\xE2\x80\x8A|\xE2\x80\xA8|\xE2\x80\xA9|\xE2\x80\xAF|\xE2\x81\x9F|\xE3\x80\x80)+$', '')) NOT IN ('canceled', 'cancelled')
    GROUP BY repo_id
    UNION ALL
    SELECT 'operational_incidents' AS r_raw, 'org' AS r_scope, min(toDate(assumeNotNull(oi.started_at))) AS f, toUInt8(1) AS present
    FROM (SELECT org_id, id, is_deleted, started_at FROM operational_incidents WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0
          ORDER BY org_id, id, source_revision DESC, source_conflict_key DESC, ingest_revision DESC LIMIT 1 BY org_id, id) AS oi
    WHERE oi.is_deleted = 0 AND oi.started_at IS NOT NULL HAVING count() > 0
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_rscope
  UNION ALL
  SELECT toUInt8(7) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt8 TESTOPS TEST family, RUN PART 1 of 20 (F1 key range, part p = 1 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S8}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S8}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(8) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S8}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(8) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt9 TESTOPS TEST family, RUN PART 2 of 20 (F1 key range, part p = 2 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S9}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S9}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(9) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S9}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(9) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt10 TESTOPS TEST family, RUN PART 3 of 20 (F1 key range, part p = 3 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S10}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S10}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(10) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S10}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(10) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt11 TESTOPS TEST family, RUN PART 4 of 20 (F1 key range, part p = 4 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S11}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S11}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(11) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S11}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(11) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt12 TESTOPS TEST family, RUN PART 5 of 20 (F1 key range, part p = 5 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S12}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S12}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(12) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S12}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(12) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt13 TESTOPS TEST family, RUN PART 6 of 20 (F1 key range, part p = 6 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S13}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S13}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(13) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S13}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(13) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt14 TESTOPS TEST family, RUN PART 7 of 20 (F1 key range, part p = 7 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S14}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S14}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(14) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S14}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(14) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt15 TESTOPS TEST family, RUN PART 8 of 20 (F1 key range, part p = 8 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S15}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S15}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(15) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S15}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(15) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt16 TESTOPS TEST family, RUN PART 9 of 20 (F1 key range, part p = 9 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S16}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S16}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(16) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S16}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(16) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt17 ORG-SCOPE families, PART 2 of 3 of FLOOR-13902-9 stmt3 (split by family: stmt3, stmt17, stmt18; each <= 14,000 sent
--   chars). The -9 stmt3 comment (families, raw / input rules, cites) is in the file header, block "FLOOR-13902-9 stmt3". This part:
--   incident_metrics_daily, team_complexity_daily, compounding_risk_daily.team, ai_governance_coverage_daily, ai_impact_metrics_daily.org;
--   raw / input: operational_incidents, repo_complexity_daily, repo_metrics_daily.live, ai_attribution.
-- Cost gate k every table 1, f 2, s 1 (the -9 stmt3 factors over the tables this part reads). Memory gate K 6, B 402653184,
--   U = the columns of the tables this part reads (-9 stmt3 rule). Rows = the -9 stmt3 rows of these families (same text below the WITH).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_attribution', 'org_id'), ('ai_attribution', 'provider'), ('ai_attribution', 'subject_type'), ('ai_attribution', 'repo_id'), ('ai_attribution', 'subject_id'), ('ai_attribution', 'source'), ('ai_attribution', 'computed_at'), ('ai_attribution', 'confidence'), ('ai_attribution', 'superseded_by'), ('ai_attribution', 'observed_at'), ('ai_governance_coverage_daily', 'org_id'), ('ai_governance_coverage_daily', 'day'), ('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('compounding_risk_daily', 'org_id'), ('compounding_risk_daily', 'scope'), ('compounding_risk_daily', 'day'), ('incident_metrics_daily', 'org_id'), ('incident_metrics_daily', 'repo_id'), ('incident_metrics_daily', 'day'), ('incident_metrics_daily', 'retracted'), ('incident_metrics_daily', 'computed_at'), ('operational_incidents', 'org_id'), ('operational_incidents', 'id'), ('operational_incidents', 'source_revision'), ('operational_incidents', 'source_conflict_key'), ('operational_incidents', 'ingest_revision'), ('operational_incidents', 'is_deleted'), ('operational_incidents', 'started_at'), ('repo_complexity_daily', 'org_id'), ('repo_complexity_daily', 'day'), ('repo_metrics_daily', 'org_id'), ('repo_metrics_daily', 'repo_id'), ('repo_metrics_daily', 'day'), ('repo_metrics_daily', 'retracted'), ('repo_metrics_daily', 'computed_at'), ('team_complexity_daily', 'org_id'), ('team_complexity_daily', 'day'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'incident_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_complexity_daily', 'user_metrics_daily')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'incident_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_complexity_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(17) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'incident_metrics_daily' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM incident_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'team_complexity_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_complexity_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'compounding_risk_daily.team' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM compounding_risk_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND scope = 'team' HAVING count() > 0
    UNION ALL
    SELECT 'ai_governance_coverage_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_governance_coverage_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'ai_impact_metrics_daily.org' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'incident_metrics_daily', ['operational_incidents'],
                     st.s_family = 'team_complexity_daily', ['repo_complexity_daily'],
                     st.s_family = 'compounding_risk_daily.team', ['repo_metrics_daily.live'],
                     st.s_family = 'ai_governance_coverage_daily', ['ai_attribution'],
                     st.s_family = 'ai_impact_metrics_daily.org', ['operational_incidents'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'operational_incidents' AS r_raw, 'org' AS r_scope, min(toDate(assumeNotNull(oi.started_at))) AS f, toUInt8(1) AS present
    FROM (SELECT org_id, id, is_deleted, started_at FROM operational_incidents WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0
          ORDER BY org_id, id, source_revision DESC, source_conflict_key DESC, ingest_revision DESC LIMIT 1 BY org_id, id) AS oi
    WHERE oi.is_deleted = 0 AND oi.started_at IS NOT NULL HAVING count() > 0
    UNION ALL
    SELECT 'repo_complexity_daily' AS r_raw, 'org' AS r_scope, min(day) AS f, toUInt8(1) AS present
    FROM repo_complexity_daily WHERE startsWith(org_id, 'f0f0f0f0') HAVING count() > 0
    UNION ALL
    SELECT 'repo_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(m.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day) AS m WHERE m.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'ai_attribution' AS r_raw, 'org' AS r_scope, min(toDate(observed_at)) AS f, toUInt8(1) AS present
    FROM ai_attribution_resolved WHERE startsWith(toString(org_id), 'f0f0f0f0') HAVING count() > 0
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(17) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt18 ORG-SCOPE families, PART 3 of 3 of FLOOR-13902-9 stmt3 (split by family: stmt3, stmt17, stmt18; each <= 14,000 sent
--   chars). The -9 stmt3 comment (families, raw / input rules, cites) is in the file header, block "FLOOR-13902-9 stmt3". This part:
--   benchmarking; raw / input: benchmarking.inputs.
-- Cost gate k every table 1, f 2, s 1 (the -9 stmt3 factors over the tables this part reads). Memory gate K 6, B 402653184,
--   U = the columns of the tables this part reads (-9 stmt3 rule). Rows = the -9 stmt3 rows of these families (same text below the WITH).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_benchmark_insights', 'org_id'), ('testops_benchmark_insights', 'insight_id'), ('testops_benchmark_insights', 'period_end'), ('testops_benchmark_insights', 'retracted'), ('testops_benchmark_insights', 'computed_at'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_maturity_bands', 'org_id'), ('testops_maturity_bands', 'metric_name'), ('testops_maturity_bands', 'scope_type'), ('testops_maturity_bands', 'scope_key'), ('testops_maturity_bands', 'period_end'), ('testops_maturity_bands', 'retracted'), ('testops_maturity_bands', 'computed_at'), ('testops_metric_anomalies', 'org_id'), ('testops_metric_anomalies', 'metric_name'), ('testops_metric_anomalies', 'scope_type'), ('testops_metric_anomalies', 'scope_key'), ('testops_metric_anomalies', 'anomaly_type'), ('testops_metric_anomalies', 'day'), ('testops_metric_anomalies', 'retracted'), ('testops_metric_anomalies', 'computed_at'), ('testops_metric_baselines', 'org_id'), ('testops_metric_baselines', 'metric_name'), ('testops_metric_baselines', 'scope_type'), ('testops_metric_baselines', 'scope_key'), ('testops_metric_baselines', 'rolling_window_days'), ('testops_metric_baselines', 'period_end'), ('testops_metric_baselines', 'retracted'), ('testops_metric_baselines', 'computed_at'), ('testops_metric_correlations', 'org_id'), ('testops_metric_correlations', 'metric_name'), ('testops_metric_correlations', 'paired_metric_name'), ('testops_metric_correlations', 'scope_type'), ('testops_metric_correlations', 'scope_key'), ('testops_metric_correlations', 'period_end'), ('testops_metric_correlations', 'retracted'), ('testops_metric_correlations', 'computed_at'), ('testops_period_comparisons', 'org_id'), ('testops_period_comparisons', 'metric_name'), ('testops_period_comparisons', 'scope_type'), ('testops_period_comparisons', 'scope_key'), ('testops_period_comparisons', 'comparison_period_end'), ('testops_period_comparisons', 'current_period_end'), ('testops_period_comparisons', 'retracted'), ('testops_period_comparisons', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(18) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'benchmarking' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_baselines
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, rolling_window_days, period_end
          UNION ALL
          SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_maturity_bands
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, period_end
          UNION ALL
          SELECT day AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_anomalies
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, anomaly_type, day
          UNION ALL
          SELECT current_period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_period_comparisons
          WHERE startsWith(org_id, 'f0f0f0f0') AND current_period_end >= toDate('{{FROM}}') AND current_period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, comparison_period_end, current_period_end
          UNION ALL
          SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_correlations
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, paired_metric_name, scope_type, scope_key, period_end
          UNION ALL
          SELECT assumeNotNull(period_end) AS day, argMax(retracted, computed_at) AS rt FROM testops_benchmark_insights
          WHERE startsWith(org_id, 'f0f0f0f0') AND assumeNotNull(period_end) >= toDate('{{FROM}}') AND assumeNotNull(period_end) <= toDate('{{TO}}') GROUP BY insight_id, period_end) AS k
    WHERE k.rt = 0 HAVING count() > 0
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'benchmarking', ['benchmarking.inputs'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'benchmarking.inputs' AS r_raw, 'org' AS r_scope, min(b.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day
          UNION ALL
          SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day
          UNION ALL
          SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day) AS b
    WHERE b.rt = 0 HAVING count() > 0
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(18) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt19 GONE, PART 2 of 2 of FLOOR-13902-9 stmt4 (split by table: stmt4, stmt19; each <= 14,000 sent chars). The -9 stmt4
--   comment (rule, cites, rows) is in the file header, block "FLOOR-13902-9 stmt4". This part: gone:testops_coverage_metrics_daily, gone:testops_pipeline_stability, gone:testops_quality_drag, gone:testops_release_confidence, gone:testops_test_metrics_daily, gone:user_metrics_daily
--   (6 rows, always; with the other part = the 8 rows of -9 stmt4). Cost gate k repos 2, every other table 1, f 1, s 3 (held_repos,
--   the nil-id check and ORG-1 in each part). Memory gate K 6, B 402653184. Rows = the -9 stmt4 rows of these tables (same text below the WITH).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('repos', 'org_id'), ('repos', 'id'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('repos', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'repos', 2, 1)) * 8192 + count()) + 3, 4) + 4 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('repos', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT arrayConcat(groupUniqArray(toString(id)),
     if((SELECT count() FROM work_items WHERE startsWith(org_id, 'f0f0f0f0') AND repo_id = toUUID('00000000-0000-0000-0000-000000000000') AND cost_gate = 0 AND mem_gate = 0) > 0, ['00000000-0000-0000-0000-000000000000'], []))
   FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS held_repos
SELECT o.stmt AS stmt, o.family AS family, if(o.family = '_stmt', '_cap', 'repos') AS raw_table, 'org' AS scope_id,
  if(o.family = '_stmt', 'none', '1970-01-01') AS raw_first_day,
  if(o.live_keys > 0, toString(o.live_first), '{{FROM}}') AS stored_first_day, toUInt64(o.live_keys) AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows, toUInt64(0) AS scopes_full, toUInt64(0) AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(o.gone_keys) AS gone_keys, toUInt64(o.gone_repos) AS gone_repos,
  if(o.gone_keys > 0, toString(o.gone_first), 'none') AS gone_first_day, toUInt64(o.empty_keys) AS empty_repo_keys
FROM (
  SELECT toUInt8(19) AS stmt, a.family AS family, a.live_keys AS live_keys, a.gone_keys AS gone_keys, a.gone_repos AS gone_repos,
    a.gone_first AS gone_first, a.live_first AS live_first, a.empty_keys AS empty_keys
  FROM (
    SELECT 'gone:testops_coverage_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_coverage_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_pipeline_stability' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_pipeline_stability
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_quality_drag' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_quality_drag
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_release_confidence' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_release_confidence
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_test_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_test_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:user_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(k.repo_id) AS repo, k.day AS day
              FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
                      toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
                        substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
                    FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                            SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                          FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id, author_email, day) AS u) AS k
                WHERE k.rt = 0 AND NOT k.synth) AS k) AS g
  ) AS a
  UNION ALL
  SELECT toUInt8(19) AS stmt, '_stmt' AS family, toUInt64(0) AS live_keys, toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos,
    toDate('1970-01-01') AS gone_first, toDate('1970-01-01') AS live_first, toUInt64(0) AS empty_keys
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt20 GIT families, PART 2 of 4 of FLOOR-13902-10 stmt1 (split by hash: stmt1, stmt20, stmt21, stmt22; part p = 1; each part
--   reads 1/4 of every table; FLOOR-13902-11 header "Split of stmt1 / stmt2 / stmt6"). Stored arms: the days with
--   cityHash64(day) % 4 = 1 (a stored key is whole in one part). Raw arms: the rows with git_commits cityHash64(hash), git_pull_requests cityHash64(number), git_pull_request_reviews cityHash64(submitted_at) % 4 = 1
--   (the FINAL key holds that column: every version of a key is in one part). The text below the WITH = FLOOR-13902-10 stmt1
--   with these part filters, the stmt literal 20, and FULL OUTER JOIN (was LEFT JOIN): a raw scope with no stored row of its raw
--   table in this part = one row family '_raw' (stored_first_day 'none', stored_days 0). l13902-lib.sh merges the 4 parts.
-- Cost gate: k ai_impact_metrics_daily 2, commit_metrics 2, git_commits 2, git_pull_request_reviews 2, git_pull_requests 2, repo_metrics_daily 3, team_metrics_daily 2, user_metrics_daily 2 (FLOOR-13902-10 k + 1: the u_part scan); f 2; s 9 (ORG-1 + 8 scans); no parts_columns read.
-- Memory gate: U = u_part = sum(byteSize(the named columns)) of the org's rows this part reads, every version, no FINAL (stored:
--   [FROM, TO] and the day hash; raw: the key hash) = the FLOOR-13902-9 stmt5 u_part rule; throwIf(9 x U + 402653184 >= 1 GiB OR (-14: K 9, was 6)
--   max_threads > 16, 'STOP-MEM-GATE'), after the cost gate.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ai_impact_metrics_daily', 2, table = 'commit_metrics', 2, table = 'git_commits', 2, table = 'git_pull_request_reviews', 2, table = 'git_pull_requests', 2, table = 'repo_metrics_daily', 3, table = 'team_metrics_daily', 2, table = 'user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  ((SELECT sum(byteSize(org_id, team_id, repo_id, work_type, attribution_bucket, day, computed_at, prs_total, prs_merged, ai_assisted_prs, agent_created_prs, human_prs, unknown_prs, agent_created_pr_count, rework_prs, followup_commits_count, revert_prs, incidents_count, test_gap_prs, leverage_prs_component, ai_assisted_pr_ratio, cycle_time_avg_hours, baseline_cycle_time_avg_hours, ai_cycle_time_delta_hours, reviews_per_pr, baseline_reviews_per_pr, ai_review_amplification, changes_requested_per_pr, rework_drag_rate, revert_rate, incident_drag_rate, test_gap_rate, leverage_cycle_time_component, leverage_review_component, leverage_rework_component, leverage_test_component, leverage_incident_component)) FROM ai_impact_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day)) FROM commit_metrics
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, hash, last_synced, committer_when)) FROM git_commits
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, submitted_at)) FROM git_pull_request_reviews
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, number, last_synced, created_at)) FROM git_pull_requests
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM repo_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, team_id, repo_id, day, computed_at, commits_count, after_hours_commits_count, weekend_commits_count, after_hours_commit_ratio, weekend_commit_ratio)) FROM team_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, author_email, day, retracted, computed_at)) FROM user_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND cost_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (9 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(20) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'repo_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'user_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND NOT k.synth GROUP BY k.repo_id
    UNION ALL
    SELECT 'commit_metrics' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 GROUP BY repo_id
    UNION ALL
    SELECT 'team_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 AND repo_id != '' GROUP BY repo_id
    UNION ALL
    SELECT 'ai_impact_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 1 GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'repo_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'user_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'commit_metrics', ['git_commits'],
                     st.s_family = 'team_metrics_daily', ['git_commits'],
                     st.s_family = 'ai_impact_metrics_daily', ['git_pull_requests', 'git_pull_request_reviews'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'git_commits' AS r_raw, toString(repo_id) AS r_scope, min(toDate(committer_when)) AS f, toUInt8(1) AS present
    FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 1 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_requests' AS r_raw, toString(repo_id) AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM git_pull_requests FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 1 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_request_reviews' AS r_raw, toString(repo_id) AS r_scope, min(toDate(submitted_at)) AS f, toUInt8(1) AS present
    FROM git_pull_request_reviews WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 1 GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(20) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt21 GIT families, PART 3 of 4 of FLOOR-13902-10 stmt1 (split by hash: stmt1, stmt20, stmt21, stmt22; part p = 2; each part
--   reads 1/4 of every table; FLOOR-13902-11 header "Split of stmt1 / stmt2 / stmt6"). Stored arms: the days with
--   cityHash64(day) % 4 = 2 (a stored key is whole in one part). Raw arms: the rows with git_commits cityHash64(hash), git_pull_requests cityHash64(number), git_pull_request_reviews cityHash64(submitted_at) % 4 = 2
--   (the FINAL key holds that column: every version of a key is in one part). The text below the WITH = FLOOR-13902-10 stmt1
--   with these part filters, the stmt literal 21, and FULL OUTER JOIN (was LEFT JOIN): a raw scope with no stored row of its raw
--   table in this part = one row family '_raw' (stored_first_day 'none', stored_days 0). l13902-lib.sh merges the 4 parts.
-- Cost gate: k ai_impact_metrics_daily 2, commit_metrics 2, git_commits 2, git_pull_request_reviews 2, git_pull_requests 2, repo_metrics_daily 3, team_metrics_daily 2, user_metrics_daily 2 (FLOOR-13902-10 k + 1: the u_part scan); f 2; s 9 (ORG-1 + 8 scans); no parts_columns read.
-- Memory gate: U = u_part = sum(byteSize(the named columns)) of the org's rows this part reads, every version, no FINAL (stored:
--   [FROM, TO] and the day hash; raw: the key hash) = the FLOOR-13902-9 stmt5 u_part rule; throwIf(9 x U + 402653184 >= 1 GiB OR (-14: K 9, was 6)
--   max_threads > 16, 'STOP-MEM-GATE'), after the cost gate.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ai_impact_metrics_daily', 2, table = 'commit_metrics', 2, table = 'git_commits', 2, table = 'git_pull_request_reviews', 2, table = 'git_pull_requests', 2, table = 'repo_metrics_daily', 3, table = 'team_metrics_daily', 2, table = 'user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  ((SELECT sum(byteSize(org_id, team_id, repo_id, work_type, attribution_bucket, day, computed_at, prs_total, prs_merged, ai_assisted_prs, agent_created_prs, human_prs, unknown_prs, agent_created_pr_count, rework_prs, followup_commits_count, revert_prs, incidents_count, test_gap_prs, leverage_prs_component, ai_assisted_pr_ratio, cycle_time_avg_hours, baseline_cycle_time_avg_hours, ai_cycle_time_delta_hours, reviews_per_pr, baseline_reviews_per_pr, ai_review_amplification, changes_requested_per_pr, rework_drag_rate, revert_rate, incident_drag_rate, test_gap_rate, leverage_cycle_time_component, leverage_review_component, leverage_rework_component, leverage_test_component, leverage_incident_component)) FROM ai_impact_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day)) FROM commit_metrics
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, hash, last_synced, committer_when)) FROM git_commits
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, submitted_at)) FROM git_pull_request_reviews
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, number, last_synced, created_at)) FROM git_pull_requests
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM repo_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, team_id, repo_id, day, computed_at, commits_count, after_hours_commits_count, weekend_commits_count, after_hours_commit_ratio, weekend_commit_ratio)) FROM team_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, author_email, day, retracted, computed_at)) FROM user_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND cost_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (9 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(21) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'repo_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'user_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND NOT k.synth GROUP BY k.repo_id
    UNION ALL
    SELECT 'commit_metrics' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 GROUP BY repo_id
    UNION ALL
    SELECT 'team_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 AND repo_id != '' GROUP BY repo_id
    UNION ALL
    SELECT 'ai_impact_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 2 GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'repo_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'user_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'commit_metrics', ['git_commits'],
                     st.s_family = 'team_metrics_daily', ['git_commits'],
                     st.s_family = 'ai_impact_metrics_daily', ['git_pull_requests', 'git_pull_request_reviews'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'git_commits' AS r_raw, toString(repo_id) AS r_scope, min(toDate(committer_when)) AS f, toUInt8(1) AS present
    FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 2 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_requests' AS r_raw, toString(repo_id) AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM git_pull_requests FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 2 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_request_reviews' AS r_raw, toString(repo_id) AS r_scope, min(toDate(submitted_at)) AS f, toUInt8(1) AS present
    FROM git_pull_request_reviews WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 2 GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(21) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt22 GIT families, PART 4 of 4 of FLOOR-13902-10 stmt1 (split by hash: stmt1, stmt20, stmt21, stmt22; part p = 3; each part
--   reads 1/4 of every table; FLOOR-13902-11 header "Split of stmt1 / stmt2 / stmt6"). Stored arms: the days with
--   cityHash64(day) % 4 = 3 (a stored key is whole in one part). Raw arms: the rows with git_commits cityHash64(hash), git_pull_requests cityHash64(number), git_pull_request_reviews cityHash64(submitted_at) % 4 = 3
--   (the FINAL key holds that column: every version of a key is in one part). The text below the WITH = FLOOR-13902-10 stmt1
--   with these part filters, the stmt literal 22, and FULL OUTER JOIN (was LEFT JOIN): a raw scope with no stored row of its raw
--   table in this part = one row family '_raw' (stored_first_day 'none', stored_days 0). l13902-lib.sh merges the 4 parts.
-- Cost gate: k ai_impact_metrics_daily 2, commit_metrics 2, git_commits 2, git_pull_request_reviews 2, git_pull_requests 2, repo_metrics_daily 3, team_metrics_daily 2, user_metrics_daily 2 (FLOOR-13902-10 k + 1: the u_part scan); f 2; s 9 (ORG-1 + 8 scans); no parts_columns read.
-- Memory gate: U = u_part = sum(byteSize(the named columns)) of the org's rows this part reads, every version, no FINAL (stored:
--   [FROM, TO] and the day hash; raw: the key hash) = the FLOOR-13902-9 stmt5 u_part rule; throwIf(9 x U + 402653184 >= 1 GiB OR (-14: K 9, was 6)
--   max_threads > 16, 'STOP-MEM-GATE'), after the cost gate.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ai_impact_metrics_daily', 2, table = 'commit_metrics', 2, table = 'git_commits', 2, table = 'git_pull_request_reviews', 2, table = 'git_pull_requests', 2, table = 'repo_metrics_daily', 3, table = 'team_metrics_daily', 2, table = 'user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  ((SELECT sum(byteSize(org_id, team_id, repo_id, work_type, attribution_bucket, day, computed_at, prs_total, prs_merged, ai_assisted_prs, agent_created_prs, human_prs, unknown_prs, agent_created_pr_count, rework_prs, followup_commits_count, revert_prs, incidents_count, test_gap_prs, leverage_prs_component, ai_assisted_pr_ratio, cycle_time_avg_hours, baseline_cycle_time_avg_hours, ai_cycle_time_delta_hours, reviews_per_pr, baseline_reviews_per_pr, ai_review_amplification, changes_requested_per_pr, rework_drag_rate, revert_rate, incident_drag_rate, test_gap_rate, leverage_cycle_time_component, leverage_review_component, leverage_rework_component, leverage_test_component, leverage_incident_component)) FROM ai_impact_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day)) FROM commit_metrics
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, hash, last_synced, committer_when)) FROM git_commits
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, submitted_at)) FROM git_pull_request_reviews
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, number, last_synced, created_at)) FROM git_pull_requests
     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM repo_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, team_id, repo_id, day, computed_at, commits_count, after_hours_commits_count, weekend_commits_count, after_hours_commit_ratio, weekend_commit_ratio)) FROM team_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND cost_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, author_email, day, retracted, computed_at)) FROM user_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND cost_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (9 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(22) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'repo_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'user_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND NOT k.synth GROUP BY k.repo_id
    UNION ALL
    SELECT 'commit_metrics' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 GROUP BY repo_id
    UNION ALL
    SELECT 'team_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 AND repo_id != '' GROUP BY repo_id
    UNION ALL
    SELECT 'ai_impact_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND cityHash64(day) % 4 = 3 GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'repo_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'user_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'commit_metrics', ['git_commits'],
                     st.s_family = 'team_metrics_daily', ['git_commits'],
                     st.s_family = 'ai_impact_metrics_daily', ['git_pull_requests', 'git_pull_request_reviews'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'git_commits' AS r_raw, toString(repo_id) AS r_scope, min(toDate(committer_when)) AS f, toUInt8(1) AS present
    FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(hash) % 4 = 3 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_requests' AS r_raw, toString(repo_id) AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM git_pull_requests FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(number) % 4 = 3 GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_request_reviews' AS r_raw, toString(repo_id) AS r_scope, min(toDate(submitted_at)) AS f, toUInt8(1) AS present
    FROM git_pull_request_reviews WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(submitted_at) % 4 = 3 GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(22) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt23 CI PIPELINE families, PART 2 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 1; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S23}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S23}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt23 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S23}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(23) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S23}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S23}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S23}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(23) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt24 CI PIPELINE families, PART 3 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 2; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S24}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S24}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt24 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S24}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(24) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S24}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S24}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S24}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(24) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt25 CI PIPELINE families, PART 4 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 3; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S25}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S25}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt25 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S25}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(25) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S25}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S25}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S25}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(25) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt26 CI PIPELINE families, PART 5 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 4; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S26}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S26}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt26 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S26}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(26) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S26}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S26}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S26}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(26) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt27 CI PIPELINE families, PART 6 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 5; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S27}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S27}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt27 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S27}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(27) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S27}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S27}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S27}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(27) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt28 TESTOPS COVERAGE family, PART 2 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 1; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S28}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S28}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt28 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S28}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S28}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S28}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(28) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S28}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S28}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S28}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S28}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(28) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt29 TESTOPS COVERAGE family, PART 3 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 2; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S29}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S29}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt29 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S29}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S29}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S29}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(29) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S29}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S29}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S29}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S29}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(29) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt30 TESTOPS COVERAGE family, PART 4 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 3; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S30}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S30}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt30 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S30}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S30}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S30}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(30) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S30}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S30}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S30}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S30}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(30) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt31 CI PIPELINE families, PART 7 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 6; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S31}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S31}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt31 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S31}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(31) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S31}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S31}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S31}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(31) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt32 CI PIPELINE families, PART 8 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 7; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S32}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S32}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt32 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S32}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(32) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S32}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S32}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S32}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(32) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt33 TESTOPS COVERAGE family, PART 5 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 4; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S33}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S33}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt33 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S33}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S33}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S33}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(33) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S33}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S33}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S33}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S33}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(33) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt34 TESTOPS COVERAGE family, PART 6 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 5; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S34}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S34}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt34 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S34}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S34}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S34}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(34) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S34}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S34}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S34}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S34}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(34) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt35 TESTOPS COVERAGE family, PART 7 of 7 of FLOOR-13902-10 stmt6 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 = parts 0..6; part p = 6; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, coverage_snapshots, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S35}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S35}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt35 with these part filters. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 7 parts.
-- Cost gate: k ci_pipeline_runs 3, coverage_snapshots 2, testops_coverage_metrics_daily 3 (FLOOR-13902-10 k, + 1 for each scanned table), f 2,
--   s 8 = 1 (ORG-1) + 3 u_part scans + 2 mark ORG-1 + 2 edge reads of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of
--   ci_pipeline_runs and coverage_snapshots).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs and coverage_snapshots
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(15 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 15 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S35}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'coverage_snapshots') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) + count(), greatest(count(), 1)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S35}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S35}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (15 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(35) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S35}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S35}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S35}}) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S35}}) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(35) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt36 TESTOPS TEST family, RUN PART 10 of 20 (F1 key range, part p = 10 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S36}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S36}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(36) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S36}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(36) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt37 TESTOPS TEST family, RUN PART 11 of 20 (F1 key range, part p = 11 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S37}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S37}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(37) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S37}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(37) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt38 TESTOPS TEST family, RUN PART 12 of 20 (F1 key range, part p = 12 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S38}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S38}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(38) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S38}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(38) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt39 TESTOPS TEST family, RUN PART 13 of 20 (F1 key range, part p = 13 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S39}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S39}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(39) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S39}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(39) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt40 TESTOPS TEST family, RUN PART 14 of 20 (F1 key range, part p = 14 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S40}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S40}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(40) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S40}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(40) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt41 TESTOPS TEST family, RUN PART 15 of 20 (F1 key range, part p = 15 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S41}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S41}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(41) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S41}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(41) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt42 TESTOPS TEST family, RUN PART 16 of 20 (F1 key range, part p = 16 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S42}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S42}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(42) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S42}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(42) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt43 TESTOPS TEST family, RUN PART 17 of 20 (F1 key range, part p = 17 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S43}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S43}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(43) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S43}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(43) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt44 TESTOPS TEST family, RUN PART 18 of 20 (F1 key range, part p = 18 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S44}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S44}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(44) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S44}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(44) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt45 TESTOPS TEST family, RUN PART 19 of 20 (F1 key range, part p = 19 of the set's tiling; scope = repo): FLOOR-13902-5 stmt2
--   (-17, F1: PLAN-13902-38-10 / -11 / -12) part filter {{F1_RAW_S45}} = the key atoms on (repo_id, run_id) of part p (fixed grid,
--   written by f1-fill.sh from SIZE-13902-10 call T, '0' = an empty tail part), on the ONE read and on u_part. Mark ORG-1 (STOP-ORG-MARKS,
--   mergeTreeIndex of test_suite_results) after the cost gate, u_part + the edge (3 x 8192 x active parts x the repos in the part x the
--   part's bytes per row), cost cap s 4 (+ the mark ORG-1, + the edge's system.parts read) + the mergeTreeIndex rows (marks + 1 per part).
--   split by shape (acp ruling (2)), and the test-suite shape split by RUN in 10 parts (lead decision 2031-01-02 after the prod size
--   read: the org holds every test_suite_results row, in 3 repos: a repo split cannot go below the largest
--   repo). Parts (-15: N 20): stmt5 = part 0, stmt8 = part 1, stmt9..stmt16 = parts 2..9, stmt36..stmt45 = parts 10..19. Every key of the rule holds run_id (slot = (repo_id,
--   run_id, report_slot); legacy anti-join per (repo_id, run_id, suite_id)): a run is whole in one part. Every part outputs EVERY
--   stored scope (the stored arm has no part filter) with the first kept raw day of ITS runs ('none' when it holds no run of that
--   repo); the floor of a scope = the MIN raw_first_day over the 20 parts, 'none' only when all 20 say 'none' (l13902-lib.sh
--   floor_check; card s4 (y)). CI: the merged rows = FLOOR-13902-5 rows + a DROP-PART mutant per part. testops_test_metrics_daily vs
--   test_suite_results. The raw arm = the FLOOR-13902-5 rule (the loader's kept rows, testops_native_clickhouse.go:140,
--   queryapi/testopspooled/fragments.go:113-122, :165-188) written with GROUP BY instead of the two window levels (acp ruling (3)).
--   (-9, acp read of card -31 REQ-1) ONE read of test_suite_results (FINAL; FLOOR-13902-8 read it 3 times: slots, legacy rows,
--   listed set). Level a = GROUP BY (repo_id, run_id, report_slot) over that read: per report slot (report_slot != '') ma =
--   max(run_attempt), sr = argMax(retracted, (run_attempt, last_synced, retracted)) (1 = retired), nk = the rows with retracted 0 and a
--   day, best = max over those rows of (run_attempt, -day), lp = its (run_attempt, legacy_suite_ids) pairs; per run the legacy rows
--   (report_slot '') with a day as (suite_id, day) pairs. Level b = GROUP BY (repo_id, run_id): sd = the first day -best.2 of every
--   kept slot (nk > 0, best.1 = ma, sr = 0); ls = the suite ids that the run's slots list at their newest attempt (any retracted) or
--   in a retired slot; lg = the legacy pairs. Kept days of a run = sd + the days of the legacy pairs whose suite_id is not in ls
--   (= the FLOOR-13902-8 NOT IN over (repo_id, run_id, suite_id): ls holds only ids of the same repo and run). The first raw day of
--   a scope = min over its runs' kept days (ARRAY JOIN drops a run with none). The part filter is on the read and on u_part.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text), every repo (no part filter).
-- Cost gate (-9, REQ-1: every factor named): k test_suite_results 3 = 2 (its ONE FINAL read; a FINAL read can read a part twice,
--   PM-RULES s5) + 1 (the u_part scan, no FINAL); k testops_test_metrics_daily 2 (the stored arm + ORG-1, no FINAL); f 1 (the FINAL
--   double is inside k here); s 2 (ORG-1, u_part). The cap at prod size: PEAK-13902-9 "Cap at prod".
-- Memory gate (acp ruling (3), PEAK-13902-9.md): U = mem_in.1 + u_part. mem_in = parts_columns bytes of the testops_test_metrics_daily
--   columns read (every active part, every org; a Compact part counts its whole data_uncompressed_bytes once, on its org_id row);
--   u_part = sum(byteSize(the 11 columns read)) of the org's test_suite_results rows of the part (every version, no FINAL: >= the
--   rows the statement reads), a streaming sum read after the cost gate. throwIf(22 x U + 402653184 >= 1 GiB OR max_threads > 16,
--   'STOP-MEM-GATE') (K 22, -15: push 2 T4 slope 17.454; was 16), checked after the cost gate. The cost cap is x n_rep and counts the
--   parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) + count(), greatest(count(), 1)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S45}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (22 * (tupleElement(mem_in, 1) + u_part) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(45) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_test_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_test_metrics_daily', ['test_suite_results'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'test_suite_results' AS r_raw, toString(b.repo_id) AS r_scope, min(kd) AS f, toUInt8(1) AS present
    FROM (SELECT a.repo_id AS repo_id, a.run_id AS run_id,
            groupArrayIf(addDays(toDate('1970-01-01'), -tupleElement(a.best, 2)), a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0) AS sd,
            groupArrayArrayIf(arrayFlatten(arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> tupleElement(x, 1) = a.ma OR a.sr = 1, a.lp))), a.report_slot != '') AS ls,
            groupArrayArrayIf(a.lg, a.report_slot = '') AS lg
          FROM (SELECT v.repo_id AS repo_id, v.run_id AS run_id, v.report_slot AS report_slot, max(v.run_attempt) AS ma,
                  argMax(v.retracted, (v.run_attempt, v.last_synced, v.retracted)) AS sr, countIf(v.retracted = 0 AND v.has_day) AS nk,
                  maxIf((v.run_attempt, -toInt64(toUInt16(v.d))), v.retracted = 0 AND v.has_day) AS best,
                  groupArrayIf((v.run_attempt, v.legacy_suite_ids), v.report_slot != '' AND notEmpty(v.legacy_suite_ids)) AS lp,
                  groupArrayIf((v.suite_id, v.d), v.report_slot = '' AND v.has_day) AS lg
                FROM (SELECT repo_id, run_id, suite_id, report_slot, run_attempt, retracted, last_synced, legacy_suite_ids,
                        toDate(assumeNotNull(coalesce(started_at, finished_at))) AS d, coalesce(started_at, finished_at) IS NOT NULL AS has_day
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S45}}) AS v
                GROUP BY v.repo_id, v.run_id, v.report_slot) AS a
          GROUP BY a.repo_id, a.run_id) AS b
    ARRAY JOIN arrayConcat(b.sd, arrayMap(x -> tupleElement(x, 2), arrayFilter(x -> NOT has(b.ls, tupleElement(x, 1)), b.lg))) AS kd
    GROUP BY b.repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(45) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt46 CI PIPELINE families, PART 9 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 8; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S46}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S46}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt2 with these part filters and the stmt literal 46. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S46}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(46) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S46}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S46}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S46}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(46) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;

-- stmt47 CI PIPELINE families, PART 10 of 10 of FLOOR-13902-10 stmt2 (F1 key-range split, PLAN-13902-38-10 / -12; the set
--   stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32, stmt46, stmt47 = parts 0..9; part p = 9; FLOOR-13902-17 header H2). Raw arms
--   (ci_pipeline_runs, FINAL): the rows in the part's key range on (repo_id, run_id) = {{F1_RAW_S47}}, the atoms of the fixed
--   grid that f1-fill.sh writes from SIZE-13902-10 call T ('0' = an empty tail part); every version of a key is in one part. Stored arms: the
--   repos whose run cell 0 is in the part = {{F1_STO_S47}} (a repo's stored rows are whole in one part). The text below the WITH =
--   FLOOR-13902-15 stmt2 with these part filters and the stmt literal 47. FULL OUTER JOIN: a raw scope with no stored row of its raw
--   table in this part = one row family '_raw'. l13902-lib.sh merges the 10 parts.
-- Cost gate: k ci_pipeline_runs 3, cicd_metrics_daily 3, testops_pipeline_metrics_daily 2, testops_pipeline_stability 2, testops_quality_drag 2,
--   testops_release_confidence 2 (FLOOR-13902-10 k, + 1 for each scanned table), f 2, s 9 = 1 (ORG-1) + 6 u_part scans + 1 mark ORG-1 + 1 edge
--   read of system.parts, + the mergeTreeIndex rows (marks + 1 per active part of ci_pipeline_runs).
-- Mark ORG-1 (PLAN-13902-38-11): one org under the prefix in the primary index marks of ci_pipeline_runs
--   (mergeTreeIndex), else STOP-ORG-MARKS, after the cost gate and before u_part.
-- Memory gate (-17): U = u_part = sum(byteSize(the named columns)) of the org's rows in the part's ranges (stored: [FROM, TO]), every
--   version, no FINAL, + the edge of each FINAL table (3 x 8192 x its active parts x the repos in the part x the part's bytes per row),
--   throwIf(18 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'). K 18 = the start value (PLAN-13902-38-7 s5), the CI K
--   measure on this form decides it (never above 22).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + 24576 * (SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'ci_pipeline_runs') * uniqExact(repo_id) * intDiv(sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) + count(), greatest(count(), 1)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S47}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}} AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}} AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (18 * u_part + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(47) AS stmt, if(ifNull(p.p_family, '') = '', '_raw', p.p_family) AS family,
    if(ifNull(p.p_family, '') = '', r.r_raw, p.p_raw) AS raw_table, if(ifNull(p.p_family, '') = '', r.r_scope, p.p_scope) AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, if(ifNull(p.p_family, '') = '', 'none', toString(p.p_sf)) AS stored_first_day,
    toUInt64(ifNull(p.p_sd, 0)) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND {{F1_STO_S47}}
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S47}} AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{F1_RAW_S47}} AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(47) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id;
`

// f9Stmt3 / f9Stmt4 = FLOOR-13902-9 stmt3 / stmt4, swapped, from the '-- stmtN ' line to its ';' line (the ';' cut off; sha256 of the
// text + ";" pinned: the -32 CUT sha12 1747c3245600 / 6643931bb9d9).
const f9Stmt3SHA256 = "1747c32456009dbfbb5573d2bd7e1b305882c152d60530591eafc0779e8917c9"

const f9Stmt3 = `-- stmt3 ORG-SCOPE families (no repo key on the raw side, or a stored input).
-- Stored (org-wide first stored day in the chunk): incident_metrics_daily and work_item_user_metrics_daily newest row per
--   key not retracted; work_item_metrics_daily, estimate_coverage_metrics_daily, work_item_state_durations_daily,
--   issue_type_metrics_daily, work_item_completion_daily, team_complexity_daily, team_cognitive_load_daily,
--   compounding_risk_daily (scope 'team'), ai_governance_coverage_daily: every stored row.
-- Raw / input (org-wide first day, ALL days): operational_incidents toDate(started_at) of the NEWEST revision per (org_id, id)
--   (ORDER BY org_id, id, source_revision DESC, source_conflict_key DESC, ingest_revision DESC LIMIT 1 BY org_id, id; no FINAL:
--   the engine is ReplacingMergeTree(ingest_revision) ORDER BY (org_id, id, source_revision, source_conflict_key), so FINAL keeps
--   one row PER REVISION), THEN is_deleted 0 and started_at not NULL: the loader's order (operationalordering.go:27 RevisionOrder,
--   :34-50 RevisionCurrentRows, postFilters after the selection; incident_native_clickhouse.go:181-186);
--   work_items FINAL toDate(created_at); repo_complexity_daily day (stored by a job this card does not run);
--   user_metrics_daily / repo_metrics_daily first LIVE day (the stored inputs of team_cognitive_load / compounding team);
--   ai_attribution FINAL toDate(observed_at), superseded_by IS NULL (= the view ai_attribution_resolved).
--   work_item_measure_capability (live = newest item_count > 0 per (provider, measure, window_end); day = window_end;
--   retirement rows work_item_measure_capability.go:186-245), ic_landscape_rolling_30d (day = as_of_day; live = the newest row
--   holds a measure (teamkeytables LiveHaving); zeros over points not produced, ic_finalize_native_executor.go:51-63) vs
--   user_metrics_daily.live AND work_item_user_metrics_daily.live (first day of a key whose newest row is not retracted, row views
--   '' and 'org' only, as the loader: icfinalize/loader.go:181 rowview.OrgPredicate, rowview.go:76-84), and
--   user_metrics_daily.synth (the ic_finalize synthesized keys, :64-84) vs work_item_user_metrics_daily.live.
--   benchmarking: the six output tables (day column per table, newest retracted 0 per key) vs the 3 testops input tables.
-- Cost gate k user_metrics_daily 3 (the .live input, the .synth family, the ORG-1 scalar), work_item_user_metrics_daily 2 (the
--   family + the .live input), every other table 1, f 2, s 1. Rows = FLOOR-13902-5 stmt3 (same text below the WITH).
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row) (ai_attribution: the columns the view ai_attribution_resolved reads, every org: it ranks every org's rows);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_attribution', 'org_id'), ('ai_attribution', 'provider'), ('ai_attribution', 'subject_type'), ('ai_attribution', 'repo_id'), ('ai_attribution', 'subject_id'), ('ai_attribution', 'source'), ('ai_attribution', 'computed_at'), ('ai_attribution', 'confidence'), ('ai_attribution', 'superseded_by'), ('ai_attribution', 'observed_at'), ('ai_governance_coverage_daily', 'org_id'), ('ai_governance_coverage_daily', 'day'), ('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('compounding_risk_daily', 'org_id'), ('compounding_risk_daily', 'scope'), ('compounding_risk_daily', 'day'), ('estimate_coverage_metrics_daily', 'org_id'), ('estimate_coverage_metrics_daily', 'day'), ('ic_landscape_rolling_30d', 'org_id'), ('ic_landscape_rolling_30d', 'repo_id'), ('ic_landscape_rolling_30d', 'team_id'), ('ic_landscape_rolling_30d', 'map_name'), ('ic_landscape_rolling_30d', 'identity_id'), ('ic_landscape_rolling_30d', 'as_of_day'), ('ic_landscape_rolling_30d', 'computed_at'), ('ic_landscape_rolling_30d', 'x_raw'), ('ic_landscape_rolling_30d', 'y_raw'), ('ic_landscape_rolling_30d', 'x_norm'), ('ic_landscape_rolling_30d', 'y_norm'), ('ic_landscape_rolling_30d', 'churn_loc_30d'), ('ic_landscape_rolling_30d', 'delivery_units_30d'), ('ic_landscape_rolling_30d', 'wip_max_30d'), ('ic_landscape_rolling_30d', 'cycle_p50_30d_hours'), ('incident_metrics_daily', 'org_id'), ('incident_metrics_daily', 'repo_id'), ('incident_metrics_daily', 'day'), ('incident_metrics_daily', 'retracted'), ('incident_metrics_daily', 'computed_at'), ('issue_type_metrics_daily', 'org_id'), ('issue_type_metrics_daily', 'day'), ('operational_incidents', 'org_id'), ('operational_incidents', 'id'), ('operational_incidents', 'source_revision'), ('operational_incidents', 'source_conflict_key'), ('operational_incidents', 'ingest_revision'), ('operational_incidents', 'is_deleted'), ('operational_incidents', 'started_at'), ('repo_complexity_daily', 'org_id'), ('repo_complexity_daily', 'day'), ('repo_metrics_daily', 'org_id'), ('repo_metrics_daily', 'repo_id'), ('repo_metrics_daily', 'day'), ('repo_metrics_daily', 'retracted'), ('repo_metrics_daily', 'computed_at'), ('team_cognitive_load_daily', 'org_id'), ('team_cognitive_load_daily', 'day'), ('team_complexity_daily', 'org_id'), ('team_complexity_daily', 'day'), ('testops_benchmark_insights', 'org_id'), ('testops_benchmark_insights', 'insight_id'), ('testops_benchmark_insights', 'period_end'), ('testops_benchmark_insights', 'retracted'), ('testops_benchmark_insights', 'computed_at'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_maturity_bands', 'org_id'), ('testops_maturity_bands', 'metric_name'), ('testops_maturity_bands', 'scope_type'), ('testops_maturity_bands', 'scope_key'), ('testops_maturity_bands', 'period_end'), ('testops_maturity_bands', 'retracted'), ('testops_maturity_bands', 'computed_at'), ('testops_metric_anomalies', 'org_id'), ('testops_metric_anomalies', 'metric_name'), ('testops_metric_anomalies', 'scope_type'), ('testops_metric_anomalies', 'scope_key'), ('testops_metric_anomalies', 'anomaly_type'), ('testops_metric_anomalies', 'day'), ('testops_metric_anomalies', 'retracted'), ('testops_metric_anomalies', 'computed_at'), ('testops_metric_baselines', 'org_id'), ('testops_metric_baselines', 'metric_name'), ('testops_metric_baselines', 'scope_type'), ('testops_metric_baselines', 'scope_key'), ('testops_metric_baselines', 'rolling_window_days'), ('testops_metric_baselines', 'period_end'), ('testops_metric_baselines', 'retracted'), ('testops_metric_baselines', 'computed_at'), ('testops_metric_correlations', 'org_id'), ('testops_metric_correlations', 'metric_name'), ('testops_metric_correlations', 'paired_metric_name'), ('testops_metric_correlations', 'scope_type'), ('testops_metric_correlations', 'scope_key'), ('testops_metric_correlations', 'period_end'), ('testops_metric_correlations', 'retracted'), ('testops_metric_correlations', 'computed_at'), ('testops_period_comparisons', 'org_id'), ('testops_period_comparisons', 'metric_name'), ('testops_period_comparisons', 'scope_type'), ('testops_period_comparisons', 'scope_key'), ('testops_period_comparisons', 'comparison_period_end'), ('testops_period_comparisons', 'current_period_end'), ('testops_period_comparisons', 'retracted'), ('testops_period_comparisons', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_item_completion_daily', 'org_id'), ('work_item_completion_daily', 'day'), ('work_item_measure_capability', 'org_id'), ('work_item_measure_capability', 'provider'), ('work_item_measure_capability', 'measure'), ('work_item_measure_capability', 'window_end'), ('work_item_measure_capability', 'item_count'), ('work_item_measure_capability', 'computed_at'), ('work_item_metrics_daily', 'org_id'), ('work_item_metrics_daily', 'day'), ('work_item_state_durations_daily', 'org_id'), ('work_item_state_durations_daily', 'day'), ('work_item_user_metrics_daily', 'org_id'), ('work_item_user_metrics_daily', 'provider'), ('work_item_user_metrics_daily', 'work_scope_id'), ('work_item_user_metrics_daily', 'user_identity'), ('work_item_user_metrics_daily', 'day'), ('work_item_user_metrics_daily', 'row_view'), ('work_item_user_metrics_daily', 'retracted'), ('work_item_user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'incident_metrics_daily', 'issue_type_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_cognitive_load_daily', 'team_complexity_daily', 'testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'user_metrics_daily', 3, table = 'work_item_user_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'incident_metrics_daily', 'issue_type_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_cognitive_load_daily', 'team_complexity_daily', 'testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(3) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'incident_metrics_daily' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM incident_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'work_item_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_user_metrics_daily' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT provider, work_scope_id, user_identity, day, row_view, argMax(retracted, computed_at) AS rt FROM work_item_user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY provider, work_scope_id, user_identity, day, row_view) AS k
    WHERE k.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'estimate_coverage_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM estimate_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_state_durations_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_state_durations_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'issue_type_metrics_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM issue_type_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_completion_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM work_item_completion_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'team_complexity_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_complexity_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'team_cognitive_load_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_cognitive_load_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'compounding_risk_daily.team' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM compounding_risk_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND scope = 'team' HAVING count() > 0
    UNION ALL
    SELECT 'ai_governance_coverage_daily' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_governance_coverage_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_measure_capability' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT provider, measure, window_end AS day, argMax(item_count, computed_at) AS ic FROM work_item_measure_capability
          WHERE startsWith(org_id, 'f0f0f0f0') AND window_end >= toDate('{{FROM}}') AND window_end <= toDate('{{TO}}')
          GROUP BY provider, measure, window_end) AS k
    WHERE k.ic > 0 HAVING count() > 0
    UNION ALL
    SELECT 'ic_landscape_rolling_30d' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT as_of_day AS day FROM ic_landscape_rolling_30d
          WHERE startsWith(org_id, 'f0f0f0f0') AND as_of_day >= toDate('{{FROM}}') AND as_of_day <= toDate('{{TO}}')
          GROUP BY repo_id, team_id, map_name, identity_id, as_of_day
          HAVING argMax(x_raw, computed_at) != 0 OR argMax(y_raw, computed_at) != 0 OR argMax(x_norm, computed_at) != 0 OR argMax(y_norm, computed_at) != 0 OR argMax(churn_loc_30d, computed_at) != 0 OR argMax(delivery_units_30d, computed_at) != 0 OR argMax(wip_max_30d, computed_at) != 0 OR isNotNull(tupleElement(argMax(tuple(cycle_p50_30d_hours), computed_at), 1))) AS k
    HAVING count() > 0
    UNION ALL
    SELECT 'user_metrics_daily.synth' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND k.synth HAVING count() > 0
    UNION ALL
    SELECT 'ai_impact_metrics_daily.org' AS s_family, 'org' AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') HAVING count() > 0
    UNION ALL
    SELECT 'benchmarking' AS s_family, 'org' AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_baselines
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, rolling_window_days, period_end
          UNION ALL
          SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_maturity_bands
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, period_end
          UNION ALL
          SELECT day AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_anomalies
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, anomaly_type, day
          UNION ALL
          SELECT current_period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_period_comparisons
          WHERE startsWith(org_id, 'f0f0f0f0') AND current_period_end >= toDate('{{FROM}}') AND current_period_end <= toDate('{{TO}}') GROUP BY metric_name, scope_type, scope_key, comparison_period_end, current_period_end
          UNION ALL
          SELECT period_end AS day, argMax(retracted, computed_at) AS rt FROM testops_metric_correlations
          WHERE startsWith(org_id, 'f0f0f0f0') AND period_end >= toDate('{{FROM}}') AND period_end <= toDate('{{TO}}') GROUP BY metric_name, paired_metric_name, scope_type, scope_key, period_end
          UNION ALL
          SELECT assumeNotNull(period_end) AS day, argMax(retracted, computed_at) AS rt FROM testops_benchmark_insights
          WHERE startsWith(org_id, 'f0f0f0f0') AND assumeNotNull(period_end) >= toDate('{{FROM}}') AND assumeNotNull(period_end) <= toDate('{{TO}}') GROUP BY insight_id, period_end) AS k
    WHERE k.rt = 0 HAVING count() > 0
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'incident_metrics_daily', ['operational_incidents'],
                     st.s_family = 'work_item_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_user_metrics_daily', ['work_items'],
                     st.s_family = 'estimate_coverage_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_state_durations_daily', ['work_items'],
                     st.s_family = 'issue_type_metrics_daily', ['work_items'],
                     st.s_family = 'work_item_completion_daily', ['work_items'],
                     st.s_family = 'team_complexity_daily', ['repo_complexity_daily'],
                     st.s_family = 'team_cognitive_load_daily', ['user_metrics_daily.live'],
                     st.s_family = 'compounding_risk_daily.team', ['repo_metrics_daily.live'],
                     st.s_family = 'ai_governance_coverage_daily', ['ai_attribution'],
                     st.s_family = 'work_item_measure_capability', ['work_items'],
                     st.s_family = 'ic_landscape_rolling_30d', ['user_metrics_daily.live', 'work_item_user_metrics_daily.live'],
                     st.s_family = 'user_metrics_daily.synth', ['work_item_user_metrics_daily.live'],
                     st.s_family = 'ai_impact_metrics_daily.org', ['operational_incidents'],
                     st.s_family = 'benchmarking', ['benchmarking.inputs'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'operational_incidents' AS r_raw, 'org' AS r_scope, min(toDate(assumeNotNull(oi.started_at))) AS f, toUInt8(1) AS present
    FROM (SELECT org_id, id, is_deleted, started_at FROM operational_incidents WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0
          ORDER BY org_id, id, source_revision DESC, source_conflict_key DESC, ingest_revision DESC LIMIT 1 BY org_id, id) AS oi
    WHERE oi.is_deleted = 0 AND oi.started_at IS NOT NULL HAVING count() > 0
    UNION ALL
    SELECT 'work_items' AS r_raw, 'org' AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM work_items FINAL WHERE startsWith(org_id, 'f0f0f0f0') HAVING count() > 0
    UNION ALL
    SELECT 'repo_complexity_daily' AS r_raw, 'org' AS r_scope, min(day) AS f, toUInt8(1) AS present
    FROM repo_complexity_daily WHERE startsWith(org_id, 'f0f0f0f0') HAVING count() > 0
    UNION ALL
    SELECT 'work_item_user_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(w.day) AS f, toUInt8(1) AS present
    FROM (SELECT provider, work_scope_id, user_identity, day, row_view, argMax(retracted, computed_at) AS rt FROM work_item_user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND row_view IN ('', 'org') GROUP BY provider, work_scope_id, user_identity, day, row_view) AS w
    WHERE w.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'user_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(u.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt FROM user_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, author_email, day) AS u WHERE u.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'repo_metrics_daily.live' AS r_raw, 'org' AS r_scope, min(m.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day) AS m WHERE m.rt = 0 HAVING count() > 0
    UNION ALL
    SELECT 'ai_attribution' AS r_raw, 'org' AS r_scope, min(toDate(observed_at)) AS f, toUInt8(1) AS present
    FROM ai_attribution_resolved WHERE startsWith(toString(org_id), 'f0f0f0f0') HAVING count() > 0
    UNION ALL
    SELECT 'benchmarking.inputs' AS r_raw, 'org' AS r_scope, min(b.day) AS f, toUInt8(1) AS present
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day
          UNION ALL
          SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_test_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day
          UNION ALL
          SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day) AS b
    WHERE b.rt = 0 HAVING count() > 0
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(3) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id`

const f9Stmt4SHA256 = "6643931bb9d9e9b1cb87124488882ea9cc7614f12ceb1f42838c655d2c736522"

const f9Stmt4 = `-- stmt4 GONE (acp READ-CARD-13902-12-1 s3 (3): the full-org finalize, stale_team_keys_run.go:83-93, :290-333).
-- A run of the whole organization (daily-start with no --repo-id: full_org, daily/postgres.go:308-314) ends with
--   retractStaleTeamKeysOutsideRun (stale_team_keys.go:672-760) for the 8 OrganizationRunStaleKeyTables: a LIVE key of the day
--   (teamkeytables LiveHaving: newest row retracted 0 for user + testops x5, a measure != 0 / a nullable measure NOT NULL for
--   team and ai_impact; teamkeytables.go:517-538, the table specs :180-210, :291-345) whose repository (ScopeTuple = the
--   repo_id text, :596-606) is in no partition of the run AND not in the org's repositories (present = ClickHouseRepositoryDiscoverer
--   .RepositoryIDs: every repos id of the org, any version, + the nil id when a work item has no repository; daily/clickhouse.go
--   :85-125, :226-240) gets a row of zeros. Synthesized user keys are skipped (stale_team_keys.go:714-718). Raw rows of a gone
--   repository do not save its keys. For a full-org run partitions = the same discovery (stale_team_keys_run.go:301-307), so a
--   key is ERASED when its repo_id is not in held_repos. A snapshot-stamped table defers a gone key that is newer than the run's
--   snapshot (stale_team_keys.go:723-728); this statement counts it as gone too = more STOPs, the safe side (acp ruled it).
-- repo_id '' (legacy team_metrics_daily rows written before migration 080, wellbeing_native_clickhouse.go:276-284): '' is in
--   no partition and no repos id, so the rule zeroes such a live key too: counted as empty_repo_keys (lib: STOP, acp reads).
-- Rows: one per table (8, always), family gone:<table>, raw_table repos, scope org, raw_first_day 1970-01-01 (no day floor),
--   stored_first_day = first day of a live key in [FROM, TO] (the chunk FROM day when none), stored_days = live keys in [FROM, TO] (the
--   data control: their sum WANT > 0), gone_keys (WANT 0), gone_repos, gone_first_day, empty_repo_keys (WANT 0).
-- Cost gate k repos 2 (held_repos + ORG-1), every other table 1, f 1 (no FINAL), s 3 (ORG-1, held_repos, the nil-id check).
--   Rows = FLOOR-13902-5 stmt4 (same text below the WITH).
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('repos', 'org_id'), ('repos', 'id'), ('team_metrics_daily', 'org_id'), ('team_metrics_daily', 'team_id'), ('team_metrics_daily', 'repo_id'), ('team_metrics_daily', 'day'), ('team_metrics_daily', 'computed_at'), ('team_metrics_daily', 'commits_count'), ('team_metrics_daily', 'after_hours_commits_count'), ('team_metrics_daily', 'weekend_commits_count'), ('team_metrics_daily', 'after_hours_commit_ratio'), ('team_metrics_daily', 'weekend_commit_ratio'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * (sum(marks * multiIf(table = 'repos', 2, 1)) * 8192 + count()) + 3, 4) + 4 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT arrayConcat(groupUniqArray(toString(id)),
     if((SELECT count() FROM work_items WHERE startsWith(org_id, 'f0f0f0f0') AND repo_id = toUUID('00000000-0000-0000-0000-000000000000') AND cost_gate = 0 AND mem_gate = 0) > 0, ['00000000-0000-0000-0000-000000000000'], []))
   FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS held_repos
SELECT o.stmt AS stmt, o.family AS family, if(o.family = '_stmt', '_cap', 'repos') AS raw_table, 'org' AS scope_id,
  if(o.family = '_stmt', 'none', '1970-01-01') AS raw_first_day,
  if(o.live_keys > 0, toString(o.live_first), '{{FROM}}') AS stored_first_day, toUInt64(o.live_keys) AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repos WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows, toUInt64(0) AS scopes_full, toUInt64(0) AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(o.gone_keys) AS gone_keys, toUInt64(o.gone_repos) AS gone_repos,
  if(o.gone_keys > 0, toString(o.gone_first), 'none') AS gone_first_day, toUInt64(o.empty_keys) AS empty_repo_keys
FROM (
  SELECT toUInt8(4) AS stmt, a.family AS family, a.live_keys AS live_keys, a.gone_keys AS gone_keys, a.gone_repos AS gone_repos,
    a.gone_first AS gone_first, a.live_first AS live_first, a.empty_keys AS empty_keys
  FROM (
    SELECT 'gone:ai_impact_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM ai_impact_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY team_id, repo_id, work_type, attribution_bucket, day
                HAVING argMax(prs_total, computed_at) != 0 OR argMax(prs_merged, computed_at) != 0 OR argMax(ai_assisted_prs, computed_at) != 0 OR argMax(agent_created_prs, computed_at) != 0 OR argMax(human_prs, computed_at) != 0 OR argMax(unknown_prs, computed_at) != 0 OR argMax(agent_created_pr_count, computed_at) != 0 OR argMax(rework_prs, computed_at) != 0 OR argMax(followup_commits_count, computed_at) != 0 OR argMax(revert_prs, computed_at) != 0 OR argMax(incidents_count, computed_at) != 0 OR argMax(test_gap_prs, computed_at) != 0 OR argMax(leverage_prs_component, computed_at) != 0 OR isNotNull(tupleElement(argMax(tuple(ai_assisted_pr_ratio), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(cycle_time_avg_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(baseline_cycle_time_avg_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(ai_cycle_time_delta_hours), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(reviews_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(baseline_reviews_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(ai_review_amplification), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(changes_requested_per_pr), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(rework_drag_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(revert_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(incident_drag_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(test_gap_rate), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_cycle_time_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_review_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_rework_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_test_component), computed_at), 1)) OR isNotNull(tupleElement(argMax(tuple(leverage_incident_component), computed_at), 1))) AS k) AS g
    UNION ALL
    SELECT 'gone:team_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM team_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY team_id, repo_id, day
                HAVING argMax(commits_count, computed_at) != 0 OR argMax(after_hours_commits_count, computed_at) != 0 OR argMax(weekend_commits_count, computed_at) != 0 OR argMax(after_hours_commit_ratio, computed_at) != 0 OR argMax(weekend_commit_ratio, computed_at) != 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_coverage_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_coverage_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_pipeline_stability' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_pipeline_stability
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_quality_drag' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_quality_drag
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_release_confidence' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_release_confidence
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:testops_test_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(repo_id) AS repo, day FROM testops_test_metrics_daily
                WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
                GROUP BY repo_id, day
                HAVING argMax(retracted, computed_at) = 0) AS k) AS g
    UNION ALL
    SELECT 'gone:user_metrics_daily' AS family, count() AS live_keys, countIf(g.gone) AS gone_keys, uniqExactIf(g.repo, g.gone) AS gone_repos,
      minIf(g.day, g.gone) AS gone_first, min(g.day) AS live_first, countIf(g.repo = '') AS empty_keys
    FROM (SELECT k.repo AS repo, k.day AS day, k.repo != '' AND NOT has(held_repos, k.repo) AS gone
          FROM (SELECT toString(k.repo_id) AS repo, k.day AS day
              FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
                      toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
                        substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
                    FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                            SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                          FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id, author_email, day) AS u) AS k
                WHERE k.rt = 0 AND NOT k.synth) AS k) AS g
  ) AS a
  UNION ALL
  SELECT toUInt8(4) AS stmt, '_stmt' AS family, toUInt64(0) AS live_keys, toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos,
    toDate('1970-01-01') AS gone_first, toDate('1970-01-01') AS live_first, toUInt64(0) AS empty_keys
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id`

// f10PartSets = each split FLOOR-13902-9 statement and its FLOOR-13902-10 parts.
var f10PartSets = []struct {
	ref, text string
	parts     []string
}{{"f9stmt3", f9Stmt3, []string{"stmt3", "stmt17", "stmt18"}}, {"f9stmt4", f9Stmt4, []string{"stmt4", "stmt19"}}}

// f10Stmt1 / f10Stmt2 / f10Stmt6 = the FLOOR-13902-10 stmt1 / stmt2 / stmt6 cuts (swapped, sha256 of the text + ";" pinned): the
// reference of their FLOOR-13902-12 hash parts.
const f10Stmt1SHA256 = "58a80c797d0cc5e916940f48c7392422ca0c25c5c107bbf963f5ab5cd8181813"

const f10Stmt1 = `-- stmt1 GIT families (scope = repo).
-- Stored (live day of a repo): repo_metrics_daily and user_metrics_daily newest row per key not retracted (user_metrics_daily
--   without the ic_finalize synthesized keys: repo_id = UUIDv5(1b4e28ba-2fa1-11d2-883f-b9a761bde3fb, org_id || 0x1F ||
--   author_email), icfinalize/executor.go:124-160, executor.go:333; they are stmt3 family user_metrics_daily.synth); commit_metrics,
--   team_metrics_daily (repo_id != ''), ai_impact_metrics_daily every stored row (no retracted column).
-- Raw: git_commits FINAL toDate(committer_when); git_pull_requests FINAL toDate(created_at); git_pull_request_reviews
--   toDate(submitted_at) (raw, as the loader). Cost gate k repo_metrics_daily 2 (+ the ORG-1 scalar), every other table 1, f 2 (FINAL), s 1.
--   Rows = FLOOR-13902-5 stmt1 (same text below the WITH).
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('commit_metrics', 'org_id'), ('commit_metrics', 'repo_id'), ('commit_metrics', 'day'), ('git_commits', 'org_id'), ('git_commits', 'repo_id'), ('git_commits', 'hash'), ('git_commits', 'last_synced'), ('git_commits', 'committer_when'), ('git_pull_request_reviews', 'org_id'), ('git_pull_request_reviews', 'repo_id'), ('git_pull_request_reviews', 'submitted_at'), ('git_pull_requests', 'org_id'), ('git_pull_requests', 'repo_id'), ('git_pull_requests', 'number'), ('git_pull_requests', 'last_synced'), ('git_pull_requests', 'created_at'), ('repo_metrics_daily', 'org_id'), ('repo_metrics_daily', 'repo_id'), ('repo_metrics_daily', 'day'), ('repo_metrics_daily', 'retracted'), ('repo_metrics_daily', 'computed_at'), ('team_metrics_daily', 'org_id'), ('team_metrics_daily', 'team_id'), ('team_metrics_daily', 'repo_id'), ('team_metrics_daily', 'day'), ('team_metrics_daily', 'computed_at'), ('team_metrics_daily', 'commits_count'), ('team_metrics_daily', 'after_hours_commits_count'), ('team_metrics_daily', 'weekend_commits_count'), ('team_metrics_daily', 'after_hours_commit_ratio'), ('team_metrics_daily', 'weekend_commit_ratio'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'repo_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(1) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'repo_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM repo_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'user_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT u.repo_id AS repo_id, u.day AS day, u.rt AS rt,
            toString(u.repo_id) = UUIDNumToString(toFixedString(concat(substring(u.h, 1, 6), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 7, 1)), 15), 80)),
              substring(u.h, 8, 1), char(bitOr(bitAnd(reinterpretAsUInt8(substring(u.h, 9, 1)), 63), 128)), substring(u.h, 10, 7)), 16)) AS synth
          FROM (SELECT repo_id, author_email, day, argMax(retracted, computed_at) AS rt,
                  SHA1(concat(UUIDStringToNum('1b4e28ba-2fa1-11d2-883f-b9a761bde3fb'), any(org_id), '\x1F', author_email)) AS h
                FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id, author_email, day) AS u) AS k
    WHERE k.rt = 0 AND NOT k.synth GROUP BY k.repo_id
    UNION ALL
    SELECT 'commit_metrics' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id
    UNION ALL
    SELECT 'team_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND repo_id != '' GROUP BY repo_id
    UNION ALL
    SELECT 'ai_impact_metrics_daily' AS s_family, toString(repo_id) AS s_scope, min(day) AS s_sf, uniqExact(day) AS s_sd
    FROM ai_impact_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') GROUP BY repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'repo_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'user_metrics_daily', ['git_commits', 'git_pull_requests', 'git_pull_request_reviews'],
                     st.s_family = 'commit_metrics', ['git_commits'],
                     st.s_family = 'team_metrics_daily', ['git_commits'],
                     st.s_family = 'ai_impact_metrics_daily', ['git_pull_requests', 'git_pull_request_reviews'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'git_commits' AS r_raw, toString(repo_id) AS r_scope, min(toDate(committer_when)) AS f, toUInt8(1) AS present
    FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_requests' AS r_raw, toString(repo_id) AS r_scope, min(toDate(created_at)) AS f, toUInt8(1) AS present
    FROM git_pull_requests FINAL WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id
    UNION ALL
    SELECT 'git_pull_request_reviews' AS r_raw, toString(repo_id) AS r_scope, min(toDate(submitted_at)) AS f, toUInt8(1) AS present
    FROM git_pull_request_reviews WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(1) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id`

const f10Stmt2SHA256 = "e5f76ab96009f7a7bcb0a92ab2d0d7187337d154c541e40352a9b87ae9d8ec38"

const f10Stmt2 = `-- stmt2 CI PIPELINE families (scope = repo): FLOOR-13902-5 stmt2 split by shape (acp ruling (2)), this part = the families whose
--   raw is ci_pipeline_runs FINAL GROUP BY repo_id only: cicd (.finished), testops pipeline / release_confidence / quality_drag /
--   pipeline_stability (.started). Group keys = the org's repos.
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text per family). Raw: the FLOOR-13902-5 stmt2 arm text.
-- Cost gate k ci_pipeline_runs 2, cicd_metrics_daily 2 (+ ORG-1), every other table 1; f 2; s 1.
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(8 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('cicd_metrics_daily', 'org_id'), ('cicd_metrics_daily', 'repo_id'), ('cicd_metrics_daily', 'day'), ('cicd_metrics_daily', 'retracted'), ('cicd_metrics_daily', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 2, table = 'cicd_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (8 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(2) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'cicd_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM cicd_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_release_confidence' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_release_confidence
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_quality_drag' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_quality_drag
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    UNION ALL
    SELECT 'testops_pipeline_stability' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_pipeline_stability
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'cicd_metrics_daily', ['ci_pipeline_runs.finished'],
                     st.s_family = 'testops_pipeline_metrics_daily', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_release_confidence', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_quality_drag', ['ci_pipeline_runs.started'],
                     st.s_family = 'testops_pipeline_stability', ['ci_pipeline_runs.started'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'ci_pipeline_runs.finished' AS r_raw, toString(repo_id) AS r_scope, min(toDate(assumeNotNull(finished_at))) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND finished_at IS NOT NULL AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued') GROUP BY repo_id
    UNION ALL
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(2) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id`

const f10Stmt6SHA256 = "e79898153df573565ea2997a6402e22e6cbedc171a7368d7eb9182ffebf9caae"

const f10Stmt6 = `-- stmt6 TESTOPS COVERAGE family (scope = repo): FLOOR-13902-5 stmt2 split by shape (acp ruling (2)), this part =
--   testops_coverage_metrics_daily vs ci_pipeline_runs.started and coverage_snapshots (FINAL joined to ci_pipeline_runs FINAL on
--   (org_id, repo_id, run_id); the hash side = the org's runs).
-- Stored: newest row per (repo_id, day) not retracted (= FLOOR-13902-5 stmt2 text per family). Raw: the FLOOR-13902-5 stmt2 arm text.
-- Cost gate k ci_pipeline_runs 2 (.started + the join), testops_coverage_metrics_daily 2 (+ ORG-1), every other table 1; f 2; s 1.
-- Memory gate (acp ruling (3), PEAK-13902-8.md): mem_in = (U, the parts_columns rows read); U = the uncompressed bytes of the
--   columns the statement reads (every active part, every org: system.parts_columns, the named columns of each table; a
--   Compact part has no per-column size: it counts its whole data_uncompressed_bytes once, on its org_id row);
--   throwIf(6 x U + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE'), checked after the cost gate. The cost cap is x n_rep
--   (replicas, clusterAllReplicas('default', system.one)) and counts the parts_columns rows (2 x) and the n_rep rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('coverage_snapshots', 'org_id'), ('coverage_snapshots', 'repo_id'), ('coverage_snapshots', 'run_id'), ('coverage_snapshots', 'snapshot_id'), ('coverage_snapshots', 'last_synced'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS mem_in,
  (SELECT n_rep * (2 * intDiv(5 * (sum(marks * multiIf(table = 'ci_pipeline_runs', 2, table = 'testops_coverage_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (6 * tupleElement(mem_in, 1) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT o.stmt AS stmt, o.family AS family, o.raw_table AS raw_table,
  if(o.scope_full = 'org', 'org', substring(o.scope_full, 1, 8)) AS scope_id, o.raw_first_day AS raw_first_day,
  o.stored_first_day AS stored_first_day, o.stored_days AS stored_days, read_rows_cap,
  (SELECT uniqExact(org_id) FROM testops_coverage_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs,
  countIf(o.family != '_stmt') OVER () AS fam_rows,
  uniqExactIf(o.scope_full, o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_full,
  uniqExactIf(substring(o.scope_full, 1, 8), o.family != '_stmt' AND o.scope_full != 'org') OVER () AS scopes_cut,
  toString(now('UTC')) AS read_at, '{{FILL_ID}}' AS fill_id,
  toUInt64(0) AS gone_keys, toUInt64(0) AS gone_repos, 'none' AS gone_first_day, toUInt64(0) AS empty_repo_keys
FROM (
  SELECT toUInt8(6) AS stmt, p.p_family AS family, p.p_raw AS raw_table, p.p_scope AS scope_full,
    if(ifNull(r.present, 0) = 1, toString(r.f), 'none') AS raw_first_day, toString(p.p_sf) AS stored_first_day,
    toUInt64(p.p_sd) AS stored_days
  FROM (
    SELECT st.s_family AS p_family, st.s_scope AS p_scope, st.s_sf AS p_sf, st.s_sd AS p_sd, raw_name AS p_raw
    FROM (
    SELECT 'testops_coverage_metrics_daily' AS s_family, toString(k.repo_id) AS s_scope, min(k.day) AS s_sf, uniqExact(k.day) AS s_sd
    FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt FROM testops_coverage_metrics_daily
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  LEFT JOIN (
    SELECT 'ci_pipeline_runs.started' AS r_raw, toString(repo_id) AS r_scope, min(toDate(started_at)) AS f, toUInt8(1) AS present
    FROM ci_pipeline_runs FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted' GROUP BY repo_id
    UNION ALL
    SELECT 'coverage_snapshots' AS r_raw, toString(cs.c_repo) AS r_scope, min(toDate(pr.p_started)) AS f, toUInt8(1) AS present
    FROM (SELECT org_id AS c_org, repo_id AS c_repo, run_id AS c_run FROM coverage_snapshots FINAL WHERE startsWith(org_id, 'f0f0f0f0')) AS cs
    INNER JOIN (SELECT org_id AS p_org, repo_id AS p_repo, run_id AS p_run, started_at AS p_started FROM ci_pipeline_runs FINAL
                WHERE startsWith(org_id, 'f0f0f0f0')) AS pr ON pr.p_org = cs.c_org AND pr.p_repo = cs.c_repo AND pr.p_run = cs.c_run
    GROUP BY cs.c_repo
  ) AS r ON r.r_raw = p.p_raw AND r.r_scope = p.p_scope
  UNION ALL
  SELECT toUInt8(6) AS stmt, '_stmt' AS family, '_cap' AS raw_table, 'org' AS scope_full, 'none' AS raw_first_day,
    '{{FROM}}' AS stored_first_day, toUInt64(0) AS stored_days
) AS o
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY family, raw_table, scope_id`

// f11Sets = each FLOOR-13902-10 statement that FLOOR-13902-14 splits in hash parts (part p = parts[p]; hashes = the hash filters
// "% n = p" of one part outside its comments: the stored arms, the raw arms and the hashed u_part scans).
var f11Sets = []struct {
	ref, text string
	parts     []string
	hashes    int
}{
	{"f10stmt1", f10Stmt1, []string{"stmt1", "stmt20", "stmt21", "stmt22"}, 16},
	{"f10stmt2", f10Stmt2, []string{"stmt2", "stmt23", "stmt24", "stmt25", "stmt26", "stmt27", "stmt31", "stmt32", "stmt46", "stmt47"}, 13},
	{"f10stmt6", f10Stmt6, []string{"stmt6", "stmt28", "stmt29", "stmt30", "stmt33", "stmt34", "stmt35"}, 7},
}

// f11InSet: label is a hash part of a split set.
func f11InSet(label string) bool {
	for _, s := range f11Sets {
		for _, p := range s.parts {
			if p == label {
				return true
			}
		}
	}
	return false
}

// f6Size = SIZE-13902-8.sql (lane file) with the org prefix swapped (sha256 pinned): every gate's U and cap, read before Q-f1, in 7 calls.
const f6SizeSHA256 = "d1b30e0837ba165e87d3cc9ea67698d5080181ee3472b33da66bafd1f2461275"

const f6Size = `-- SIZE-13902-8: pre-read of CHAOS-13902 (card -40 / -39 s12 item 3 (a)). ClickHouse, SELECT only, numbers only. Lane l13902-38 (lead fcsup),
--   2026-12-03. Prod: NOT EXECUTED. Plan PLAN-13902-38-5.
-- Hunks vs SIZE-13902-7 a023e5886909 (pushed at #7152 db9f30f7c97e):
--   H1 this header block (NEW). H2 call 4 (the test-suite RUN parts): 20 parts (stmt5, stmt8..16, stmt36..45), % 20, k 22. Calls 1-3, 5-7
--      byte-equal to SIZE-13902-7. Prod order: call 6, call 7, then calls 1..5; STOP on the first non-success, no re-run.
--   SIZE out: 45 gate rows + 9 INFO rows = 54 rows.
-- SIZE-13902-7: pre-read of CHAOS-13902 (CARD-13902-recompute-39 s12 item 3 (a)). ClickHouse, SELECT only, numbers only. Lane l13902-38 (lead fcsup),
--   2026-12-03. Prod: NOT EXECUTED. Plan PLAN-13902-38-3 eec98c5da908 (acp READ OK).
-- Hunks vs SIZE-13902-5 72a80a25b809 (frozen; card -37 STOP at its call 6). SIZE-13902-6 2d80bd000efa = the argMax set, VOID; its header is not carried.
--   H1 this header block (NEW). Calls 1-4 (stmt1..stmt4): byte-equal to SIZE-13902-5.
--   H2 call 5 (rows stmt1, stmt20-22): k 6 -> 9 (FLOOR-13902-14 H3); else = SIZE-13902-5 call 5.
--   H3 calls 6 and 7 = the SIZE-13902-4 grouped-scan shape (one grouped scan per table of the set, ci_pipeline_runs included: the
--      FLOOR-13902-14 u_part, no META term) for 8 / 7 parts, k 15, + the SIZE-13902-5 INFO rows (one per table, META, every org; ORDER BY stmt,
--      u_kind). Own cost cap 3 x PC (pc_rows, u_whole, the INFO read) + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2; own memory gate
--      1 x u_whole + B. stmt_cap = the -14 part cap (no PC term; s 7 / 4 = 1 + the scans).
--   Prod order (card -39): call 6, call 7, then calls 1..5; STOP on the first non-success, no re-run.
-- WANT (pm, per call): EXACTLY its rows (+ the INFO rows of calls 6-7); EVERY margin_ok = 1 and cap_ok = 1; read_rows <= that call's read_rows_cap.
--   SIZE out: 35 gate rows + 9 INFO rows = 44 rows.
-- SIZE-13902-5: pre-read of CHAOS-13902 (CARD-13902-recompute-36 s12 item 3 (a)). ClickHouse, SELECT only, numbers only. Lane l13902-35 (lead fcsup),
--   2026-12-02. Prod: NOT EXECUTED.
-- Hunks vs SIZE-13902-4 1a3123fb1215 (never reported; its header follows as history):
--   H1 this header block (NEW). Calls 1-5 (stmt1..stmt5): byte-equal to SIZE-13902-4 (rows of FLOOR-13902-12 stmt7; stmt3, stmt17; stmt4, stmt18,
--      stmt19; the 10 run parts; stmt1, stmt20-22: their gates are byte-equal in FLOOR-13902-12).
--   H2 calls 6 and 7 (rows stmt2, stmt23-27 and stmt6, stmt28-30): u = mem_in.1 (ci_pipeline_runs WHOLE, META, = the FLOOR-13902-12 part gate)
--      + the grouped scans of the hashed tables only; stmt_cap = the -12 part cap (+ 2 x the mem_in parts_columns rows); k = the -12 K of the
--      set (stmt2 set 8, stmt6 set 5). Own cost cap n_rep x (3 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2) (PC reads: pc_rows, u_whole, mm; marks / PT of the
--      hashed tables); own memory gate 1 x u_whole + B, u_whole = the META bytes of the hashed tables.
-- WANT (pm, per call): as SIZE-13902-4: EXACTLY its rows; EVERY margin_ok = 1 and cap_ok = 1; read_rows <= that call's read_rows_cap; else STOP.
--   H3 (-12 INFO, lead 2026-12-02) calls 6 and 7 also print one INFO row per table of their set (6 / 3 rows: stmt 0, u_kind 'info:<table>', u = the
--      META bytes of the table's named columns, every org; no margin rule: u_limit 0, margin_ok 1, cap_ok 1); their sum = the FLOOR-13902-10 stmt2 / stmt6
--      gate U. A margin_ok 0 STOP at call 6 / 7 is the expected safe ending when ci_pipeline_runs holds most of u; the INFO rows tell which table
--      holds it (the -13 input). Rows ORDER BY stmt, u_kind (the INFO rows first). Own cost cap of calls 6-7: 4 x PC (pc_rows, u_whole, mm, the info read).
--      SIZE out: 30 gate rows + 9 INFO rows = 39 rows, 42 lines.
-- SIZE-13902-4: pre-read of CHAOS-13902 (CARD-13902-recompute-35 s12 item 3 (a): after the RECORD line and M1, before the QF1 fill, Q0 and
--   Q-f1). ClickHouse, SELECT only, numbers only (no id, no text of a row). Lane l13902-35 (lead fcsup), 2026-12-02. Prod: NOT EXECUTED.
-- Hunks vs SIZE-13902-3 d750edd04147 (frozen; its call 1 STOPPED on prod: margin_ok 0 for stmt1, stmt2, stmt6; card -35 s12):
--   H1 this header block (NEW), above the SIZE-13902-3 header (kept unchanged: history; its "4 calls", "19 rows" text is history).
--   H2 stmt1 (call 1) = SIZE-13902-3 call 1 with the stmt1, stmt2, stmt6 arms removed (those statements are split in hash parts in
--      FLOOR-13902-11): row stmt7 only (arm byte-equal); own cost cap n_rep x (2 x PC + 2 x P + 2) (a = 1 arm; was 5 x PC + 5 x P + 5).
--   stmt2, stmt3, stmt4 (calls 2, 3, 4): byte-equal to SIZE-13902-3 (their "of 4" text is history).
--   H3 NEW stmt5, stmt6, stmt7 (calls 5, 6, 7): the parts of FLOOR-13902-10 stmt1 (stmt1, stmt20-22), stmt2 (stmt2, stmt23-27), stmt6
--      (stmt6, stmt28-30), u_kind 'scan': u = the sum over the part's tables of sum(byteSize(the named columns)) of the org's rows of
--      that part (cityHash64(day) % N for a stored table, cityHash64(<key column>) % N for a raw table; every version, no FINAL, NO day
--      range: >= the FLOOR-13902-11 u_part of that part at any chunk), from ONE grouped scan per table (GROUP BY the part).
--      k = the part's K (6 / 8 / 6); stmt_cap = the part's read_rows_cap (FLOOR-13902-11 header: no PC term, k = -10 k + 1, s 9 / 7 / 4).
--      Own cost cap: n_rep x (2 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2) (pc_rows, u_whole; p_rows, scan_meta, pp; the scans:
--      marks / PT = the marks / active parts of the call's tables, one read each, no FINAL; n_rep + the part source). Own memory gate:
--      1 x u_whole + B, u_whole = the META bytes of the named columns of the call's tables (= the -10 gate U of that statement; the
--      grouped scans keep N keys with one sum each and stream the rows), as call 4.
-- Calls (file order; each its own call of the CH line form; the next call only after the one before is a success):
--   stmt1: row stmt7 (1). stmt2: rows stmt3, stmt17 (2). stmt3: rows stmt4, stmt18, stmt19 (3). stmt4: rows stmt5, stmt8, stmt9..stmt16
--   (10). stmt5: rows stmt1, stmt20, stmt21, stmt22 (4). stmt6: rows stmt2, stmt23..stmt27 (6). stmt7: rows stmt6, stmt28, stmt29,
--   stmt30 (4). Together 30 rows, stmt 1..30 each once.
-- WANT (pm, per call): EXACTLY its rows above; EVERY margin_ok = 1 and EVERY cap_ok = 1; the connector's "statistics: rows_read" <= that
--   call's read_rows_cap. Anything else = STOP before the next call, the QF1 fill, Q0 and Q-f1; tell acp, no re-run (card s12).
-- SIZE-13902-3: pre-read of CHAOS-13902 (CARD-13902-recompute-33 s12 item 3 (a): after the RECORD line and M1, before the QF1 fill, Q0 and
--   Q-f1). ClickHouse, SELECT only, numbers only (no id, no text of a row). = SIZE-13902-2 172eb5e7f4b6 (frozen; ONE statement of 43,563
--   chars: the card -32 call ended "Internal server error" 2031-01-02, no rows) split in FOUR statements, one per connector call, each <= 14,000
--   sent chars (acp ruling on card -32: one statement per call, each with its own cost gate + memory gate, run in order, STOP on the first
--   non-success). The sent text of a statement = from its '-- stmtN ' line to the first line after it that does not start with '--' and
--   ends in ';' (card CH line form; comment lines are sent). Lane l13902-33 (lead fcsup), 2031-01-02. Prod: NOT EXECUTED. CI exec:
--   EXEC-PROOF-FLOOR-13902-10.md (every row = the Go derivation of that statement's gate; the rows of the SIZE-13902-2 statements
--   that FLOOR-13902-10 keeps byte-equal (stmt1, stmt2, stmt5..stmt16) = the SIZE-13902-2 rows: u, k, u_limit, margin_ok, stmt_cap, cap_ok).
-- What: one row per data statement of FLOOR-13902-10.sql (stmt1..stmt19), the SIZE-13902-2 output columns and row rule:
--   u_kind 'meta' (stmt1, stmt2, stmt3, stmt4, stmt6, stmt7, stmt17, stmt18, stmt19): u = the U the memory gate of that statement reads (the
--   same parts_columns sumIf: every org, the named columns; a Compact part counts its whole data_uncompressed_bytes once); stmt3, stmt4,
--   stmt17, stmt18, stmt19 = the FLOOR-13902-10 part gates (FLOOR-13902-9 stmt3 / stmt4 split: their rows are new, not SIZE-13902-2 rows).
--   u_kind 'scan' (the 10 test-suite parts stmt5, stmt8, stmt9..stmt16, part p = 0..9): u = mem_in.1 (testops_test_metrics_daily) + the
--   part's u_part from ONE grouped scan of test_suite_results (sum(byteSize(the 11 columns)) per cityHash64(run_id) % 10, the org's rows,
--   every version, no FINAL = the u_part expression of each part; a part with no row = 0). SIZE-13902-2 had 10 arms with the same mm / pp
--   text; here ONE arm crosses them with the parts 0..9 (stmt = [5, 8, 9, .., 16][part + 1]): the same values.
--   k = the K of that gate; u_limit = intDiv(1073741824 - 402653184 - 1, k); margin_ok = (u < 0.8 x u_limit); stmt_cap = that statement's
--   read_rows_cap (n_rep x (f x ceil(1.25 x (sum(marks x k) x 8192 + P)) + (1 + s) x (2P + 1) + 2 x PC + 1), FLOOR-13902-10 header);
--   cap_ok = (stmt_cap < 20000000). read_rows_cap = the cap of THIS SIZE statement (below). read_at = server now (UTC).
-- Calls (file order; each its own call of the CH line form; the next call only after the one before is a success):
--   stmt1: rows stmt1, stmt2, stmt6, stmt7 (4 rows). stmt2: rows stmt3, stmt17 (2). stmt3: rows stmt4, stmt18, stmt19 (3).
--   stmt4: rows stmt5, stmt8, stmt9..stmt16 (10; the grouped scan). Together 19 rows, stmt 1..19 each once.
-- WANT (pm, per call): EXACTLY its rows above; EVERY margin_ok = 1 and EVERY cap_ok = 1; the connector's "statistics: rows_read" <= that call's
--   read_rows_cap. More or fewer rows, any margin_ok 0, any cap_ok 0, read_rows > read_rows_cap, STOP-COST-GATE, STOP-MEM-GATE, a SQL error,
--   an "Internal server error" or a 30 s timeout = STOP before the next call, the QF1 fill, Q0 and Q-f1; tell acp, no re-run (card s12).
--   u_ratio = u / u_limit, INFO.
-- Cost gate (own, in each statement; the cap counts every read of that statement): PC = the parts_columns rows of the database (pc_rows),
--   P = the parts rows of the database (p_rows), each a bound of one read of system.parts_columns / system.parts; + 1 row per system.one read
--   and per one-row arm join. stmt1-3 ('meta', a arms): read_rows_cap = n_rep x ((a + 1) x PC + (a + 1) x P + a + 1) (pc_rows, p_rows and
--   each arm's mm + pp reads). stmt4 ('scan'): n_rep x (3 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2) (pc_rows, u_whole, mm; p_rows,
--   tsr_meta, pp; the grouped scan: marks / PT = the marks / active parts of test_suite_results, at most marks x 8192 + PT rows, one read, no
--   FINAL, 1.25 = the margin for parts added between the gate and the read; n_rep + the parts row source). throwIf(read_rows_cap >= 20000000,
--   'STOP-COST-GATE') before every other read.
-- Memory gate (own, after the cost gate, before the arms / the scan; no SET, no SETTINGS):
--   stmt1-3 read system tables only (no data table): each arm streams one parts_columns sumIf + count() and one parts sum + count() (no
--   group key, no sort, no join of data); bound = 1024 x (PC + P) + B (1 KiB per system row read: the row of a parts_columns / parts
--   block; B = 402653184): throwIf(1024 x (pc_rows + p_rows) + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE') (runs while
--   PC + P < 655,360). CI: peak <= bound at every size.
--   stmt4 (= SIZE-13902-2): the grouped scan keeps 10 group keys with one sum each and streams the rows (no FINAL, no sort, no join of data);
--   bound = 1 x u_whole + B, u_whole = the parts_columns bytes of the 11 columns it reads (every org, every active part, a Compact part counts
--   once): throwIf(1 x u_whole + 402653184 >= 1 GiB OR max_threads > 16, 'STOP-MEM-GATE') (CI: peak <= u_whole + B at every size).

-- stmt1 SIZE call 1 of 7: row stmt7 of FLOOR-13902-11 (= SIZE-13902-3 call 1 without the stmt1, stmt2, stmt6 arms: those statements are split
--   in hash parts, their rows are calls 5-7). System tables only. Cost cap n_rep x (2 x PC + 2 x P + 2); memory gate 1024 x (PC + P) + B. WANT 1 row.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT n_rep * (2 * pc_rows + 2 * p_rows + 2)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (1024 * (pc_rows + p_rows) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, intDiv(1073741824 - 402653184 - 1, s.k) AS u_limit,
  round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4) AS u_ratio, toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k)) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(7) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 2 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('deploy_metrics_daily', 'org_id'), ('deploy_metrics_daily', 'repo_id'), ('deploy_metrics_daily', 'day'), ('deploy_metrics_daily', 'retracted'), ('deploy_metrics_daily', 'computed_at'), ('deployments', 'org_id'), ('deployments', 'repo_id'), ('deployments', 'deployment_id'), ('deployments', 'last_synced'), ('deployments', 'status'), ('deployments', 'deployed_at'), ('deployments', 'finished_at'), ('deployments', 'started_at'), ('operational_incidents', 'org_id'), ('operational_incidents', 'id'), ('operational_incidents', 'source_revision'), ('operational_incidents', 'source_conflict_key'), ('operational_incidents', 'ingest_revision'), ('operational_incidents', 'is_deleted'), ('operational_incidents', 'started_at'), ('repo_change_failure_daily', 'org_id'), ('repo_change_failure_daily', 'repo_id'), ('repo_change_failure_daily', 'day')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('deploy_metrics_daily', 'deployments', 'operational_incidents', 'repo_change_failure_daily') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'deploy_metrics_daily', 2, table = 'deployments', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('deploy_metrics_daily', 'deployments', 'operational_incidents', 'repo_change_failure_daily') AND cost_gate = 0) AS pp
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt;

-- stmt2 SIZE call 2 of 4: rows stmt3, stmt17 of FLOOR-13902-10 (FLOOR-13902-9 stmt3 parts 1 and 2: their part gates). System tables only.
--   Cost cap n_rep x (3 x PC + 3 x P + 3); memory gate 1024 x (PC + P) + B (file header). WANT 2 rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT n_rep * (3 * pc_rows + 3 * p_rows + 3)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (1024 * (pc_rows + p_rows) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, intDiv(1073741824 - 402653184 - 1, s.k) AS u_limit,
  round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4) AS u_ratio, toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k)) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(3) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 2 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('estimate_coverage_metrics_daily', 'org_id'), ('estimate_coverage_metrics_daily', 'day'), ('ic_landscape_rolling_30d', 'org_id'), ('ic_landscape_rolling_30d', 'repo_id'), ('ic_landscape_rolling_30d', 'team_id'), ('ic_landscape_rolling_30d', 'map_name'), ('ic_landscape_rolling_30d', 'identity_id'), ('ic_landscape_rolling_30d', 'as_of_day'), ('ic_landscape_rolling_30d', 'computed_at'), ('ic_landscape_rolling_30d', 'x_raw'), ('ic_landscape_rolling_30d', 'y_raw'), ('ic_landscape_rolling_30d', 'x_norm'), ('ic_landscape_rolling_30d', 'y_norm'), ('ic_landscape_rolling_30d', 'churn_loc_30d'), ('ic_landscape_rolling_30d', 'delivery_units_30d'), ('ic_landscape_rolling_30d', 'wip_max_30d'), ('ic_landscape_rolling_30d', 'cycle_p50_30d_hours'), ('issue_type_metrics_daily', 'org_id'), ('issue_type_metrics_daily', 'day'), ('team_cognitive_load_daily', 'org_id'), ('team_cognitive_load_daily', 'day'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_item_completion_daily', 'org_id'), ('work_item_completion_daily', 'day'), ('work_item_measure_capability', 'org_id'), ('work_item_measure_capability', 'provider'), ('work_item_measure_capability', 'measure'), ('work_item_measure_capability', 'window_end'), ('work_item_measure_capability', 'item_count'), ('work_item_measure_capability', 'computed_at'), ('work_item_metrics_daily', 'org_id'), ('work_item_metrics_daily', 'day'), ('work_item_state_durations_daily', 'org_id'), ('work_item_state_durations_daily', 'day'), ('work_item_user_metrics_daily', 'org_id'), ('work_item_user_metrics_daily', 'provider'), ('work_item_user_metrics_daily', 'work_scope_id'), ('work_item_user_metrics_daily', 'user_identity'), ('work_item_user_metrics_daily', 'day'), ('work_item_user_metrics_daily', 'row_view'), ('work_item_user_metrics_daily', 'retracted'), ('work_item_user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'issue_type_metrics_daily', 'team_cognitive_load_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'user_metrics_daily', 3, table = 'work_item_user_metrics_daily', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('estimate_coverage_metrics_daily', 'ic_landscape_rolling_30d', 'issue_type_metrics_daily', 'team_cognitive_load_daily', 'user_metrics_daily', 'work_item_completion_daily', 'work_item_measure_capability', 'work_item_metrics_daily', 'work_item_state_durations_daily', 'work_item_user_metrics_daily', 'work_items') AND cost_gate = 0) AS pp
  UNION ALL
  SELECT toUInt8(17) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 2 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_attribution', 'org_id'), ('ai_attribution', 'provider'), ('ai_attribution', 'subject_type'), ('ai_attribution', 'repo_id'), ('ai_attribution', 'subject_id'), ('ai_attribution', 'source'), ('ai_attribution', 'computed_at'), ('ai_attribution', 'confidence'), ('ai_attribution', 'superseded_by'), ('ai_attribution', 'observed_at'), ('ai_governance_coverage_daily', 'org_id'), ('ai_governance_coverage_daily', 'day'), ('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('compounding_risk_daily', 'org_id'), ('compounding_risk_daily', 'scope'), ('compounding_risk_daily', 'day'), ('incident_metrics_daily', 'org_id'), ('incident_metrics_daily', 'repo_id'), ('incident_metrics_daily', 'day'), ('incident_metrics_daily', 'retracted'), ('incident_metrics_daily', 'computed_at'), ('operational_incidents', 'org_id'), ('operational_incidents', 'id'), ('operational_incidents', 'source_revision'), ('operational_incidents', 'source_conflict_key'), ('operational_incidents', 'ingest_revision'), ('operational_incidents', 'is_deleted'), ('operational_incidents', 'started_at'), ('repo_complexity_daily', 'org_id'), ('repo_complexity_daily', 'day'), ('repo_metrics_daily', 'org_id'), ('repo_metrics_daily', 'repo_id'), ('repo_metrics_daily', 'day'), ('repo_metrics_daily', 'retracted'), ('repo_metrics_daily', 'computed_at'), ('team_complexity_daily', 'org_id'), ('team_complexity_daily', 'day'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'incident_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_complexity_daily', 'user_metrics_daily') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('ai_attribution', 'ai_governance_coverage_daily', 'ai_impact_metrics_daily', 'compounding_risk_daily', 'incident_metrics_daily', 'operational_incidents', 'repo_complexity_daily', 'repo_metrics_daily', 'team_complexity_daily', 'user_metrics_daily') AND cost_gate = 0) AS pp
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt;

-- stmt3 SIZE call 3 of 4: rows stmt4, stmt18, stmt19 of FLOOR-13902-10 (FLOOR-13902-9 stmt4 parts 1 and 2, stmt3 part 3: their part gates).
--   System tables only. Cost cap n_rep x (4 x PC + 4 x P + 4); memory gate 1024 x (PC + P) + B (file header). WANT 3 rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT n_rep * (4 * pc_rows + 4 * p_rows + 4)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf(cost_gate = 0 AND (1024 * (pc_rows + p_rows) + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, intDiv(1073741824 - 402653184 - 1, s.k) AS u_limit,
  round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4) AS u_ratio, toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k)) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(4) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (1 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 4 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('repos', 'org_id'), ('repos', 'id'), ('team_metrics_daily', 'org_id'), ('team_metrics_daily', 'team_id'), ('team_metrics_daily', 'repo_id'), ('team_metrics_daily', 'day'), ('team_metrics_daily', 'computed_at'), ('team_metrics_daily', 'commits_count'), ('team_metrics_daily', 'after_hours_commits_count'), ('team_metrics_daily', 'weekend_commits_count'), ('team_metrics_daily', 'after_hours_commit_ratio'), ('team_metrics_daily', 'weekend_commit_ratio'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'work_items') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'repos', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'repos', 'team_metrics_daily', 'work_items') AND cost_gate = 0) AS pp
  UNION ALL
  SELECT toUInt8(18) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 2 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_benchmark_insights', 'org_id'), ('testops_benchmark_insights', 'insight_id'), ('testops_benchmark_insights', 'period_end'), ('testops_benchmark_insights', 'retracted'), ('testops_benchmark_insights', 'computed_at'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_maturity_bands', 'org_id'), ('testops_maturity_bands', 'metric_name'), ('testops_maturity_bands', 'scope_type'), ('testops_maturity_bands', 'scope_key'), ('testops_maturity_bands', 'period_end'), ('testops_maturity_bands', 'retracted'), ('testops_maturity_bands', 'computed_at'), ('testops_metric_anomalies', 'org_id'), ('testops_metric_anomalies', 'metric_name'), ('testops_metric_anomalies', 'scope_type'), ('testops_metric_anomalies', 'scope_key'), ('testops_metric_anomalies', 'anomaly_type'), ('testops_metric_anomalies', 'day'), ('testops_metric_anomalies', 'retracted'), ('testops_metric_anomalies', 'computed_at'), ('testops_metric_baselines', 'org_id'), ('testops_metric_baselines', 'metric_name'), ('testops_metric_baselines', 'scope_type'), ('testops_metric_baselines', 'scope_key'), ('testops_metric_baselines', 'rolling_window_days'), ('testops_metric_baselines', 'period_end'), ('testops_metric_baselines', 'retracted'), ('testops_metric_baselines', 'computed_at'), ('testops_metric_correlations', 'org_id'), ('testops_metric_correlations', 'metric_name'), ('testops_metric_correlations', 'paired_metric_name'), ('testops_metric_correlations', 'scope_type'), ('testops_metric_correlations', 'scope_key'), ('testops_metric_correlations', 'period_end'), ('testops_metric_correlations', 'retracted'), ('testops_metric_correlations', 'computed_at'), ('testops_period_comparisons', 'org_id'), ('testops_period_comparisons', 'metric_name'), ('testops_period_comparisons', 'scope_type'), ('testops_period_comparisons', 'scope_key'), ('testops_period_comparisons', 'comparison_period_end'), ('testops_period_comparisons', 'current_period_end'), ('testops_period_comparisons', 'retracted'), ('testops_period_comparisons', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('testops_benchmark_insights', 'testops_coverage_metrics_daily', 'testops_maturity_bands', 'testops_metric_anomalies', 'testops_metric_baselines', 'testops_metric_correlations', 'testops_period_comparisons', 'testops_pipeline_metrics_daily', 'testops_test_metrics_daily', 'user_metrics_daily') AND cost_gate = 0) AS pp
  UNION ALL
  SELECT toUInt8(19) AS stmt, toUInt64(6) AS k, 'meta' AS u_kind, toUInt64(tupleElement(mm.mem_in, 1)) AS u,
    n_rep * (1 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 4 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('repos', 'org_id'), ('repos', 'id'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at'), ('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'), ('work_items', 'org_id'), ('work_items', 'repo_id'), ('work_items', 'work_item_id'), ('work_items', 'last_synced'), ('work_items', 'created_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('repos', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'repos', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('repos', 'testops_coverage_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence', 'testops_test_metrics_daily', 'user_metrics_daily', 'work_items') AND cost_gate = 0) AS pp
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt;

-- stmt4 SIZE call 4 of 7: rows stmt5, stmt8, stmt9..stmt16, stmt36..stmt45 of FLOOR-13902-15 (the 20 test-suite RUN parts, part 0..19). System
--   tables + ONE gated grouped scan of test_suite_results (GROUP BY cityHash64(run_id) % 20). k 22 (-15; was 16). Cost cap n_rep x (3 x PC + 3 x P +
--   ceil(1.25 x (marks x 8192 + PT)) + 2); memory gate 1 x u_whole + B (file header). WANT 20 rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT (sum(marks), count()) FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results') AS tsr_meta,
  (SELECT n_rep * (3 * pc_rows + 3 * p_rows + intDiv(5 * (tupleElement(tsr_meta, 1) * 8192 + tupleElement(tsr_meta, 2)) + 3, 4) + 2)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('test_suite_results', 'org_id'), ('test_suite_results', 'repo_id'), ('test_suite_results', 'run_id'), ('test_suite_results', 'suite_id'), ('test_suite_results', 'last_synced'), ('test_suite_results', 'report_slot'), ('test_suite_results', 'run_attempt'), ('test_suite_results', 'retracted'), ('test_suite_results', 'legacy_suite_ids'), ('test_suite_results', 'started_at'), ('test_suite_results', 'finished_at'))))
     FROM system.parts_columns WHERE database = currentDatabase() AND table = 'test_suite_results' AND cost_gate = 0) AS u_whole,
  (SELECT throwIf(cost_gate = 0 AND (1 * u_whole + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(run_id) % 20 AS h, sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) AS u FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_parts
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, intDiv(1073741824 - 402653184 - 1, s.k) AS u_limit,
  round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4) AS u_ratio, toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k)) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(arrayElement([5, 8, 9, 10, 11, 12, 13, 14, 15, 16, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45], x.part + 1)) AS stmt, toUInt64(22) AS k, 'scan' AS u_kind,
    toUInt64(tupleElement(mm.mem_in, 1) + arraySum(arrayMap(y -> if(tupleElement(y, 1) = x.part, tupleElement(y, 2), 0), u_parts))) AS u,
    n_rep * (1 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 3 * (2 * pp.p + 1) + 2 * tupleElement(mm.mem_in, 2) + 1) AS stmt_cap
  FROM (SELECT arrayJoin(range(20)) AS part) AS x
  CROSS JOIN (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count()) AS mem_in
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily') AND cost_gate = 0) AS mm
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'test_suite_results', 3, table = 'testops_test_metrics_daily', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('test_suite_results', 'testops_test_metrics_daily') AND cost_gate = 0) AS pp
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt;

-- stmt5 SIZE call 5 of 7: rows stmt1, stmt20, stmt21, stmt22 of FLOOR-13902-14 (the 4 hash parts of FLOOR-13902-10 stmt1, part 0..3). System
--   tables + ONE gated grouped scan of each of its 8 tables (the org's rows, every version, no FINAL, no day range: >= the part's
--   FLOOR u_part at any chunk). k 9 (-14; was 6). Cost cap n_rep x (2 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2); memory gate 1 x u_whole + B. WANT 4 rows.
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT (sum(marks), count()) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily')) AS scan_meta,
  (SELECT n_rep * (2 * pc_rows + 3 * p_rows + intDiv(5 * (tupleElement(scan_meta, 1) * 8192 + tupleElement(scan_meta, 2)) + 3, 4) + 2)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ai_impact_metrics_daily', 'org_id'), ('ai_impact_metrics_daily', 'team_id'), ('ai_impact_metrics_daily', 'repo_id'), ('ai_impact_metrics_daily', 'work_type'), ('ai_impact_metrics_daily', 'attribution_bucket'), ('ai_impact_metrics_daily', 'day'), ('ai_impact_metrics_daily', 'computed_at'), ('ai_impact_metrics_daily', 'prs_total'), ('ai_impact_metrics_daily', 'prs_merged'), ('ai_impact_metrics_daily', 'ai_assisted_prs'), ('ai_impact_metrics_daily', 'agent_created_prs'), ('ai_impact_metrics_daily', 'human_prs'), ('ai_impact_metrics_daily', 'unknown_prs'), ('ai_impact_metrics_daily', 'agent_created_pr_count'), ('ai_impact_metrics_daily', 'rework_prs'), ('ai_impact_metrics_daily', 'followup_commits_count'), ('ai_impact_metrics_daily', 'revert_prs'), ('ai_impact_metrics_daily', 'incidents_count'), ('ai_impact_metrics_daily', 'test_gap_prs'), ('ai_impact_metrics_daily', 'leverage_prs_component'), ('ai_impact_metrics_daily', 'ai_assisted_pr_ratio'), ('ai_impact_metrics_daily', 'cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'baseline_cycle_time_avg_hours'), ('ai_impact_metrics_daily', 'ai_cycle_time_delta_hours'), ('ai_impact_metrics_daily', 'reviews_per_pr'), ('ai_impact_metrics_daily', 'baseline_reviews_per_pr'), ('ai_impact_metrics_daily', 'ai_review_amplification'), ('ai_impact_metrics_daily', 'changes_requested_per_pr'), ('ai_impact_metrics_daily', 'rework_drag_rate'), ('ai_impact_metrics_daily', 'revert_rate'), ('ai_impact_metrics_daily', 'incident_drag_rate'), ('ai_impact_metrics_daily', 'test_gap_rate'), ('ai_impact_metrics_daily', 'leverage_cycle_time_component'), ('ai_impact_metrics_daily', 'leverage_review_component'), ('ai_impact_metrics_daily', 'leverage_rework_component'), ('ai_impact_metrics_daily', 'leverage_test_component'), ('ai_impact_metrics_daily', 'leverage_incident_component'), ('commit_metrics', 'org_id'), ('commit_metrics', 'repo_id'), ('commit_metrics', 'day'), ('git_commits', 'org_id'), ('git_commits', 'repo_id'), ('git_commits', 'hash'), ('git_commits', 'last_synced'), ('git_commits', 'committer_when'), ('git_pull_request_reviews', 'org_id'), ('git_pull_request_reviews', 'repo_id'), ('git_pull_request_reviews', 'submitted_at'), ('git_pull_requests', 'org_id'), ('git_pull_requests', 'repo_id'), ('git_pull_requests', 'number'), ('git_pull_requests', 'last_synced'), ('git_pull_requests', 'created_at'), ('repo_metrics_daily', 'org_id'), ('repo_metrics_daily', 'repo_id'), ('repo_metrics_daily', 'day'), ('repo_metrics_daily', 'retracted'), ('repo_metrics_daily', 'computed_at'), ('team_metrics_daily', 'org_id'), ('team_metrics_daily', 'team_id'), ('team_metrics_daily', 'repo_id'), ('team_metrics_daily', 'day'), ('team_metrics_daily', 'computed_at'), ('team_metrics_daily', 'commits_count'), ('team_metrics_daily', 'after_hours_commits_count'), ('team_metrics_daily', 'weekend_commits_count'), ('team_metrics_daily', 'after_hours_commit_ratio'), ('team_metrics_daily', 'weekend_commit_ratio'), ('user_metrics_daily', 'org_id'), ('user_metrics_daily', 'repo_id'), ('user_metrics_daily', 'author_email'), ('user_metrics_daily', 'day'), ('user_metrics_daily', 'retracted'), ('user_metrics_daily', 'computed_at'))))
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily') AND cost_gate = 0) AS u_whole,
  (SELECT throwIf(cost_gate = 0 AND (1 * u_whole + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 4 AS h, sum(byteSize(org_id, team_id, repo_id, work_type, attribution_bucket, day, computed_at, prs_total, prs_merged, ai_assisted_prs, agent_created_prs, human_prs, unknown_prs, agent_created_pr_count, rework_prs, followup_commits_count, revert_prs, incidents_count, test_gap_prs, leverage_prs_component, ai_assisted_pr_ratio, cycle_time_avg_hours, baseline_cycle_time_avg_hours, ai_cycle_time_delta_hours, reviews_per_pr, baseline_reviews_per_pr, ai_review_amplification, changes_requested_per_pr, rework_drag_rate, revert_rate, incident_drag_rate, test_gap_rate, leverage_cycle_time_component, leverage_review_component, leverage_rework_component, leverage_test_component, leverage_incident_component)) AS u FROM ai_impact_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t1,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 4 AS h, sum(byteSize(org_id, repo_id, day)) AS u FROM commit_metrics
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t2,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(hash) % 4 AS h, sum(byteSize(org_id, repo_id, hash, last_synced, committer_when)) AS u FROM git_commits
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t3,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(submitted_at) % 4 AS h, sum(byteSize(org_id, repo_id, submitted_at)) AS u FROM git_pull_request_reviews
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t4,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(number) % 4 AS h, sum(byteSize(org_id, repo_id, number, last_synced, created_at)) AS u FROM git_pull_requests
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t5,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 4 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM repo_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t6,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 4 AS h, sum(byteSize(org_id, team_id, repo_id, day, computed_at, commits_count, after_hours_commits_count, weekend_commits_count, after_hours_commit_ratio, weekend_commit_ratio)) AS u FROM team_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t7,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 4 AS h, sum(byteSize(org_id, repo_id, author_email, day, retracted, computed_at)) AS u FROM user_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t8
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, intDiv(1073741824 - 402653184 - 1, s.k) AS u_limit,
  round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4) AS u_ratio, toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k)) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(arrayElement([1, 20, 21, 22], x.part + 1)) AS stmt, toUInt64(9) AS k, 'scan' AS u_kind,
    toUInt64(arraySum(arrayMap(y -> if(tupleElement(y, 1) = x.part, tupleElement(y, 2), 0), arrayConcat(u_t1, u_t2, u_t3, u_t4, u_t5, u_t6, u_t7, u_t8)))) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 10 * (2 * pp.p + 1) + 1) AS stmt_cap
  FROM (SELECT arrayJoin(range(4)) AS part) AS x
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'ai_impact_metrics_daily', 2, table = 'commit_metrics', 2, table = 'git_commits', 2, table = 'git_pull_request_reviews', 2, table = 'git_pull_requests', 2, table = 'repo_metrics_daily', 3, table = 'team_metrics_daily', 2, table = 'user_metrics_daily', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('ai_impact_metrics_daily', 'commit_metrics', 'git_commits', 'git_pull_request_reviews', 'git_pull_requests', 'repo_metrics_daily', 'team_metrics_daily', 'user_metrics_daily') AND cost_gate = 0) AS pp
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt;

-- stmt6 SIZE call 6 of 7: rows stmt2, stmt23, stmt24, stmt25, stmt26, stmt27, stmt31, stmt32 of FLOOR-13902-14 (the 8 hash parts of FLOOR-13902-10 stmt2,
--   part 0..7). System tables + ONE gated grouped scan of each of its 6 tables incl. ci_pipeline_runs (the org's rows, every version, no FINAL,
--   no day range: >= the part's FLOOR-13902-14 u_part at any chunk). k 15. Cost cap n_rep x (3 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2)
--   (PC reads: pc_rows, u_whole, the INFO read); memory gate 1 x u_whole + B, u_whole = the META bytes of its 6 tables. WANT 8 rows
--   + 6 INFO rows (stmt 0, k 0, u_kind 'info:<table>', u = the META bytes of that table's named columns, every org; u_limit 0, u_ratio 0,
--   margin_ok 1, cap_ok 1, stmt_cap 0: NO margin rule; their sum = the FLOOR-13902-10 stmt2 gate U).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT (sum(marks), count()) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS scan_meta,
  (SELECT n_rep * (3 * pc_rows + 3 * p_rows + intDiv(5 * (tupleElement(scan_meta, 1) * 8192 + tupleElement(scan_meta, 2)) + 3, 4) + 2)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('cicd_metrics_daily', 'org_id'), ('cicd_metrics_daily', 'repo_id'), ('cicd_metrics_daily', 'day'), ('cicd_metrics_daily', 'retracted'), ('cicd_metrics_daily', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at'))))
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence') AND cost_gate = 0) AS u_whole,
  (SELECT throwIf(cost_gate = 0 AND (1 * u_whole + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(run_id) % 8 AS h, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS u FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t1,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 8 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t2,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 8 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t3,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 8 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t4,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 8 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t5,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 8 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t6
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, if(s.k = 0, 0, intDiv(1073741824 - 402653184 - 1, s.k)) AS u_limit,
  if(s.k = 0, 0, round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4)) AS u_ratio, if(s.k = 0, toUInt8(1), toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k))) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(arrayElement([2, 23, 24, 25, 26, 27, 31, 32], x.part + 1)) AS stmt, toUInt64(15) AS k, 'scan' AS u_kind,
    toUInt64(arraySum(arrayMap(y -> if(tupleElement(y, 1) = x.part, tupleElement(y, 2), 0), arrayConcat(u_t1, u_t2, u_t3, u_t4, u_t5, u_t6)))) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 8 * (2 * pp.p + 1) + 1) AS stmt_cap
  FROM (SELECT arrayJoin(range(8)) AS part) AS x
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence') AND cost_gate = 0) AS pp
  UNION ALL
  SELECT toUInt8(0) AS stmt, toUInt64(0) AS k, concat('info:', it.t) AS u_kind,
    toUInt64(arraySum(arrayMap(y -> if(tupleElement(y, 1) = it.t, tupleElement(y, 2), 0), tw.tu))) AS u, toUInt64(0) AS stmt_cap
  FROM (SELECT arrayJoin(['ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence']) AS t) AS it
  CROSS JOIN (SELECT groupArray((w.table, w.u)) AS tu FROM (SELECT table, sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('cicd_metrics_daily', 'org_id'), ('cicd_metrics_daily', 'repo_id'), ('cicd_metrics_daily', 'day'), ('cicd_metrics_daily', 'retracted'), ('cicd_metrics_daily', 'computed_at'), ('testops_pipeline_metrics_daily', 'org_id'), ('testops_pipeline_metrics_daily', 'repo_id'), ('testops_pipeline_metrics_daily', 'day'), ('testops_pipeline_metrics_daily', 'retracted'), ('testops_pipeline_metrics_daily', 'computed_at'), ('testops_pipeline_stability', 'org_id'), ('testops_pipeline_stability', 'repo_id'), ('testops_pipeline_stability', 'day'), ('testops_pipeline_stability', 'retracted'), ('testops_pipeline_stability', 'computed_at'), ('testops_quality_drag', 'org_id'), ('testops_quality_drag', 'repo_id'), ('testops_quality_drag', 'day'), ('testops_quality_drag', 'retracted'), ('testops_quality_drag', 'computed_at'), ('testops_release_confidence', 'org_id'), ('testops_release_confidence', 'repo_id'), ('testops_release_confidence', 'day'), ('testops_release_confidence', 'retracted'), ('testops_release_confidence', 'computed_at')))) AS u
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence') AND cost_gate = 0 GROUP BY table) AS w) AS tw
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt, u_kind;



-- stmt7 SIZE call 7 of 7: rows stmt6, stmt28, stmt29, stmt30, stmt33, stmt34, stmt35 of FLOOR-13902-14 (the 7 hash parts of FLOOR-13902-10 stmt6,
--   part 0..6). System tables + ONE gated grouped scan of each of its 3 tables incl. ci_pipeline_runs (the org's rows, every version, no FINAL,
--   no day range: >= the part's FLOOR-13902-14 u_part at any chunk). k 15. Cost cap n_rep x (3 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2)
--   (PC reads: pc_rows, u_whole, the INFO read); memory gate 1 x u_whole + B, u_whole = the META bytes of its 3 tables. WANT 7 rows
--   + 3 INFO rows (stmt 0, k 0, u_kind 'info:<table>', u = the META bytes of that table's named columns, every org; u_limit 0, u_ratio 0,
--   margin_ok 1, cap_ok 1, stmt_cap 0: NO margin rule; their sum = the FLOOR-13902-10 stmt6 gate U).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()) AS pc_rows,
  (SELECT count() FROM system.parts WHERE database = currentDatabase()) AS p_rows,
  (SELECT (sum(marks), count()) FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS scan_meta,
  (SELECT n_rep * (3 * pc_rows + 3 * p_rows + intDiv(5 * (tupleElement(scan_meta, 1) * 8192 + tupleElement(scan_meta, 2)) + 3, 4) + 2)) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('coverage_snapshots', 'org_id'), ('coverage_snapshots', 'repo_id'), ('coverage_snapshots', 'run_id'), ('coverage_snapshots', 'snapshot_id'), ('coverage_snapshots', 'last_synced'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at'))))
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily') AND cost_gate = 0) AS u_whole,
  (SELECT throwIf(cost_gate = 0 AND (1 * u_whole + 402653184 >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(run_id) % 7 AS h, sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) AS u FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t1,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(run_id) % 7 AS h, sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) AS u FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t2,
  (SELECT groupArray((g.h, g.u)) FROM (SELECT cityHash64(day) % 7 AS h, sum(byteSize(org_id, repo_id, day, retracted, computed_at)) AS u FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0 GROUP BY h) AS g) AS u_t3
SELECT s.stmt AS stmt, s.k AS k, s.u_kind AS u_kind, s.u AS u, if(s.k = 0, 0, intDiv(1073741824 - 402653184 - 1, s.k)) AS u_limit,
  if(s.k = 0, 0, round(s.u / intDiv(1073741824 - 402653184 - 1, s.k), 4)) AS u_ratio, if(s.k = 0, toUInt8(1), toUInt8(s.u * 5 < 4 * intDiv(1073741824 - 402653184 - 1, s.k))) AS margin_ok,
  s.stmt_cap AS stmt_cap, toUInt8(s.stmt_cap < 20000000) AS cap_ok, read_rows_cap, toString(now('UTC')) AS read_at
FROM (
  SELECT toUInt8(arrayElement([6, 28, 29, 30, 33, 34, 35], x.part + 1)) AS stmt, toUInt64(15) AS k, 'scan' AS u_kind,
    toUInt64(arraySum(arrayMap(y -> if(tupleElement(y, 1) = x.part, tupleElement(y, 2), 0), arrayConcat(u_t1, u_t2, u_t3)))) AS u,
    n_rep * (2 * intDiv(5 * (pp.w * 8192 + pp.p) + 3, 4) + 5 * (2 * pp.p + 1) + 1) AS stmt_cap
  FROM (SELECT arrayJoin(range(7)) AS part) AS x
  CROSS JOIN (SELECT sum(marks * multiIf(table = 'ci_pipeline_runs', 3, table = 'coverage_snapshots', 2, table = 'testops_coverage_metrics_daily', 3, 1)) AS w, count() AS p FROM system.parts
          WHERE active AND database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily') AND cost_gate = 0) AS pp
  UNION ALL
  SELECT toUInt8(0) AS stmt, toUInt64(0) AS k, concat('info:', it.t) AS u_kind,
    toUInt64(arraySum(arrayMap(y -> if(tupleElement(y, 1) = it.t, tupleElement(y, 2), 0), tw.tu))) AS u, toUInt64(0) AS stmt_cap
  FROM (SELECT arrayJoin(['ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily']) AS t) AS it
  CROSS JOIN (SELECT groupArray((w.table, w.u)) AS tu FROM (SELECT table, sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('ci_pipeline_runs', 'org_id'), ('ci_pipeline_runs', 'repo_id'), ('ci_pipeline_runs', 'run_id'), ('ci_pipeline_runs', 'last_synced'), ('ci_pipeline_runs', 'status'), ('ci_pipeline_runs', 'started_at'), ('ci_pipeline_runs', 'finished_at'), ('coverage_snapshots', 'org_id'), ('coverage_snapshots', 'repo_id'), ('coverage_snapshots', 'run_id'), ('coverage_snapshots', 'snapshot_id'), ('coverage_snapshots', 'last_synced'), ('testops_coverage_metrics_daily', 'org_id'), ('testops_coverage_metrics_daily', 'repo_id'), ('testops_coverage_metrics_daily', 'day'), ('testops_coverage_metrics_daily', 'retracted'), ('testops_coverage_metrics_daily', 'computed_at')))) AS u
          FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily') AND cost_gate = 0 GROUP BY table) AS w) AS tw
) AS s
WHERE cost_gate = 0 AND mem_gate = 0
ORDER BY stmt, u_kind;
`

var f6Pairs = map[string][]string{
	"ai_attribution":                  {"org_id", "provider", "subject_type", "repo_id", "subject_id", "source", "computed_at", "confidence", "superseded_by", "observed_at"},
	"ai_governance_coverage_daily":    {"org_id", "day"},
	"ai_impact_metrics_daily":         {"org_id", "team_id", "repo_id", "work_type", "attribution_bucket", "day", "computed_at", "prs_total", "prs_merged", "ai_assisted_prs", "agent_created_prs", "human_prs", "unknown_prs", "agent_created_pr_count", "rework_prs", "followup_commits_count", "revert_prs", "incidents_count", "test_gap_prs", "leverage_prs_component", "ai_assisted_pr_ratio", "cycle_time_avg_hours", "baseline_cycle_time_avg_hours", "ai_cycle_time_delta_hours", "reviews_per_pr", "baseline_reviews_per_pr", "ai_review_amplification", "changes_requested_per_pr", "rework_drag_rate", "revert_rate", "incident_drag_rate", "test_gap_rate", "leverage_cycle_time_component", "leverage_review_component", "leverage_rework_component", "leverage_test_component", "leverage_incident_component"},
	"ci_pipeline_runs":                {"org_id", "repo_id", "run_id", "last_synced", "status", "started_at", "finished_at"},
	"cicd_metrics_daily":              {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"commit_metrics":                  {"org_id", "repo_id", "day"},
	"compounding_risk_daily":          {"org_id", "scope", "day"},
	"coverage_snapshots":              {"org_id", "repo_id", "run_id", "snapshot_id", "last_synced"},
	"deploy_metrics_daily":            {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"deployments":                     {"org_id", "repo_id", "deployment_id", "last_synced", "status", "deployed_at", "finished_at", "started_at"},
	"estimate_coverage_metrics_daily": {"org_id", "day"},
	"git_commits":                     {"org_id", "repo_id", "hash", "last_synced", "committer_when"},
	"git_pull_request_reviews":        {"org_id", "repo_id", "submitted_at"},
	"git_pull_requests":               {"org_id", "repo_id", "number", "last_synced", "created_at"},
	"ic_landscape_rolling_30d":        {"org_id", "repo_id", "team_id", "map_name", "identity_id", "as_of_day", "computed_at", "x_raw", "y_raw", "x_norm", "y_norm", "churn_loc_30d", "delivery_units_30d", "wip_max_30d", "cycle_p50_30d_hours"},
	"incident_metrics_daily":          {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"issue_type_metrics_daily":        {"org_id", "day"},
	"operational_incidents":           {"org_id", "id", "source_revision", "source_conflict_key", "ingest_revision", "is_deleted", "started_at"},
	"repo_change_failure_daily":       {"org_id", "repo_id", "day"},
	"repo_complexity_daily":           {"org_id", "day"},
	"repo_metrics_daily":              {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"repos":                           {"org_id", "id"},
	"team_cognitive_load_daily":       {"org_id", "day"},
	"team_complexity_daily":           {"org_id", "day"},
	"team_metrics_daily":              {"org_id", "team_id", "repo_id", "day", "computed_at", "commits_count", "after_hours_commits_count", "weekend_commits_count", "after_hours_commit_ratio", "weekend_commit_ratio"},
	"test_suite_results":              {"org_id", "repo_id", "run_id", "suite_id", "last_synced", "report_slot", "run_attempt", "retracted", "legacy_suite_ids", "started_at", "finished_at"},
	"testops_benchmark_insights":      {"org_id", "insight_id", "period_end", "retracted", "computed_at"},
	"testops_coverage_metrics_daily":  {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"testops_maturity_bands":          {"org_id", "metric_name", "scope_type", "scope_key", "period_end", "retracted", "computed_at"},
	"testops_metric_anomalies":        {"org_id", "metric_name", "scope_type", "scope_key", "anomaly_type", "day", "retracted", "computed_at"},
	"testops_metric_baselines":        {"org_id", "metric_name", "scope_type", "scope_key", "rolling_window_days", "period_end", "retracted", "computed_at"},
	"testops_metric_correlations":     {"org_id", "metric_name", "paired_metric_name", "scope_type", "scope_key", "period_end", "retracted", "computed_at"},
	"testops_period_comparisons":      {"org_id", "metric_name", "scope_type", "scope_key", "comparison_period_end", "current_period_end", "retracted", "computed_at"},
	"testops_pipeline_metrics_daily":  {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"testops_pipeline_stability":      {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"testops_quality_drag":            {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"testops_release_confidence":      {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"testops_test_metrics_daily":      {"org_id", "repo_id", "day", "retracted", "computed_at"},
	"user_metrics_daily":              {"org_id", "repo_id", "author_email", "day", "retracted", "computed_at"},
	"work_item_completion_daily":      {"org_id", "day"},
	"work_item_measure_capability":    {"org_id", "provider", "measure", "window_end", "item_count", "computed_at"},
	"work_item_metrics_daily":         {"org_id", "day"},
	"work_item_state_durations_daily": {"org_id", "day"},
	"work_item_user_metrics_daily":    {"org_id", "provider", "work_scope_id", "user_identity", "day", "row_view", "retracted", "computed_at"},
	"work_items":                      {"org_id", "repo_id", "work_item_id", "last_synced", "created_at"},
}

type f6Spec struct {
	tables  []string
	k       map[string]uint64
	f, s    uint64
	K, B    uint64
	orgsTab string
	parted  bool // a run part of the test_suite_results statement: U = mem_in.1 (the stored table) + u_part (byteSize scan)
	part    int

	// split: a hash part of FLOOR-13902-10 stmt1 / stmt2 / stmt6 (FLOOR-13902-12): U = u_part = the byteSize scan of every table of
	// the part (-12: but the whole tables, META); n = the part count; keys = the key column of each raw table (a stored table: day); from / to =
	// the chunk range of the stored scans in meta ("" = every day: the SIZE-13902-5 u of the part).
	split    bool
	n        int
	keys     map[string]string
	from, to string
	whole    []string // (-12) tables counted WHOLE in U (META: parts_columns bytes of the named columns, every org, no hash), not scanned

	// f1: a part of FLOOR-13902-17 (F1 key ranges): stmt = its number (the placeholders {{F1_RAW_S<n>}} / {{F1_STO_S<n>}}); raws = the
	// FINAL tables (raw atom + edge in u_part, mark ORG-1), stores = the stored tables scanned in u_part (stored atom); rawAtom / stoAtom =
	// the atoms of the filled text (f17Atoms) the Go U derivation uses.
	f1               bool
	stmt             int
	raws, stores     []string
	rawAtom, stoAtom string
}

// partFilter = the part filter of table t in a u_part scan: a raw table its key hash; a stored table the range [from, to] (none when
// from is "") and its day hash.
func (sp f6Spec) partFilter(t, from, to string) string {
	if key, ok := sp.keys[t]; ok {
		return fmt.Sprintf("cityHash64(%s) %% %d = %d", key, sp.n, sp.part)
	}
	h := fmt.Sprintf("cityHash64(day) %% %d = %d", sp.n, sp.part)
	if from == "" {
		return h
	}
	return "day >= toDate('" + from + "') AND day <= toDate('" + to + "') AND " + h
}

// scanned = the tables of a hash part whose U term is a hashed byteSize scan (every table but the whole ones).
func (sp f6Spec) scanned() []string {
	var out []string
	for _, t := range sp.names() {
		w := false
		for _, x := range sp.whole {
			w = w || x == t
		}
		if !w {
			out = append(out, t)
		}
	}
	return out
}

// wholeSum = the sumIf(...) of the META bytes of the whole tables (the -10 rule).
func (sp f6Spec) wholeSum() string {
	var pairs []string
	for _, t := range sp.whole {
		for _, c := range f6Pairs[t] {
			pairs = append(pairs, fmt.Sprintf("('%s', '%s')", t, c))
		}
	}
	return "sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (" + strings.Join(pairs, ", ") + ")))"
}

func (sp f6Spec) names() []string {
	n := append([]string(nil), sp.tables...)
	sort.Strings(n)
	return n
}

// gate = the exact WITH text of the statement (the lane generator, written again in Go).
func (sp f6Spec) gate() string {
	if sp.f1 {
		return sp.f17Gate()
	}
	names := sp.names()
	if sp.split {
		var arms, scans []string
		for _, t := range names {
			if sp.k[t] > 1 {
				arms = append(arms, fmt.Sprintf("table = '%s', %d", t, sp.k[t]))
			}
		}
		for _, t := range sp.scanned() {
			scans = append(scans, "(SELECT sum(byteSize("+strings.Join(f6Pairs[t], ", ")+")) FROM "+t+"\n     WHERE startsWith(org_id, 'f0f0f0f0') AND "+sp.partFilter(t, "{{FROM}}", "{{TO}}")+" AND cost_gate = 0)")
		}
		weight := ""
		if len(arms) > 0 {
			weight = " * multiIf(" + strings.Join(arms, ", ") + ", 1)"
		}
		memIn, pcTerm, uOpen := "", "", "  ("
		if len(sp.whole) > 0 {
			memIn = "  (SELECT (" + sp.wholeSum() + ", count())\n     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('" + strings.Join(sp.whole, "', '") + "')) AS mem_in,\n"
			pcTerm = " + 2 * tupleElement(mem_in, 2)"
			uOpen = "  (tupleElement(mem_in, 1)\n   + "
		}
		return "WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,\n" + memIn +
			fmt.Sprintf("  (SELECT n_rep * (%d * intDiv(5 * (sum(marks%s) * 8192 + count()) + 3, 4) + %d * (2 * count() + 1)%s + 1) FROM system.parts WHERE active AND database = currentDatabase()\n", sp.f, weight, 1+sp.s, pcTerm) +
			"      AND table IN ('" + strings.Join(names, "', '") + "')) AS read_rows_cap,\n" +
			"  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,\n" +
			uOpen + strings.Join(scans, "\n   + ") + ") AS u_part,\n" +
			fmt.Sprintf("  (SELECT throwIf(cost_gate = 0 AND (%d * u_part + %d >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate", sp.K, sp.B)
	}
	var allcol, pairs, arms []string
	for _, t := range names {
		if sp.parted && t == "test_suite_results" {
			if sp.k[t] > 1 {
				arms = append(arms, fmt.Sprintf("table = '%s', %d", t, sp.k[t]))
			}
			continue
		}
		if cs, ok := f6Pairs[t]; ok {
			for _, c := range cs {
				pairs = append(pairs, fmt.Sprintf("('%s', '%s')", t, c))
			}
		} else {
			allcol = append(allcol, t)
		}
		if sp.k[t] > 1 {
			arms = append(arms, fmt.Sprintf("table = '%s', %d", t, sp.k[t]))
		}
	}
	var conds []string
	if len(allcol) > 0 {
		conds = append(conds, "table IN ('"+strings.Join(allcol, "', '")+"')")
	}
	if len(pairs) > 0 {
		conds = append(conds, "(table, column) IN ("+strings.Join(pairs, ", ")+")")
	}
	weight := ""
	if len(arms) > 0 {
		weight = " * multiIf(" + strings.Join(arms, ", ") + ", 1)"
	}
	tl := "'" + strings.Join(names, "', '") + "'"
	ml, uPart, uExpr := tl, "", "tupleElement(mem_in, 1)"
	if sp.parted {
		ml = "'testops_test_metrics_daily'"
		uPart = "  (SELECT sum(byteSize(" + strings.Join(f6Pairs["test_suite_results"], ", ") + ")) FROM test_suite_results\n" +
			fmt.Sprintf("     WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) %% 20 = %d AND cost_gate = 0) AS u_part,\n", sp.part)
		uExpr = "(tupleElement(mem_in, 1) + u_part)"
	}
	return "WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,\n" +
		"  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND (" + strings.Join(conds, " OR ") + ")), count())\n" +
		"     FROM system.parts_columns WHERE database = currentDatabase() AND table IN (" + ml + ")) AS mem_in,\n" +
		fmt.Sprintf("  (SELECT n_rep * (%d * intDiv(5 * (sum(marks%s) * 8192 + count()) + 3, 4) + %d * (2 * count() + 1) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()\n", sp.f, weight, 1+sp.s) +
		"      AND table IN (" + tl + ")) AS read_rows_cap,\n" +
		"  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,\n" + uPart +
		fmt.Sprintf("  (SELECT throwIf(cost_gate = 0 AND (%d * %s + %d >= 1073741824 OR getSetting('max_threads') > 16), 'STOP-MEM-GATE')) AS mem_gate", sp.K, uExpr, sp.B)
}

// memSum = the sumIf(...) of U (the columns the statement reads; a Compact part counts its whole part once).
func (sp f6Spec) memSum() string {
	g := sp.gate()
	i := strings.Index(g, "sumIf(if(part_type")
	j := strings.Index(g, ", count())")
	return g[i:j]
}

type f6Meta struct{ capRows, p, pc, u, scan, up uint64 }

// meta: the Go derivation of the statement's read_rows_cap (n_rep = 1 here) and U on the live system tables.
func (sp f6Spec) meta(t *testing.T, ctx context.Context, conn driver.Conn) f6Meta {
	t.Helper()
	if sp.f1 {
		return sp.f17Meta(t, ctx, conn)
	}
	live := floor2LiveParts(t, ctx, conn)
	var w, p uint64
	for _, table := range sp.tables {
		k := sp.k[table]
		if k == 0 {
			k = 1
		}
		w += k * live[table].marks
		p += live[table].parts
	}
	if sp.split {
		// cap: + 2 x the mem_in parts_columns rows when a table counts whole; U = mem_in.1 (whole tables) + the hashed u_part scans (range from / to)
		var u, rows, pc uint64
		if len(sp.whole) > 0 {
			q := "SELECT " + sp.wholeSum() + ", count() FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('" + strings.Join(sp.whole, "', '") + "')"
			if err := conn.QueryRow(ctx, q).Scan(&u, &pc); err != nil {
				t.Fatalf("mem_in whole: %v", err)
			}
		}
		for _, table := range sp.scanned() {
			var b uint64
			q := "SELECT sum(byteSize(" + strings.Join(f6Pairs[table], ", ") + ")) FROM " + table + " WHERE startsWith(org_id, 'f0f0f0f0') AND " + sp.partFilter(table, sp.from, sp.to)
			if err := conn.QueryRow(ctx, q).Scan(&b); err != nil {
				t.Fatalf("u_part %s: %v", table, err)
			}
			u += b
			rows += live[table].rows
		}
		return f6Meta{sp.f*((5*(w*8192+p)+3)/4) + (1+sp.s)*(2*p+1) + 2*pc + 1, p, pc, u, rows, u}
	}
	tl := "'" + strings.Join(sp.names(), "', '") + "'"
	if sp.parted {
		tl = "'testops_test_metrics_daily'"
	}
	var u, pc, up, scan uint64
	q := "SELECT " + sp.memSum() + ", count() FROM system.parts_columns WHERE database = currentDatabase() AND table IN (" + tl + ")"
	if err := conn.QueryRow(ctx, q).Scan(&u, &pc); err != nil {
		t.Fatalf("parts_columns: %v", err)
	}
	if sp.parted {
		q := "SELECT sum(byteSize(" + strings.Join(f6Pairs["test_suite_results"], ", ") + ")) FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND cityHash64(run_id) % 20 = " + fmt.Sprint(sp.part)
		if err := conn.QueryRow(ctx, q).Scan(&up); err != nil {
			t.Fatalf("u_part: %v", err)
		}
		scan = live["test_suite_results"].rows
	}
	return f6Meta{sp.f*((5*(w*8192+p)+3)/4) + (1+sp.s)*(2*p+1) + 2*pc + 1, p, pc, u + up, scan, up}
}

func (sp f6Spec) bound(u uint64) uint64 { return sp.K*u + sp.B }

var f6Specs = map[string]f6Spec{
	"f10stmt1": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "repo_metrics_daily", k: map[string]uint64{"repo_metrics_daily": 2},
		tables: []string{"ai_impact_metrics_daily", "commit_metrics", "git_commits", "git_pull_request_reviews", "git_pull_requests", "repo_metrics_daily", "team_metrics_daily", "user_metrics_daily"}},
	"f10stmt2": {f: 2, s: 1, K: 8, B: 402653184, orgsTab: "cicd_metrics_daily", k: map[string]uint64{"ci_pipeline_runs": 2, "cicd_metrics_daily": 2},
		tables: []string{"ci_pipeline_runs", "cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence"}},
	"stmt3": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "user_metrics_daily", k: map[string]uint64{"user_metrics_daily": 3, "work_item_user_metrics_daily": 2},
		tables: []string{"estimate_coverage_metrics_daily", "ic_landscape_rolling_30d", "issue_type_metrics_daily", "team_cognitive_load_daily", "user_metrics_daily", "work_item_completion_daily", "work_item_measure_capability", "work_item_metrics_daily", "work_item_state_durations_daily", "work_item_user_metrics_daily", "work_items"}},
	"stmt17": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "user_metrics_daily", k: map[string]uint64{},
		tables: []string{"ai_attribution", "ai_governance_coverage_daily", "ai_impact_metrics_daily", "compounding_risk_daily", "incident_metrics_daily", "operational_incidents", "repo_complexity_daily", "repo_metrics_daily", "team_complexity_daily", "user_metrics_daily"}},
	"stmt18": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "user_metrics_daily", k: map[string]uint64{},
		tables: []string{"testops_benchmark_insights", "testops_coverage_metrics_daily", "testops_maturity_bands", "testops_metric_anomalies", "testops_metric_baselines", "testops_metric_correlations", "testops_period_comparisons", "testops_pipeline_metrics_daily", "testops_test_metrics_daily", "user_metrics_daily"}},
	"f9stmt3": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "user_metrics_daily", k: map[string]uint64{"user_metrics_daily": 3, "work_item_user_metrics_daily": 2},
		tables: []string{"ai_attribution", "ai_governance_coverage_daily", "ai_impact_metrics_daily", "compounding_risk_daily", "estimate_coverage_metrics_daily",
			"ic_landscape_rolling_30d", "incident_metrics_daily", "issue_type_metrics_daily", "operational_incidents", "repo_complexity_daily", "repo_metrics_daily",
			"team_cognitive_load_daily", "team_complexity_daily", "testops_benchmark_insights", "testops_coverage_metrics_daily", "testops_maturity_bands",
			"testops_metric_anomalies", "testops_metric_baselines", "testops_metric_correlations", "testops_period_comparisons", "testops_pipeline_metrics_daily",
			"testops_test_metrics_daily", "user_metrics_daily", "work_item_completion_daily", "work_item_measure_capability", "work_item_metrics_daily",
			"work_item_state_durations_daily", "work_item_user_metrics_daily", "work_items"}},
	"stmt4": {f: 1, s: 3, K: 6, B: 402653184, orgsTab: "repos", k: map[string]uint64{"repos": 2},
		tables: []string{"ai_impact_metrics_daily", "repos", "team_metrics_daily", "work_items"}},
	"stmt19": {f: 1, s: 3, K: 6, B: 402653184, orgsTab: "repos", k: map[string]uint64{"repos": 2},
		tables: []string{"repos", "testops_coverage_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence", "testops_test_metrics_daily", "user_metrics_daily", "work_items"}},
	"f9stmt4": {f: 1, s: 3, K: 6, B: 402653184, orgsTab: "repos", k: map[string]uint64{"repos": 2},
		tables: []string{"ai_impact_metrics_daily", "repos", "team_metrics_daily", "testops_coverage_metrics_daily", "testops_pipeline_stability", "testops_quality_drag",
			"testops_release_confidence", "testops_test_metrics_daily", "user_metrics_daily", "work_items"}},
	"f10stmt6": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "testops_coverage_metrics_daily", k: map[string]uint64{"ci_pipeline_runs": 2, "testops_coverage_metrics_daily": 2},
		tables: []string{"ci_pipeline_runs", "coverage_snapshots", "testops_coverage_metrics_daily"}},
	"stmt7": {f: 2, s: 1, K: 6, B: 402653184, orgsTab: "deploy_metrics_daily", k: map[string]uint64{"deployments": 2, "deploy_metrics_daily": 2},
		tables: []string{"deploy_metrics_daily", "deployments", "operational_incidents", "repo_change_failure_daily"}},
}

var f6Labels = []string{"stmt1", "stmt2", "stmt3", "stmt4", "stmt5", "stmt6", "stmt7", "stmt8", "stmt9", "stmt10", "stmt11", "stmt12", "stmt13", "stmt14", "stmt15", "stmt16", "stmt17", "stmt18", "stmt19",
	"stmt20", "stmt21", "stmt22", "stmt23", "stmt24", "stmt25", "stmt26", "stmt27", "stmt28", "stmt29", "stmt30", "stmt31", "stmt32", "stmt33", "stmt34", "stmt35",
	"stmt36", "stmt37", "stmt38", "stmt39", "stmt40", "stmt41", "stmt42", "stmt43", "stmt44", "stmt45", "stmt46", "stmt47"}

// f6Parts = the 20 run parts of the test-suite statement (cityHash64(run_id) % 20 = part): stmt5, stmt8, stmt9..stmt16, stmt36..stmt45 (-15).
var f6Parts = []string{"stmt5", "stmt8", "stmt9", "stmt10", "stmt11", "stmt12", "stmt13", "stmt14", "stmt15", "stmt16",
	"stmt36", "stmt37", "stmt38", "stmt39", "stmt40", "stmt41", "stmt42", "stmt43", "stmt44", "stmt45"}

func init() {
	// (-17) the run parts, the stmt2 set and the stmt6 set are F1 parts (f17Gate / f17Meta): K run 22, stmt2 set 18 (PLAN-13902-38-6 s4),
	// stmt6 set 15 = the start values of PLAN-13902-38-7 s5; s = the -15 s + 1 mark ORG-1 + 1 edge read per raw table.
	for i, label := range f6Parts {
		f6Specs[label] = f6Spec{f1: true, stmt: f17StmtNum(label), f: 1, s: 4, K: 22, B: 402653184, orgsTab: "testops_test_metrics_daily",
			k: map[string]uint64{"test_suite_results": 3, "testops_test_metrics_daily": 2}, tables: []string{"test_suite_results", "testops_test_metrics_daily"},
			parted: true, part: i, whole: []string{"testops_test_metrics_daily"}, raws: []string{"test_suite_results"}}
	}
	// FLOOR-13902-14 hash parts of the stmt1 set: k = the FLOOR-13902-10 k + 1 (the u_part scan), s = 1 (ORG-1) + the scans, f as -10, K 9.
	for i, label := range f11Sets[0].parts {
		sp := f6Spec{f: 2, s: 9, K: 9, B: 402653184, orgsTab: "repo_metrics_daily", split: true, n: 4, part: i}
		sp.k = map[string]uint64{"ai_impact_metrics_daily": 2, "commit_metrics": 2, "git_commits": 2, "git_pull_request_reviews": 2, "git_pull_requests": 2, "repo_metrics_daily": 3, "team_metrics_daily": 2, "user_metrics_daily": 2}
		sp.keys = map[string]string{"git_commits": "hash", "git_pull_requests": "number", "git_pull_request_reviews": "submitted_at"}
		sp.tables = []string{"ai_impact_metrics_daily", "commit_metrics", "git_commits", "git_pull_request_reviews", "git_pull_requests", "repo_metrics_daily", "team_metrics_daily", "user_metrics_daily"}
		f6Specs[label] = sp
	}
	for i, label := range f11Sets[1].parts {
		sp := f6Spec{f1: true, stmt: f17StmtNum(label), f: 2, s: 9, K: 18, B: 402653184, orgsTab: "cicd_metrics_daily", split: true, n: len(f11Sets[1].parts), part: i}
		sp.k = map[string]uint64{"ci_pipeline_runs": 3, "cicd_metrics_daily": 3, "testops_pipeline_metrics_daily": 2, "testops_pipeline_stability": 2, "testops_quality_drag": 2, "testops_release_confidence": 2}
		sp.keys = map[string]string{"ci_pipeline_runs": "run_id"}
		sp.tables = []string{"ci_pipeline_runs", "cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence"}
		sp.raws = []string{"ci_pipeline_runs"}
		sp.stores = []string{"cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence"}
		f6Specs[label] = sp
	}
	for i, label := range f11Sets[2].parts {
		sp := f6Spec{f1: true, stmt: f17StmtNum(label), f: 2, s: 8, K: 15, B: 402653184, orgsTab: "testops_coverage_metrics_daily", split: true, n: len(f11Sets[2].parts), part: i}
		sp.k = map[string]uint64{"ci_pipeline_runs": 3, "coverage_snapshots": 2, "testops_coverage_metrics_daily": 3}
		sp.keys = map[string]string{"ci_pipeline_runs": "run_id", "coverage_snapshots": "run_id"}
		sp.tables = []string{"ci_pipeline_runs", "coverage_snapshots", "testops_coverage_metrics_daily"}
		sp.raws = []string{"ci_pipeline_runs", "coverage_snapshots"}
		sp.stores = []string{"testops_coverage_metrics_daily"}
		f6Specs[label] = sp
	}
}

// f11Range = the chunk range of a filled hash part (the range of its first stored u_part scan), or "" (every day) when it has none.
func f11Range(text string) (string, string) {
	const a, b = "day >= toDate('", "day <= toDate('"
	i, j := strings.Index(text, a), strings.Index(text, b)
	if i < 0 || j < 0 || len(text) < i+len(a)+10 || len(text) < j+len(b)+10 {
		return "", ""
	}
	return text[i+len(a) : i+len(a)+10], text[j+len(b) : j+len(b)+10]
}

// f11Merge = the lib MERGE of one split set (l13902-lib.sh floor_check, l13902-scripts-19): parts = the f6Family rows of each hash
// part ("family raw_table scope raw_first_day stored_first_day stored_days"). Per (family, scope): stored_first_day MIN and
// stored_days SUM over the parts that hold it (one value per part); per (raw_table, scope): raw_first_day MIN over every row of the
// parts ('_raw' rows too; 'none' when no part has one); then one row per (family, raw_table, scope) the parts hold.
func f11Merge(t *testing.T, parts [][]string) []string {
	t.Helper()
	type stored struct {
		first string
		days  int
	}
	merged := map[string]*stored{}       // family + " " + scope
	raws := map[string]map[string]bool{} // family + " " + scope -> its raw tables
	rawMin := map[string]string{}        // raw_table + " " + scope
	for _, rows := range parts {
		inPart := map[string]string{}
		for _, r := range rows {
			f := strings.Fields(r)
			if len(f) != 6 {
				t.Fatalf("f11Merge: row %q is not 6 fields", r)
			}
			fam, raw, scope, rfd, sfd, sd := f[0], f[1], f[2], f[3], f[4], f[5]
			if rfd != "none" {
				if old, ok := rawMin[raw+" "+scope]; !ok || rfd < old {
					rawMin[raw+" "+scope] = rfd
				}
			}
			if fam == "_raw" {
				if sfd != "none" || sd != "0" {
					t.Errorf("f11Merge: '_raw' row %q, want stored none 0", r)
				}
				continue
			}
			key := fam + " " + scope
			if raws[key] == nil {
				raws[key] = map[string]bool{}
			}
			raws[key][raw] = true
			if old, ok := inPart[key]; ok {
				if old != sfd+" "+sd {
					t.Errorf("f11Merge: %s stored %s %s != %s in one part", key, sfd, sd, old)
				}
				continue
			}
			inPart[key] = sfd + " " + sd
			var n int
			if _, err := fmt.Sscan(sd, &n); err != nil {
				t.Fatalf("f11Merge: stored_days %q", sd)
			}
			if m, ok := merged[key]; !ok {
				merged[key] = &stored{sfd, n}
			} else {
				if sfd < m.first {
					m.first = sfd
				}
				m.days += n
			}
		}
	}
	var out []string
	for key, m := range merged {
		f := strings.Fields(key)
		for raw := range raws[key] {
			rfd, ok := rawMin[raw+" "+f[1]]
			if !ok {
				rfd = "none"
			}
			out = append(out, strings.Join([]string{f[0], raw, f[1], rfd, m.first, fmt.Sprint(m.days)}, " "))
		}
	}
	sort.Strings(out)
	return out
}

// f6Merge = the lib's MIN merge of the run parts: testops_test_metrics_daily rows with the same raw table, scope, stored first
// day and stored days become ONE row with the MIN raw_first_day over the parts ('none' only when every part says 'none').
func f6Merge(rows []string) []string {
	min := map[string]string{}
	var out []string
	for _, r := range rows {
		f := strings.Fields(r)
		if len(f) != 6 || f[0] != "testops_test_metrics_daily" {
			out = append(out, r)
			continue
		}
		k := f[0] + " " + f[1] + " " + f[2] + "\t" + f[4] + " " + f[5]
		old, seen := min[k]
		switch {
		case !seen:
			min[k] = f[3]
		case old == "none":
			min[k] = f[3]
		case f[3] != "none" && f[3] < old:
			min[k] = f[3]
		}
	}
	for k, v := range min {
		p := strings.SplitN(k, "\t", 2)
		out = append(out, p[0]+" "+v+" "+p[1])
	}
	sort.Strings(out)
	return out
}

type f6Logged struct {
	phase, label, comment string
	m                     f6Meta
	fire                  bool
	threads               int
}

type f6Point struct{ u, mem uint64 }

func f6Uint(t *testing.T, s string) uint64 {
	t.Helper()
	var v uint64
	if _, err := fmt.Sscan(s, &v); err != nil {
		t.Fatalf("not a number: %q", s)
	}
	return v
}

type f6Run struct {
	t     *testing.T
	ctx   context.Context
	conn  driver.Conn
	log   []f6Logged
	peaks map[string]f6Point // phase + " " + label -> (U, query_log memory_usage) of a finished statement
}

// query runs one statement with a log_comment (and max_threads when threads > 0); the read_rows_cap column must equal the
// Go derivation on the live system tables (n_rep = 1).
func (r *f6Run) query(phase, label, text string, threads int, extra clickhouse.Settings) ([]map[string]string, error) {
	t := r.t
	comment := fmt.Sprintf("f6-%s-%s-%d", phase, label, time.Now().UnixNano())
	sp, known := f6Specs[label]
	var m f6Meta
	if known {
		if sp.split {
			sp.from, sp.to = f11Range(text)
		}
		if sp.f1 {
			sp.rawAtom, sp.stoAtom = f17Atoms(t, text, sp)
		}
		m = sp.meta(t, r.ctx, r.conn)
	}
	set := clickhouse.Settings{"log_comment": comment}
	if threads > 0 {
		set["max_threads"] = threads
	}
	for k, v := range extra {
		set[k] = v
	}
	rows, err := r.conn.Query(clickhouse.Context(r.ctx, clickhouse.WithSettings(set)), text)
	var got []map[string]string
	if err == nil {
		cols := rows.Columns()
		types := rows.ColumnTypes()
		for rows.Next() {
			cells := make([]any, len(types))
			for i, ct := range types {
				cells[i] = reflect.New(ct.ScanType()).Interface()
			}
			if err := rows.Scan(cells...); err != nil {
				t.Fatalf("%s %s: scan: %v", phase, label, err)
			}
			row := map[string]string{}
			for i, name := range cols {
				row[name] = floor2Cell(cells[i])
			}
			if known {
				if c, ok := row["read_rows_cap"]; ok && c != fmt.Sprint(m.capRows) {
					t.Errorf("%s %s: read_rows_cap %s, want %d (Go formula on live system.parts / parts_columns)", phase, label, c, m.capRows)
				}
			}
			got = append(got, row)
		}
		err = rows.Err()
		_ = rows.Close()
	}
	r.log = append(r.log, f6Logged{phase, label, comment, m, err != nil, threads})
	return got, err
}

type f6QL struct {
	types   []string
	read    uint64
	memory  uint64
	columns []string
	ms      uint64
}

func f6QueryLog(t *testing.T, ctx context.Context, conn driver.Conn, comment string) f6QL {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT toString(type), read_rows, memory_usage, columns, query_duration_ms FROM system.query_log
		WHERE log_comment = ? AND type != 'QueryStart' AND is_initial_query ORDER BY event_time_microseconds`, comment)
	if err != nil {
		t.Fatalf("query log %s: %v", comment, err)
	}
	defer rows.Close()
	var q f6QL
	for rows.Next() {
		var typ string
		var r uint64
		var mem uint64
		var cols []string
		var ms uint64
		if err := rows.Scan(&typ, &r, &mem, &cols, &ms); err != nil {
			t.Fatalf("query log scan: %v", err)
		}
		q.types = append(q.types, typ)
		q.read += r
		if mem > q.memory {
			q.memory = mem
		}
		q.columns = append(q.columns, cols...)
		q.ms += ms
	}
	return q
}

// checkLog: every finished statement read <= its cap, read only columns its U counts, and used <= K x U + B (the peak lines);
// every fired statement stopped before start and read <= the metadata rows.
func (r *f6Run) checkLog(db string) map[string]string {
	t := r.t
	if err := r.conn.Exec(r.ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flush logs: %v", err)
	}
	fired := map[string]string{}
	for _, c := range r.log {
		q := f6QueryLog(t, r.ctx, r.conn, c.comment)
		sp, known := f6Specs[c.label]
		if c.fire {
			meta := 2*(2*c.m.p+1)*(1+sp.s) + 2*c.m.pc + 2 + c.m.scan
			t.Logf("%s %s query_log types=%v read_rows=%d metadata bound=%d", c.phase, c.label, q.types, q.read, meta)
			if known && (len(q.types) != 1 || q.types[0] != "ExceptionBeforeStart" || q.read > meta) {
				t.Errorf("%s %s: query_log %v read_rows %d, want [ExceptionBeforeStart] and <= %d", c.phase, c.label, q.types, q.read, meta)
			}
			fired[c.label+" "+c.phase] = strings.Join(q.types, ",")
			continue
		}
		if !known {
			t.Logf("%s %s query_log types=%v read_rows=%d memory_usage=%d", c.phase, c.label, q.types, q.read, q.memory)
			continue
		}
		if r.peaks != nil {
			r.peaks[c.phase+" "+c.label] = f6Point{c.m.u, q.memory}
		}
		b := sp.bound(c.m.u)
		t.Logf("PEAK %s %s threads=%d memory_usage=%d U=%d bound=K*U+B=%d*%d+%d=%d peak/U=%.3f read_rows=%d read_rows_cap=%d read/cap=%.3f ms=%d",
			c.phase, c.label, c.threads, q.memory, c.m.u, sp.K, c.m.u, sp.B, b, float64(q.memory)/float64(c.m.u+1), q.read, c.m.capRows, float64(q.read)/float64(c.m.capRows+1), q.ms)
		if len(q.types) != 1 || q.types[0] != "QueryFinish" || q.read > c.m.capRows {
			t.Errorf("%s %s: query_log %v read_rows %d, want [QueryFinish] and <= %d", c.phase, c.label, q.types, q.read, c.m.capRows)
		}
		if q.memory > b {
			t.Errorf("%s %s: memory_usage %d > the gate bound %d (K %d, U %d, B %d)", c.phase, c.label, q.memory, b, sp.K, c.m.u, sp.B)
		}
		for _, col := range q.columns {
			parts := strings.SplitN(strings.ReplaceAll(col, "`", ""), ".", 3)
			if len(parts) != 3 || parts[0] != db {
				continue
			}
			table, column := parts[1], parts[2]
			if table == "ai_attribution_resolved" {
				table = "ai_attribution"
			}
			counted := false
			if cs, ok := f6Pairs[table]; ok {
				for _, x := range cs {
					counted = counted || x == column
				}
			} else {
				for _, x := range sp.tables {
					counted = counted || x == table
				}
			}
			if !counted {
				t.Errorf("%s %s: query_log column %s is read but not in U", c.phase, c.label, col)
			}
		}
	}
	r.log = nil
	return fired
}

func f6Split(t *testing.T) map[string]string {
	t.Helper()
	statements := floor2Split(f6Form)
	if len(statements) != 1+len(f6Labels) || statements[0].label != "" {
		t.Fatalf("FLOOR-13902-12: %d statements (first label %q), want Q0 + %d", len(statements), statements[0].label, len(f6Labels))
	}
	forms := map[string]string{"Q0": statements[0].text}
	for i, st := range statements[1:] {
		label := f6Labels[i]
		if st.label != label {
			t.Fatalf("statement %d label %q, want %s (file order stmt1..stmt45)", i+1, st.label, label)
		}
		body := chmigrate.StripLineComments(st.text)
		if strings.Count(st.text, f6Specs[label].gate()) != 1 {
			t.Fatalf("%s: the gate text of the Go spec is not found once:\n%s", label, f6Specs[label].gate())
		}
		for _, one := range []string{"'STOP-COST-GATE'", "'STOP-MEM-GATE'", ">= 20000000", ">= 1073741824", "WHERE cost_gate = 0 AND mem_gate = 0\nORDER BY",
			"AND cost_gate = 0 AND mem_gate = 0) AS orgs", "clusterAllReplicas('default', system.one)"} {
			if strings.Count(body, one) != 1 {
				t.Fatalf("%s: %q not exactly once", label, one)
			}
		}
		if !strings.Contains(body, "(SELECT uniqExact(org_id) FROM "+f6Specs[label].orgsTab+" WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0 AND mem_gate = 0) AS orgs") {
			t.Fatalf("%s: ORG-1 scalar not on %s", label, f6Specs[label].orgsTab)
		}
		forms[label] = st.text
	}
	for _, label := range append([]string{"Q0"}, f6Labels...) {
		marker := "-- " + label
		if label == "Q0" {
			marker = "-- Q0"
		}
		cut := forms[label][strings.Index(forms[label], marker):] + ";"
		cs := sha256.Sum256([]byte(cut))
		t.Logf("CUT %s swapped_sha12=%s (from the %s line to its first non-comment ';' line)", label, hex.EncodeToString(cs[:])[:12], marker)
	}
	return forms
}

func f6Fill(t *testing.T, text, from, to string) string {
	out := strings.NewReplacer("{{FROM}}", from, "{{TO}}", to, "{{FILL_ID}}", f3FillID).Replace(text)
	if strings.Contains(out, "{{") {
		t.Fatalf("a placeholder is left after the fill")
	}
	return out
}

func f6Tables() map[string]bool {
	tables := map[string]bool{}
	for _, sp := range f6Specs {
		for _, table := range sp.tables {
			tables[table] = true
		}
	}
	return tables
}

// f6Family = the family rows (f3Rows); a stmt19 row (FLOOR-13902-9 stmt4 part 2) counts as stmt 4 (f3Rows adds the gone columns).
func f6Family(rows []map[string]string) []string {
	var in []map[string]string
	for _, r := range rows {
		if r["stmt"] == "19" {
			c := map[string]string{}
			for k, v := range r {
				c[k] = v
			}
			c["stmt"] = "4"
			r = c
		}
		in = append(in, r)
	}
	var out []string
	for _, r := range f3Rows(in) {
		if !strings.HasPrefix(r, "_stmt ") {
			out = append(out, r)
		}
	}
	sort.Strings(out)
	return out
}

func f6ReplaceNth(t *testing.T, text, pat, repl string, n, want int) string {
	t.Helper()
	if c := strings.Count(text, pat); c != want {
		t.Fatalf("mutant pattern %q found %d times, want %d", pat, c, want)
	}
	idx := -1
	for i := 0; i <= n; i++ {
		j := strings.Index(text[idx+1:], pat)
		idx += 1 + j
	}
	return text[:idx] + repl + text[idx+len(pat):]
}

// f6TSRFixture: report-slot cases on repo m1, one per new condition of the stmt5 rule (and b0 rows for its 3 org filters).
func f6TSRFixture() string {
	row := func(org, run, suite, slot string, attempt int, legacy, started, synced string, retracted int) string {
		st := "NULL"
		if started != "" {
			st = "'" + started + " 10:00:00'"
		}
		return fmt.Sprintf("('%s', '%s', '%s', '%s', 'unit', %s, %s, '%s', '%s', %d, %s, %d)", org, m1, run, suite, st, st, synced, slot, attempt, legacy, retracted)
	}
	rows := []string{
		row(fOrg, "runN", "sn-1", "sn", 1, "['lgN']", "2026-04-01", "2026-04-01 11:00:00", 0),
		row(fOrg, "runN", "sn-2", "sn", 2, "[]", "2026-04-02", "2026-04-02 11:00:00", 0),
		row(fOrg, "runN", "lgN", "", 0, "[]", "2026-02-25", "2026-02-25 11:00:00", 0),
		row(fOrg, "runS", "ss-a", "ss", 2, "[]", "2026-02-10", "2026-03-01 10:00:00", 0),
		row(fOrg, "runS", "ss-b", "ss", 2, "[]", "2026-02-12", "2026-03-01 11:00:00", 1),
		row(fOrg, "runM", "sm-1", "sm", 1, "[]", "2026-02-11", "2026-03-02 10:00:00", 0),
		row(fOrg, "runM", "sm-2", "sm", 2, "[]", "", "2026-03-02 09:00:00", 0),
		row(fOrg, "runZ", "sz-0", "sz", 0, "[]", "", "2026-03-03 09:00:00", 0),
		row(fOrg, "runQ", "sq-1", "sq", 1, "['lgQ']", "2026-05-01", "2026-05-01 10:00:00", 0),
		row(fOrg, "runQ", "sq-2", "sq", 2, "[]", "2026-05-02", "2026-05-02 11:00:00", 1),
		row(fOrg, "runQ", "lgQ", "", 0, "[]", "2026-02-20", "2026-02-20 11:00:00", 0),
		row(fOrg, "runD", "lgD", "", 0, "[]", "", "2026-03-04 11:00:00", 0),
		row(bOrg, "runB2", "sb-1", "sb", 1, "[]", "2024-02-01", "2024-02-01 11:00:00", 0),
		row(bOrg, "runN", "bx-1", "bx", 1, "['lgN']", "2024-03-01", "2024-03-01 11:00:00", 0),
		row(bOrg, "runB3", "lgB", "", 0, "[]", "2024-02-02", "2024-02-02 11:00:00", 0),
	}
	return "INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, suite_name, started_at, finished_at, last_synced, report_slot, run_attempt, legacy_suite_ids, retracted) VALUES\n" +
		strings.Join(rows, ",\n") + ";\n" +
		"INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, computed_at, retracted) VALUES ('" + fOrg + "', '" + m1 + "', '2026-10-26', '2026-10-27 01:00:00', 0);\n" +
		"INSERT INTO repos (org_id, id, repo, created_at, last_synced) VALUES ('" + fOrg + "', '" + m1 + "', 'm1', '2025-01-01 00:00:00', '2025-01-01 00:00:00');\n"
}

// f6RandomTSR: n pseudo-random suite rows (sipHash64 of the row number and a salt) on 3 repos a<salt>.., small domains so
// that slots, attempts, legacy lists, retractions, NULL days and FINAL versions collide; each repo has a live stored key.
func f6RandomTSR(salt, n int) (string, []string) {
	var repos []string
	for i := 1; i <= 3; i++ {
		repos = append(repos, fmt.Sprintf("a%d%d00000-0000-4000-8000-0000000000%d%d", salt, i, salt, i))
	}
	h := func(k int) string { return fmt.Sprintf("sipHash64(number, %d, %d)", salt, k) }
	arr := "['" + strings.Join(repos, "', '") + "']"
	day := func(k int) string {
		return fmt.Sprintf("if(%s %% 8 = 0, NULL, toDateTime64('2025-06-01 00:00:00', 3, 'UTC') + toIntervalSecond(%s %% 45000000))", h(k), h(k+1))
	}
	sql := fmt.Sprintf(`INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, suite_name, started_at, finished_at, last_synced, report_slot, run_attempt, legacy_suite_ids, retracted)
SELECT '%s', toUUID(arrayElement(%s, 1 + %s %% 3)), concat('r', toString(%s %% 40)), concat('s', toString(%s %% 6)), 'unit', %s, %s,
  toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + toIntervalSecond(%s %% 20000000), arrayElement(['', 'a', 'b'], 1 + %s %% 3), toUInt32(%s %% 3),
  if(%s %% 3 = 0, arrayMap(j -> concat('s', toString(sipHash64(number, %d, j) %% 6)), range(1 + %s %% 3)), []), toUInt8(%s %% 4 = 0)
FROM numbers(%d);
`, fOrg, arr, h(1), h(2), h(3), day(4), day(6), h(8), h(9), h(10), h(11), salt, h(12), h(13), n)
	for _, r := range repos {
		sql += "INSERT INTO testops_test_metrics_daily (org_id, repo_id, day, computed_at, retracted) VALUES ('" + fOrg + "', '" + r + "', '2026-10-26', '2026-10-27 01:00:00', 0);\n"
		sql += "INSERT INTO repos (org_id, id, repo, created_at, last_synced) VALUES ('" + fOrg + "', '" + r + "', 'ra', '2025-01-01 00:00:00', '2025-01-01 00:00:00');\n"
	}
	return sql, repos
}

func TestFloor13902v6EqualsFloor5RowsMutantsAndQ0(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): VOID shape: this cell runs FLOOR-13902-17 whole (F1 run-cell parts + the absolute edge term; stmt8 STOP-MEM-GATE in push 7 and 8a); the equality to FLOOR-13902-5 returns on FLOOR-13902-18 in push 8b")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-17", f6Form, f6SHA256)
	f3Pin(t, "SIZE-13902-10", f17Size, f17SizeSHA256)
	f3Pin(t, "FLOOR-13902-10 stmt1", f10Stmt1+";", f10Stmt1SHA256)
	f3Pin(t, "FLOOR-13902-10 stmt2", f10Stmt2+";", f10Stmt2SHA256)
	f3Pin(t, "FLOOR-13902-10 stmt6", f10Stmt6+";", f10Stmt6SHA256)
	f3Pin(t, "FLOOR-13902-9 stmt3", f9Stmt3+";", f9Stmt3SHA256)
	f3Pin(t, "FLOOR-13902-9 stmt4", f9Stmt4+";", f9Stmt4SHA256)
	f3Pin(t, "SIZE-13902-8", f6Size, f6SizeSHA256)
	f3Pin(t, "FLOOR-13902-5", f3Form, f3SHA256)
	if n := strings.Count(chmigrate.StripLineComments(f6Form), "'f0f0f0f0'"); n != 442 {
		t.Fatalf("%d org prefixes in the SQL, want 442 (FLOOR-13902-15 370 + 1 mark ORG-1 per raw table of each F1 part + the 2 new stmt2-set parts)", n)
	}
	tmpl := f6Split(t)
	old := map[string]string{}
	for i, st := range floor2Split(f3Form) {
		old[fmt.Sprintf("stmt%d", i+1)] = st.text
	}
	conn := f3Schema(t, ctx, f6Tables())
	var db string
	if err := conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	var nRep uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM clusterAllReplicas('default', system.one)").Scan(&nRep); err != nil {
		t.Fatalf("clusterAllReplicas('default', system.one): %v", err)
	}
	var mt string
	if err := conn.QueryRow(ctx, "SELECT toString(getSetting('max_threads')), toTypeName(getSetting('max_threads'))").Scan(&mt, new(string)); err != nil {
		t.Fatalf("getSetting: %v", err)
	}
	t.Logf("n_rep %d (want 1 here), max_threads %s", nRep, mt)
	if nRep != 1 {
		t.Fatalf("n_rep %d, want 1 in CI (the Go cap derivation takes 1)", nRep)
	}
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	synth := f3Synth(fOrg, "u9@x")
	f3Exec(t, ctx, conn, f3Fixture(synth))
	f3Exec(t, ctx, conn, f6TSRFixture())
	// (-17) one f0 ci_pipeline_runs row in its OWN data part ('deleted': no read of the forms takes it), so the f0 org has a granule
	// that starts with it: the mark-level ORG-1 (mergeTreeIndex, first row of each granule) sees f0 in ci_pipeline_runs (the base fixture
	// writes the f0 rows after a b0 row in one part)
	f3Exec(t, ctx, conn, "INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, provider, status, started_at, last_synced) VALUES ('"+fOrg+"', '"+r1+"', 'runMark', 'github_actions', 'deleted', '2026-02-01 10:00:00', '2026-02-01 11:00:00')")
	// (-17) the F1 tiling of the fixture: every non-empty depth-3 cell its own part while N_max allows (f17Group), FLOOR-13902-17 filled
	tl := f17Tile(t, run, 3, map[string]int{"run": 20, "stmt2": 10, "stmt6": 7})
	forms := f17FillAll(tmpl, tl)

	// EQUAL: every family row of FLOOR-13902-12 (stmt1-30: the run parts MIN-merged, the hash parts of each split set MERGED) = the
	// FLOOR-13902-5 rows (stmt1-4), same data and range; each statement holds one control row with its own counts. PARTS-EQUAL: the
	// family rows of stmt3 + stmt17 + stmt18 = FLOOR-13902-9 stmt3, of stmt4 + stmt19 = FLOOR-13902-9 stmt4, and the parts' fam_rows sum
	// = the -9 fam_rows. SPLIT-EQUAL: the MERGE of each split set's hash parts = the FLOOR-13902-10 statement's rows, and the same with
	// join_use_nulls 1 on the parts.
	equal := func(phase, from, to string) map[string][]string {
		var r5 []map[string]string
		for _, label := range []string{"stmt1", "stmt2", "stmt3", "stmt4"} {
			got, err := run.query(phase+"-F5", "old-"+label, f6Fill(t, old[label], from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s FLOOR-5 %s: %v", phase, label, err)
			}
			r5 = append(r5, got...)
		}
		per := map[string][]string{}
		for _, label := range f6Labels {
			start := time.Now().UTC()
			got, err := run.query(phase, label, f6Fill(t, forms[label], from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s %s: %v", phase, label, err)
			}
			fam, ctl, cuts := 0, 0, map[string]bool{}
			for _, r := range got {
				if r["stmt"] != strings.TrimPrefix(label, "stmt") {
					t.Errorf("%s %s: row stmt %s", phase, label, r["stmt"])
				}
				if r["family"] == "_stmt" {
					ctl++
					continue
				}
				fam++
				if r["scope_id"] != "org" {
					cuts[r["scope_id"]] = true
				}
			}
			for _, r := range got {
				at, err := time.Parse("2006-01-02 15:04:05", r["read_at"])
				if r["orgs"] != "1" || r["fam_rows"] != fmt.Sprint(fam) || r["scopes_full"] != r["scopes_cut"] || (label != "stmt4" && label != "stmt19" && r["scopes_cut"] != fmt.Sprint(len(cuts))) ||
					r["fill_id"] != f3FillID || err != nil || at.Before(start.Add(-2*time.Second)) || at.After(time.Now().UTC().Add(2*time.Second)) {
					t.Errorf("%s %s: control columns %v (want orgs 1, fam_rows %d, scopes %d, fill %s, read_at now)", phase, label, r, fam, len(cuts), f3FillID)
					break
				}
			}
			if ctl != 1 {
				t.Errorf("%s %s: %d control rows, want 1", phase, label, ctl)
			}
			per[label] = f6Family(got)
		}
		for _, ps := range f10PartSets {
			got, err := run.query(phase+"-F9", ps.ref, f6Fill(t, ps.text, from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s FLOOR-13902-9 %s: %v", phase, ps.ref, err)
			}
			want, famRows := f6Family(got), ""
			for _, r := range got {
				if r["family"] == "_stmt" {
					famRows = r["fam_rows"]
				}
			}
			var union []string
			for _, label := range ps.parts {
				union = append(union, per[label]...)
			}
			union = f3Sorted(union)
			if strings.Join(want, "\n") != strings.Join(union, "\n") || famRows != fmt.Sprint(len(union)) {
				t.Errorf("%s [%s, %s] PARTS-EQUAL %s: FLOOR-13902-9 rows (fam_rows %s):\n %s\n parts %v:\n %s", phase, from, to, ps.ref, famRows,
					strings.Join(want, "\n "), ps.parts, strings.Join(union, "\n "))
			} else {
				t.Logf("PARTS-EQUAL %s [%s, %s]: FLOOR-13902-9 %s = the union of %v: %d family rows (the -9 fam_rows %s = the parts' sum)", phase, from, to,
					strings.TrimPrefix(ps.ref, "f9"), ps.parts, len(union), famRows)
			}
		}
		var merged []string
		for _, ss := range f11Sets {
			got, err := run.query(phase+"-F10", ss.ref, f6Fill(t, ss.text, from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s FLOOR-13902-10 %s: %v", phase, ss.ref, err)
			}
			want := f6Family(got)
			var parts, nulls [][]string
			raw := 0
			for _, label := range ss.parts {
				parts = append(parts, per[label])
				for _, r := range per[label] {
					if strings.HasPrefix(r, "_raw ") {
						raw++
					}
				}
				g, err := run.query(phase+"-JUN1", label, f6Fill(t, forms[label], from, to), 0, clickhouse.Settings{"join_use_nulls": 1})
				if err != nil {
					t.Fatalf("%s %s join_use_nulls 1: %v", phase, label, err)
				}
				nulls = append(nulls, f6Family(g))
			}
			m, mn := f11Merge(t, parts), f11Merge(t, nulls)
			if strings.Join(want, "\n") != strings.Join(m, "\n") || strings.Join(m, "\n") != strings.Join(mn, "\n") {
				t.Errorf("%s [%s, %s] SPLIT-EQUAL %s: FLOOR-13902-10 rows:\n %s\n MERGE of %v:\n %s\n MERGE with join_use_nulls 1:\n %s", phase, from, to, ss.ref,
					strings.Join(want, "\n "), ss.parts, strings.Join(m, "\n "), strings.Join(mn, "\n "))
			} else {
				t.Logf("SPLIT-EQUAL %s [%s, %s]: FLOOR-13902-10 %s = the MERGE of %v: %d family rows (%d '_raw' rows in the parts; join_use_nulls 1: the same)",
					phase, from, to, strings.TrimPrefix(ss.ref, "f10"), ss.parts, len(m), raw)
			}
			merged = append(merged, m...)
		}
		var rest []string
		for _, label := range f6Labels {
			if !f11InSet(label) {
				rest = append(rest, per[label]...)
			}
		}
		a, b := f6Family(r5), f6Merge(append(rest, merged...))
		if strings.Join(a, "\n") != strings.Join(b, "\n") {
			t.Errorf("%s [%s, %s]: FLOOR-11 family rows != FLOOR-5:\n FLOOR-5 %s\n FLOOR-11 %s", phase, from, to, strings.Join(a, "\n         "), strings.Join(b, "\n         "))
		} else {
			t.Logf("EQUAL %s [%s, %s]: %d family rows, FLOOR-13902-12 stmt1-30 (the 10 run parts MIN-merged, the 3 split sets MERGED) = FLOOR-13902-5 stmt1-4", phase, from, to, len(a))
		}
		return per
	}
	c1, cm := q1[:8], m1[:8]
	pass := equal("PASS", f3RunDay1, f3RunDayN)
	// parts: the 10 run parts (cityHash64(run_id) % 10), each text changed by mut, MIN-merged as the lib does.
	parts := func(phase string, mut func(string) string) []string {
		var out []string
		for _, label := range f6Parts {
			got, err := run.query(phase, label, f6Fill(t, mut(forms[label]), f3RunDay1, f3RunDayN), 0, nil)
			if err != nil {
				t.Fatalf("%s %s: SQL error: %v", phase, label, err)
			}
			out = append(out, f6Family(got)...)
		}
		return f6Merge(out)
	}
	same := func(s string) string { return s }
	s5 := []string{"testops_test_metrics_daily test_suite_results " + c1 + " 2026-02-02 2026-10-26 1",
		"testops_test_metrics_daily test_suite_results " + cm + " 2026-02-25 2026-10-26 1"}
	var passParts []string
	for _, label := range f6Parts {
		passParts = append(passParts, pass[label]...)
	}
	union := f6Merge(passParts)
	if strings.Join(union, "\n") != strings.Join(f3Sorted(s5), "\n") {
		t.Errorf("PASS parts merged rows:\n got  %s\n want %s", strings.Join(union, "\n      "), strings.Join(f3Sorted(s5), "\n      "))
	} else {
		t.Logf("PASS 10 run parts MIN-merged, exact: %s", strings.Join(union, " | "))
	}
	equal("QF1", "2020-01-01", f3RunDayN)
	equal("ZERO", "2026-04-17", "2026-04-19")

	// MUTANTS of the test-suite rule (each an exact WANT on the merged parts, the same change in every part) and of the org
	// filters of the 3 test_suite_results reads.
	fromTSR := "FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0')"
	mRow := func(day string) []string {
		return replaceRow(s5, "testops_test_metrics_daily test_suite_results "+cm+" 2026-02-25 2026-10-26 1", "testops_test_metrics_daily test_suite_results "+cm+" "+day+" 2026-10-26 1")
	}
	type mutant struct {
		kind string
		mut  func(string) string
		want []string
	}
	rep := func(from, to string) func(string) string {
		return func(s string) string { return f6ReplaceNth(t, s, from, to, 0, 1) }
	}
	keep := "a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma AND a.sr = 0"
	list := "tupleElement(x, 1) = a.ma OR a.sr = 1"
	mutants := []mutant{
		{"RULE-SLOT-ATTEMPT", rep(keep, "a.report_slot != '' AND a.nk > 0 AND a.sr = 0"), mRow("2026-02-11")},
		{"RULE-SLOT-RETIRED", rep(keep, "a.report_slot != '' AND a.nk > 0 AND tupleElement(a.best, 1) = a.ma"), mRow("2026-02-10")},
		{"RULE-SLOT-NONE", rep(keep, "a.report_slot != '' AND tupleElement(a.best, 1) = a.ma AND a.sr = 0"), mRow("1970-01-01")},
		{"RULE-LIST-RETIRED", rep(list, "tupleElement(x, 1) = a.ma"), mRow("2026-02-20")},
		{"RULE-LIST-NEWEST", rep(list, "tupleElement(x, 1) >= 0 OR a.sr = 1"), mRow("2026-04-02")},
		{"RULE-LEGACY-DAY", rep("v.report_slot = '' AND v.has_day", "v.report_slot = ''"), mRow("1970-01-01")},
		{"RULE-LEGACY-ANTI", rep("NOT has(b.ls, tupleElement(x, 1))", "1"), replaceRow(mRow("2026-02-20"), "testops_test_metrics_daily test_suite_results "+c1+" 2026-02-02 2026-10-26 1", "testops_test_metrics_daily test_suite_results "+c1+" 2026-01-10 2026-10-26 1")},
	}
	for _, m := range mutants {
		g := parts("MUTANT-"+m.kind, m.mut)
		if strings.Join(g, "\n") == strings.Join(f3Sorted(s5), "\n") {
			t.Errorf("MUTANT-%s parts did not change the output", m.kind)
		} else if strings.Join(g, "\n") != strings.Join(f3Sorted(m.want), "\n") {
			t.Errorf("MUTANT-%s parts rows:\n got  %s\n want %s", m.kind, strings.Join(g, "\n      "), strings.Join(f3Sorted(m.want), "\n      "))
		} else {
			t.Logf("MUTANT-%s parts CHANGED, exact: %s", m.kind, strings.Join(g, " | "))
		}
	}
	// ORG-READ: the ONE test_suite_results read of every part without its org filter (every org's rows) = the FLOOR-13902-5 stmt2
	// test_suite_results rows with its ONE read's org filter dropped the same way (equal rule under the mutant), and != the PASS rows.
	orgRead := func(s string) string {
		return f6ReplaceNth(t, s, fromTSR, strings.Replace(fromTSR, "'f0f0f0f0'", "''", 1), 0, 1)
	}
	gotOld, err := run.query("MUTANT-ORG-READ-F5", "old-stmt2", f6Fill(t, orgRead(old["stmt2"]), f3RunDay1, f3RunDayN), 0, nil)
	if err != nil {
		t.Fatalf("MUTANT-ORG-READ FLOOR-5 stmt2: %v", err)
	}
	var wantOrg []string
	for _, r := range f6Family(gotOld) {
		if strings.HasPrefix(r, "testops_test_metrics_daily ") {
			wantOrg = append(wantOrg, r)
		}
	}
	if g := parts("MUTANT-ORG-READ", orgRead); strings.Join(g, "\n") == strings.Join(f3Sorted(s5), "\n") {
		t.Errorf("MUTANT-ORG-READ parts did not change the output")
	} else if strings.Join(g, "\n") != strings.Join(wantOrg, "\n") {
		t.Errorf("MUTANT-ORG-READ parts rows:\n got  %s\n want (FLOOR-5 stmt2, same mutant) %s", strings.Join(g, "\n      "), strings.Join(wantOrg, "\n      "))
	} else {
		t.Logf("MUTANT-ORG-READ parts CHANGED, = FLOOR-13902-5 stmt2 with the same mutant, exact: %s", strings.Join(g, " | "))
	}
	// ORG mutant of every split statement (all prefixes -> b0): the output moves (the 10 parts as one merge; each hash-split set as one
	// MERGE, below).
	for _, label := range []string{"stmt7"} {
		n := strings.Count(forms[label], "'f0f0f0f0'")
		got, err := run.query("MUTANT-ORG", label, f6Fill(t, strings.ReplaceAll(forms[label], "'f0f0f0f0'", "'b0000000'"), f3RunDay1, f3RunDayN), 0, nil)
		if err != nil {
			t.Fatalf("MUTANT-ORG %s: %v", label, err)
		}
		if strings.Join(f6Family(got), "\n") == strings.Join(pass[label], "\n") {
			t.Errorf("MUTANT-ORG %s did not change the output", label)
		} else {
			t.Logf("MUTANT-ORG %s CHANGED (%d places)", label, n)
		}
	}
	for _, ss := range f11Sets {
		var mutated, base [][]string
		for _, label := range ss.parts {
			got, err := run.query("MUTANT-ORG", label, f6Fill(t, strings.ReplaceAll(forms[label], "'f0f0f0f0'", "'b0000000'"), f3RunDay1, f3RunDayN), 0, nil)
			if err != nil {
				t.Fatalf("MUTANT-ORG %s: %v", label, err)
			}
			mutated = append(mutated, f6Family(got))
			base = append(base, pass[label])
		}
		if strings.Join(f11Merge(t, mutated), "\n") == strings.Join(f11Merge(t, base), "\n") {
			t.Errorf("MUTANT-ORG %s: the MERGE of its %d hash parts did not change", ss.ref, len(ss.parts))
		} else {
			t.Logf("MUTANT-ORG %s: the MERGE of its %d hash parts CHANGED", ss.ref, len(ss.parts))
		}
	}
	if g := parts("MUTANT-ORG", func(s string) string { return strings.ReplaceAll(s, "'f0f0f0f0'", "'b0000000'") }); strings.Join(g, "\n") == strings.Join(union, "\n") {
		t.Errorf("MUTANT-ORG parts did not change the output")
	} else {
		t.Logf("MUTANT-ORG the 10 parts CHANGED (%d places each)", strings.Count(forms["stmt5"], "'f0f0f0f0'"))
	}

	// RANDOM: 3 salts x 20000 pseudo-random suite rows (40 runs per salt over the 10 parts); the merged parts = the FLOOR-5 stmt2
	// test_suite_results rows (window rule).
	var allRandom []string
	for salt := 1; salt <= 3; salt++ {
		sql, repos := f6RandomTSR(salt, 20000)
		f3Exec(t, ctx, conn, sql)
		allRandom = append(allRandom, repos...)
		got5, err := run.query("RANDOM-F5", "old-stmt2", f6Fill(t, old["stmt2"], f3RunDay1, f3RunDayN), 0, nil)
		if err != nil {
			t.Fatalf("RANDOM FLOOR-5 stmt2: %v", err)
		}
		var a []string
		for _, r := range f6Family(got5) {
			if strings.HasPrefix(r, "testops_test_metrics_daily ") {
				a = append(a, r)
			}
		}
		b := parts("RANDOM", same)
		var mine []string
		for _, r := range b {
			for _, rp := range repos {
				if strings.Contains(r, " "+rp[:8]+" ") {
					mine = append(mine, r)
				}
			}
		}
		if strings.Join(a, "\n") != strings.Join(b, "\n") || len(mine) != 3 {
			t.Errorf("RANDOM salt %d: merged parts != FLOOR-5 window rule:\n FLOOR-5 %s\n FLOOR-9 %s", salt, strings.Join(a, "\n         "), strings.Join(b, "\n         "))
		} else {
			t.Logf("RANDOM salt %d EQUAL (%d rows): %s", salt, len(b), strings.Join(mine, " | "))
		}
	}
	// PARTS: every part outputs every stored scope (no part filter on the stored arm); the merge = the full rows. DROP-PART p (its 2
	// run-hash filters -> % 20 = 20 + p, never true): the part then says 'none' in every scope, and the merge = the MIN over the
	// other 9 parts (exact, from their own rows).
	perPart := map[string][]string{}
	var all []string
	for _, label := range f6Parts {
		got, err := run.query("PARTS", label, f6Fill(t, forms[label], f3RunDay1, f3RunDayN), 0, nil)
		if err != nil {
			t.Fatalf("PARTS %s: %v", label, err)
		}
		perPart[label] = f6Family(got)
		all = append(all, perPart[label]...)
	}
	full := f6Merge(all)
	for _, label := range f6Parts {
		days := 0
		for _, r := range perPart[label] {
			if !strings.Contains(r, " none ") {
				days++
			}
		}
		t.Logf("PARTS %s (part %d): %d rows (%d with a raw day) of %d merged", label, f6Specs[label].part, len(perPart[label]), days, len(full))
		if len(perPart[label]) != len(full) {
			t.Errorf("PARTS %s: %d rows, want %d (every stored scope in every part)", label, len(perPart[label]), len(full))
		}
	}
	changed := 0
	for _, label := range f6Parts {
		p := f6Specs[label].part
		ph := "{{F1_RAW_S" + strings.TrimPrefix(label, "stmt") + "}}"
		if c := strings.Count(chmigrate.StripLineComments(tmpl[label]), ph); c != 2 {
			t.Fatalf("DROP-PART %s: %d F1 raw placeholders, want 2 (the ONE test_suite_results read + u_part)", label, c)
		}
		got, err := run.query("MUTANT-DROP-PART", label, f6Fill(t, f17FillOne(tmpl[label], label, tl, true), f3RunDay1, f3RunDayN), 0, nil)
		if err != nil {
			t.Fatalf("MUTANT-DROP-PART %s: %v", label, err)
		}
		dropped := f6Family(got)
		var others []string
		for _, o := range f6Parts {
			if o != label {
				others = append(others, perPart[o]...)
			}
		}
		none := 0
		for _, r := range dropped {
			if strings.Contains(r, " none ") {
				none++
			}
		}
		merged := f6Merge(append(append([]string(nil), others...), dropped...))
		want := f6Merge(others)
		if none != len(dropped) || len(dropped) != len(full) || strings.Join(merged, "\n") != strings.Join(want, "\n") {
			t.Errorf("MUTANT-DROP-PART %s: %d rows (%d none), merge %v, want every row none and the merge of the other 9 %v", label, len(dropped), none, merged, want)
			continue
		}
		state := "UNCHANGED"
		if strings.Join(merged, "\n") != strings.Join(full, "\n") {
			state = "CHANGED"
			changed++
		}
		t.Logf("MUTANT-DROP-PART %s (part %d): every row 'none' (%d), merge = the other 9 parts, %s vs the full merge", label, p, none, state)
	}
	if changed == 0 {
		t.Errorf("MUTANT-DROP-PART: no part held a scope's first day (the fixture must spread the MIN over the parts)")
	}
	// SPLIT DROP-PART: hash part p of a split set with every hash filter "% n = p" -> "% n = n + p" (never true): only its control
	// row; the MERGE of the other parts then differs from the full MERGE for at least one part of each set (each part holds data
	// the merge needs).
	for _, ss := range f11Sets {
		var full [][]string
		for _, label := range ss.parts {
			full = append(full, pass[label])
		}
		fullM := f11Merge(t, full)
		splitChanged := 0
		for i, label := range ss.parts {
			n := strings.TrimPrefix(label, "stmt")
			body := chmigrate.StripLineComments(tmpl[label])
			if ss.ref != "f10stmt1" {
				if c := strings.Count(body, "{{F1_RAW_S"+n+"}}") + strings.Count(body, "{{F1_STO_S"+n+"}}"); c != ss.hashes {
					t.Fatalf("SPLIT DROP-PART %s: %d F1 placeholders, want %d", label, c, ss.hashes)
				}
			}
			text := f17FillOne(tmpl[label], label, tl, true)
			if ss.ref == "f10stmt1" {
				sp := f6Specs[label]
				pat := fmt.Sprintf("%% %d = %d", sp.n, sp.part)
				if c := strings.Count(body, pat); c != ss.hashes {
					t.Fatalf("SPLIT DROP-PART %s: %d hash filters %q, want %d", label, c, pat, ss.hashes)
				}
				text = strings.ReplaceAll(tmpl[label], pat, fmt.Sprintf("%% %d = %d", sp.n, sp.n+sp.part))
			}
			got, err := run.query("MUTANT-SPLIT-DROP-PART", label, f6Fill(t, text, f3RunDay1, f3RunDayN), 0, nil)
			if err != nil {
				t.Fatalf("MUTANT-SPLIT-DROP-PART %s: %v", label, err)
			}
			if d := f6Family(got); len(d) != 0 {
				t.Errorf("MUTANT-SPLIT-DROP-PART %s: %d family rows %v, want 0 (only its control row)", label, len(d), d)
			}
			var others [][]string
			for j, o := range ss.parts {
				if j != i {
					others = append(others, pass[o])
				}
			}
			state := "UNCHANGED"
			if m := f11Merge(t, others); strings.Join(m, "\n") != strings.Join(fullM, "\n") {
				state = "CHANGED"
				splitChanged++
			}
			t.Logf("MUTANT-SPLIT-DROP-PART %s (part %d of %s, %d rows in PASS): 0 family rows; the MERGE of the other %d parts %s vs the full MERGE (%d rows)",
				label, i, ss.ref, len(pass[label]), len(ss.parts)-1, state, len(fullM))
		}
		if splitChanged == 0 {
			t.Errorf("MUTANT-SPLIT-DROP-PART %s: no part changed the MERGE (the fixture must spread the set over its parts)", ss.ref)
		}
	}
	run.checkLog(db)

	// Q0: a code-241 query at T (and a code-395 one), then Q0 over [T - 60 s, T + 120 s] with the swapped window literals.
	q0 := forms["Q0"]
	trigger := fmt.Sprintf("f6-q0-trigger-%d", time.Now().UnixNano())
	var at time.Time
	if err := conn.QueryRow(ctx, "SELECT now('UTC')").Scan(&at); err != nil {
		t.Fatal(err)
	}
	var sink uint64
	if err := conn.QueryRow(clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": trigger, "max_memory_usage": 20000000})),
		"SELECT length(groupArray(number)) FROM numbers(50000000)").Scan(&sink); err == nil || !strings.Contains(err.Error(), "241") {
		t.Fatalf("Q0 trigger: err %v, want code 241", err)
	}
	if err := conn.QueryRow(clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"log_comment": trigger + "-395"})), "SELECT throwIf(1, 'x')").Scan(&sink); err == nil {
		t.Fatalf("Q0 control trigger did not fail")
	}
	if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatal(err)
	}
	q0At := func(text string, from, to time.Time) string {
		return strings.NewReplacer("'2031-01-02 03:04:00'", "'"+from.Format("2006-01-02 15:04:05")+"'", "'2031-01-02 03:07:00'", "'"+to.Format("2006-01-02 15:04:05")+"'",
			"'2031-01-02'", "'"+at.Format("2006-01-02")+"'").Replace(text)
	}
	q0Rows := func(phase, text string) []string {
		got, err := run.query(phase, "Q0", q0At(text, at.Add(-60*time.Second), at.Add(120*time.Second)), 0, nil)
		if err != nil {
			t.Fatalf("%s Q0: %v", phase, err)
		}
		var out []string
		for _, r := range got {
			if strings.HasPrefix(r["log_comment"], trigger) {
				out = append(out, r["log_comment"]+" n="+r["n"]+" replicas="+r["replicas"])
			} else {
				t.Logf("%s Q0 other row: log_comment %q n %s", phase, r["log_comment"], r["n"])
			}
		}
		sort.Strings(out)
		return out
	}
	if got := q0Rows("Q0-PASS", q0); strings.Join(got, "|") != trigger+" n=1 replicas=1" {
		t.Errorf("Q0 PASS rows %v, want [%s n=1 replicas=1]", got, trigger)
	} else {
		t.Logf("Q0 PASS: 1 row n=1 (the code-241 query; the code-395 query in the window is not counted)")
	}
	if got := q0Rows("Q0-MUTANT-CODE", f6ReplaceNth(t, q0, "  AND (exception_code = 241 OR position(exception, 'OvercommitTracker') > 0) AND cost_gate = 0", "  AND cost_gate = 0", 0, 1)); len(got) != 2 {
		t.Errorf("Q0 MUTANT-CODE rows %v, want 2 (the 395 query counted too)", got)
	} else {
		t.Logf("Q0 MUTANT-CODE CHANGED: %v", got)
	}
	if got, err := run.query("Q0-FIRE", "Q0", q0At(f6ReplaceNth(t, q0, "throwIf(ql_rows >= 9000000, 'STOP-COST-GATE')", "throwIf(ql_rows >= 0, 'STOP-COST-GATE')", 0, 1), at.Add(-60*time.Second), at.Add(120*time.Second)), 0, nil); err == nil || !strings.Contains(err.Error(), "STOP-COST-GATE") {
		t.Errorf("Q0 FIRE: rows %v err %v, want STOP-COST-GATE", got, err)
	} else {
		t.Logf("Q0 FIRE: code 395 STOP-COST-GATE")
	}
	run.checkLog(db)
}

// f6Scale inserts n rows into table in 9 parts (merges are stopped): generateRandom values, with the org, repo, day, time and
// a few key columns drawn so that the reads group, join and dedupe as on prod (special: per-column overrides).
func f6Scale(t *testing.T, ctx context.Context, conn driver.Conn, table string, n, parts, seed int, repos []string, special map[string]string, where string) {
	t.Helper()
	rows, err := conn.Query(ctx, "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = ? AND default_kind NOT IN ('MATERIALIZED', 'ALIAS', 'EPHEMERAL') ORDER BY position", table)
	if err != nil {
		t.Fatalf("columns %s: %v", table, err)
	}
	var names, structure, exprs []string
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			t.Fatal(err)
		}
		base := typ
		for _, p := range []string{"LowCardinality(", "Nullable("} {
			if strings.HasPrefix(base, p) {
				base = strings.TrimSuffix(strings.TrimPrefix(base, p), ")")
			}
		}
		names = append(names, "`"+name+"`")
		structure = append(structure, name+" "+typ)
		cast := func(e string) string { return "CAST(" + e + " AS " + typ + ")" }
		e, ok := special[name]
		switch {
		case ok:
			e = cast(e)
		case name == "org_id":
			e = cast("'" + fOrg + "'")
		case name == "repo_id":
			e = cast("arrayElement(['" + strings.Join(repos, "', '") + "'], 1 + rand(1) % " + fmt.Sprint(len(repos)) + ")")
		case strings.HasPrefix(base, "DateTime"):
			e = cast("toDateTime('2026-10-01 00:00:00', 'UTC') + rand(3) % 2160000")
		case strings.HasPrefix(base, "Date"):
			e = cast("toDate('2026-10-01') + rand(2) % 25")
		case name == "retracted":
			e = cast("rand(4) % 5 = 0")
		case name == "is_deleted":
			e = cast("rand(5) % 10 = 0")
		case name == "ordering_contract":
			e = cast("2")
		case name == "superseded_by":
			e = cast("NULL")
		case name == "row_view":
			e = cast("arrayElement(['', 'org', 'team'], 1 + rand(6) % 3)")
		case name == "status":
			e = cast("arrayElement(['success', 'failure', 'deleted', 'running', 'canceled', ' Cancelled '], 1 + rand(8) % 6)")
		case name == "author_email" || name == "user_identity" || name == "identity_id":
			e = cast("concat('u', toString(rand(9) % 5000))")
		default:
			e = "`" + name + "`"
		}
		exprs = append(exprs, e)
	}
	_ = rows.Close()
	if len(names) == 0 {
		t.Fatalf("no columns for %s", table)
	}
	start := time.Now()
	for b := 0; b < parts; b++ {
		src := fmt.Sprintf("generateRandom('%s', %d, 16, 4)", strings.ReplaceAll(strings.Join(structure, ", "), "'", "\\'"), seed+b)
		if where != "" {
			// hn = a row number the specials and the filter may use (a one-part fixture: the filter keeps the rows of one run part)
			src = fmt.Sprintf("(SELECT *, rowNumberInAllBlocks() AS hn FROM %s LIMIT %d) WHERE %s", src, 20*n/parts, where)
		}
		q := fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM %s LIMIT %d", table, strings.Join(names, ", "), strings.Join(exprs, ", "), src, n/parts)
		if err := conn.Exec(ctx, q); err != nil {
			t.Errorf("scale %s: %v\n%s", table, err, q)
			return
		}
	}
	t.Logf("SCALE %s: +%d rows in %d parts (seed %d), %s", table, n/parts*parts, parts, seed, time.Since(start).Round(time.Millisecond))
}

func f6Repos(prefix string, n int) []string {
	var out []string
	for i := 1; i <= n; i++ {
		out = append(out, fmt.Sprintf("%s%02d0000-0000-4000-8000-0000000000%02d", prefix, i, i))
	}
	return out
}

// f10SizeRow checks one SIZE row against the Go derivation of the gate of its FLOOR statement (sp): u = the gate U (a run part:
// mem_in.1 + u_part, the same byteSize expression), k, u_limit, margin_ok, stmt_cap = the statement's read_rows_cap, cap_ok.
func f10SizeRow(t *testing.T, ctx context.Context, conn driver.Conn, phase, label string, sp f6Spec, r map[string]string) (string, string) {
	t.Helper()
	m := sp.meta(t, ctx, conn)
	limit := (1073741824 - sp.B - 1) / sp.K
	kind, up := "meta", ""
	if sp.parted {
		kind = "scan"
		up = fmt.Sprintf("part %d SIZE u=%s gate U=%d (u_part %d)", sp.part, r["u"], m.u, m.up)
	}
	if sp.split {
		// the SIZE u of a hash part = its u_part scan over every day (sp.from ""); the FLOOR u_part at a chunk is <= it
		kind = "scan"
		at := sp
		at.from, at.to = f3RunDay1, f3RunDayN
		mc := at.meta(t, ctx, conn)
		if mc.u > m.u {
			t.Errorf("%s %s: the FLOOR u_part at [%s, %s] %d > the SIZE u (every day) %d", phase, label, f3RunDay1, f3RunDayN, mc.u, m.u)
		}
		up = fmt.Sprintf("%s (hash part %d of %d) SIZE u=%s (every day) >= gate U at [%s, %s] %d", label, sp.part, sp.n, r["u"], f3RunDay1, f3RunDayN, mc.u)
	}
	ok8, okCap := "0", "0"
	if 5*m.u < 4*limit {
		ok8 = "1"
	}
	if m.capRows < 20000000 {
		okCap = "1"
	}
	if r["u_kind"] != kind || r["u"] != fmt.Sprint(m.u) || r["k"] != fmt.Sprint(sp.K) || r["u_limit"] != fmt.Sprint(limit) || r["margin_ok"] != ok8 ||
		r["stmt_cap"] != fmt.Sprint(m.capRows) || r["cap_ok"] != okCap {
		t.Errorf("%s %s: row %v, want u_kind %s u %d (the gate U), k %d, u_limit %d, margin_ok %s, stmt_cap %d (the statement's read_rows_cap), cap_ok %s",
			phase, label, r, kind, m.u, sp.K, limit, ok8, m.capRows, okCap)
	}
	return fmt.Sprintf("%s %s u=%s/%s margin_ok=%s stmt_cap=%s cap_ok=%s", label, r["u_kind"], r["u"], r["u_limit"], r["margin_ok"], r["stmt_cap"], r["cap_ok"]), up
}

// f10UWhole = the parts_columns bytes of the named columns of the grouped scans of a SIZE scan call (every org, active parts).
func f10UWhole(t *testing.T, ctx context.Context, conn driver.Conn, tables []string) uint64 {
	t.Helper()
	var pairs []string
	for _, table := range tables {
		for _, c := range f6Pairs[table] {
			pairs = append(pairs, fmt.Sprintf("('%s', '%s')", table, c))
		}
	}
	var whole uint64
	if err := conn.QueryRow(ctx, "SELECT sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN ("+strings.Join(pairs, ", ")+"))) FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('"+strings.Join(tables, "', '")+"')").Scan(&whole); err != nil {
		t.Fatalf("u_whole: %v", err)
	}
	return whole
}

// f10SizeColumns: the query read only system.* (and, in a scan call, the named columns of its scanned tables); returns the data column count.
func f10SizeColumns(t *testing.T, phase string, q f6QL, scanned []string) int {
	t.Helper()
	data := 0
	for _, col := range q.columns {
		parts := strings.SplitN(strings.ReplaceAll(col, "`", ""), ".", 3)
		if (len(parts) == 3 && parts[0] == "system") || strings.HasPrefix(strings.ReplaceAll(col, "`", ""), "_table_function.clusterAllReplicas.") {
			continue // system tables; clusterAllReplicas('default', system.one) logs as _table_function.clusterAllReplicas.dummy
		}
		known := false
		for _, table := range scanned {
			if len(parts) == 3 && parts[1] == table {
				for _, c := range f6Pairs[table] {
					known = known || c == parts[2]
				}
			}
		}
		if !known {
			t.Errorf("%s: query_log column %s is neither system.* nor (scan call) a named column of a scanned table %v", phase, col, scanned)
		}
		data++
	}
	return data
}

// f10SizeStmt = one SIZE-13902-5 statement (one connector call): the card cut text, the FLOOR-13902-12 rows it prints (by stmt), its
// kind (meta: system tables only; tsr: + the grouped test_suite_results scan; split: + one grouped scan per table of a split set) and
// the scanned tables.
type f10SizeStmt struct {
	text   string
	labels []string
	kind   string
	tables []string
}

func f10SizeSplit(t *testing.T) []f10SizeStmt {
	t.Helper()
	sts := floor2Split(f6Size)
	want := [][]string{{"stmt7"}, {"stmt3", "stmt17"}, {"stmt4", "stmt18", "stmt19"}, f6Parts}
	kinds := []string{"meta", "meta", "meta", "tsr"}
	for _, ss := range f11Sets {
		want = append(want, ss.parts)
		kinds = append(kinds, "split")
	}
	if len(sts) != len(want) {
		t.Fatalf("SIZE-13902-5: %d statements, want %d", len(sts), len(want))
	}
	var out []f10SizeStmt
	for i, st := range sts {
		marker := fmt.Sprintf("-- stmt%d ", i+1)
		if st.label != fmt.Sprintf("stmt%d", i+1) || strings.Count(st.text, marker) != 1 {
			t.Fatalf("SIZE-13902-5 statement %d: label %q, marker %q not once", i+1, st.label, marker)
		}
		var tables []string
		switch kinds[i] {
		case "tsr":
			tables = []string{"test_suite_results"}
		case "split":
			tables = f6Specs[want[i][0]].scanned()
		}
		out = append(out, f10SizeStmt{text: st.text[strings.Index(st.text, marker):], labels: want[i], kind: kinds[i], tables: tables})
	}
	return out
}

// f10SizeOwn = the Go derivation of a SIZE-13902-5 statement's own read_rows_cap (n_rep 1) and memory bound (file header):
// meta, a arms: (a + 1) x PC + (a + 1) x P + a + 1 and 1024 x (PC + P) + B; tsr: 3 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2
// and 1 x u_whole + B; split: 2 x PC + 3 x P + ceil(1.25 x (marks x 8192 + PT)) + 2 over its tables and 1 x u_whole + B.
func f10SizeOwn(t *testing.T, ctx context.Context, conn driver.Conn, s f10SizeStmt) (uint64, uint64) {
	t.Helper()
	var pc, p uint64
	if err := conn.QueryRow(ctx, "SELECT (SELECT count() FROM system.parts_columns WHERE database = currentDatabase()), (SELECT count() FROM system.parts WHERE database = currentDatabase())").Scan(&pc, &p); err != nil {
		t.Fatalf("pc / p rows: %v", err)
	}
	if s.kind == "meta" {
		a := uint64(len(s.labels))
		return (a+1)*pc + (a+1)*p + a + 1, 1024*(pc+p) + 402653184
	}
	var marks, parts uint64
	if err := conn.QueryRow(ctx, "SELECT sum(marks), count() FROM system.parts WHERE active AND database = currentDatabase() AND table IN ('"+strings.Join(s.tables, "', '")+"')").Scan(&marks, &parts); err != nil {
		t.Fatalf("scan marks: %v", err)
	}
	pcReads := uint64(3)
	if s.kind == "split" {
		pcReads = 2
		if f13Info(s.labels[0]) {
			pcReads = 3 // (-14) calls 6-7 also read parts_columns for the INFO rows: 3 x PC (pc_rows, u_whole, the INFO read)
		}
	}
	return pcReads*pc + 3*p + (5*(marks*8192+parts)+3)/4 + 2, f10UWhole(t, ctx, conn, s.tables) + 402653184
}

// f13Info (-14): the SIZE-13902-7 calls of the stmt2 / stmt6 sets (calls 6, 7) also print the INFO rows (META per table of the set).
func f13Info(label string) bool { return label == "stmt2" || label == "stmt6" }

// f10SizeInfo (-12 INFO; -14: f13Info): the split calls of the stmt2 / stmt6 sets (calls 6-7) print one INFO row per table of its set (stmt 0, k 0, u_kind
// 'info:<table>', u = the META bytes of the table's named columns, every org; u_limit 0, margin_ok 1, cap_ok 1, stmt_cap 0) and their sum
// = the FLOOR-13902-10 statement's gate U (f10stmt2 / f10stmt6 meta); every other call prints none.
func f10SizeInfo(t *testing.T, ctx context.Context, conn driver.Conn, ph string, s f10SizeStmt, info []map[string]string, capRows uint64) {
	t.Helper()
	ref := "f10" + s.labels[0]
	if s.kind != "split" || !f13Info(s.labels[0]) {
		if len(info) != 0 {
			t.Errorf("%s: %d INFO rows, want 0", ph, len(info))
		}
		return
	}
	want := f6Specs[ref].names()
	var got []string
	var sum uint64
	for _, r := range info {
		table := strings.TrimPrefix(r["u_kind"], "info:")
		got = append(got, table)
		var u uint64
		q := "SELECT " + (f6Spec{whole: []string{table}}).wholeSum() + " FROM system.parts_columns WHERE database = currentDatabase() AND table = '" + table + "'"
		if err := conn.QueryRow(ctx, q).Scan(&u); err != nil {
			t.Fatalf("%s INFO %s: %v", ph, table, err)
		}
		if r["stmt"] != "0" || r["k"] != "0" || r["u"] != fmt.Sprint(u) || r["u_limit"] != "0" || r["margin_ok"] != "1" || r["cap_ok"] != "1" || r["stmt_cap"] != "0" || r["read_rows_cap"] != fmt.Sprint(capRows) {
			t.Errorf("%s INFO %s: row %v, want stmt 0, k 0, u %d (META), u_limit 0, margin_ok 1, cap_ok 1, stmt_cap 0, read_rows_cap %d", ph, table, r, u, capRows)
		}
		sum += u
	}
	m := f6Specs[ref].meta(t, ctx, conn)
	if strings.Join(got, " ") != strings.Join(want, " ") || sum != m.u {
		t.Errorf("%s INFO: tables %v (want %v), sum %d, want the %s gate U %d", ph, got, want, sum, ref, m.u)
	} else {
		t.Logf("SIZE %s INFO: %d tables, sum %d = the %s gate U (META, every org)", ph, len(got), sum, ref)
	}
}

// f10SizeRun runs the 7 SIZE-13902-5 statements in file order, one call each (threads > 0 sets max_threads; mut(i, text) changes
// call i), and STOPS at the first error. Each call: its rows = exactly its labels, every row = the Go derivation of its FLOOR-13902-10
// gate (f10SizeRow), read_rows_cap = the Go derivation of its own cap, [QueryFinish], read_rows <= that cap, memory_usage <= its own
// bound, columns read = system.* (+ the 11 test_suite_results columns in the scan call). Returns the rows by label, the index of the
// failed call (-1: none) and its error.
func f10SizeRun(t *testing.T, ctx context.Context, conn driver.Conn, run *f6Run, phase string, threads int, mut func(int, string) string) (map[string]map[string]string, int, error) {
	t.Helper()
	out := map[string]map[string]string{}
	var line, upLine []string
	for i, s := range f10SizeSplit(t) {
		text := s.text
		if mut != nil {
			text = mut(i, text)
		}
		capRows, bound := f10SizeOwn(t, ctx, conn, s)
		ph := fmt.Sprintf("%s-call%d", phase, i+1)
		got, err := run.query(ph, "size", text, threads, nil)
		comment := run.log[len(run.log)-1].comment
		run.log = run.log[:len(run.log)-1]
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		q := f6QueryLog(t, ctx, conn, comment)
		if err != nil {
			t.Logf("SIZE %s: STOP at call %d: err %v; query_log %v read_rows %d; own cap %d, own memory bound %d", ph, i+1, err, q.types, q.read, capRows, bound)
			return out, i, err
		}
		var labels []string
		var info []map[string]string
		for _, r := range got {
			if strings.HasPrefix(r["u_kind"], "info:") {
				info = append(info, r)
				continue
			}
			label := "stmt" + r["stmt"]
			labels = append(labels, label)
			sp, ok := f6Specs[label]
			if !ok {
				t.Errorf("%s: row stmt %s", ph, r["stmt"])
				continue
			}
			if r["read_rows_cap"] != fmt.Sprint(capRows) {
				t.Errorf("%s %s: read_rows_cap %s, want %d (the Go derivation of this call's own cap)", ph, label, r["read_rows_cap"], capRows)
			}
			l, up := f10SizeRow(t, ctx, conn, ph, label, sp, r)
			line = append(line, l)
			if up != "" {
				upLine = append(upLine, up)
			}
			out[label] = r
		}
		if strings.Join(labels, " ") != strings.Join(s.labels, " ") {
			t.Errorf("%s: rows %v, want %v", ph, labels, s.labels)
		}
		f10SizeInfo(t, ctx, conn, ph, s, info, capRows)
		if len(q.types) != 1 || q.types[0] != "QueryFinish" || q.read > capRows {
			t.Errorf("%s: query_log %v read_rows %d, want [QueryFinish] and <= its own read_rows_cap %d", ph, q.types, q.read, capRows)
		}
		if q.memory > bound {
			t.Errorf("%s: memory_usage %d > its own bound %d", ph, q.memory, bound)
		}
		data := f10SizeColumns(t, ph, q, s.tables)
		t.Logf("SIZE %s: %d rows %v; read_rows %d <= own cap %d; memory_usage %d <= own bound %d (peak/bound %.3f); %d columns read (%d data); %d chars sent",
			ph, len(got), labels, q.read, capRows, q.memory, bound, float64(q.memory)/float64(bound), len(q.columns), data, len(text)+1)
	}
	t.Logf("SIZE %s: 7 calls, %d rows: %s", phase, len(out), strings.Join(line, "; "))
	t.Logf("SIZE %s u_part: SIZE (the grouped scans) = the gate U of every run part (mem_in.1 + u_part) and every hash part (u_part, every day): %s", phase, strings.Join(upLine, "; "))
	return out, -1, nil
}

// TestFloor13902v6PeakMemoryWithinTheGateBound (FLOOR-13902-10, K 6; the 10 run parts K 16; SIZE-13902-3 + SIZE-13902-2 at every size; at S1-S3 the
// FLOOR-13902-9 stmt3 / stmt4 rows = the union of their parts' rows): the scaled fixture grows in 3 equal steps S1, S2, S3 (one part
// per step and table; S3 = the FLOOR-13902-7 PEAK fixture: 360,000 / 7,998 rows in 3 parts, the same generateRandom seeds), then the
// ADVERSE test_suite_results rows in 2 steps A1 (1 part) and A2 (+2 parts; A2 = the FLOOR-13902-7 ADVERSE fixture), then 3 PROD-BAND steps
// P1-P3 (every part, U >= 14 MB per part), then 1 HEAVY step of part-0 runs only (H1, stmt5; it FIRES the K 16 gate). At each size every
// statement runs at max_threads 1 and 16. A statement whose derived bound is >= 1 GiB must STOP-MEM-GATE before start (the gate at
// the old size); its peak at that size is then measured with the same text and the gate's K set to 0 (the data path is unchanged).
// Slope = (peak2 - peak1) / (U2 - U1) per pair of sizes: every slope <= K, and the line from the largest-U point that the gate lets
// run, at the max slope, stays < 1 GiB at the gate limit U.
// (-15, acp ruling for push 3) the K measure runs as 3 top-level cells by set, each its own split-by-test row in
// ci/go_integration_shards.d/internal__chmigrate.tsv: the stmt2 / stmt6 set parts (+ the B band), the 20 test-suite run parts (+ the
// A / P / H steps), and every other statement (+ the SIZE FIRE-COST calls).
func TestFloor13902v15PeakSplitSets(t *testing.T) {
	t.Skip("FLOOR-13902-16 stage 1: the hash-split shape is VOID (PLAN-13902-38-6 / -8: the read does not fall with N); the K measure returns on the key-range shape")
	f13Peak(t, "split")
}

func TestFloor13902v15PeakRunParts(t *testing.T) {
	t.Skip("FLOOR-13902-16 stage 1: the hash-split shape is VOID (PLAN-13902-38-6 / -8: the read does not fall with N); the K measure returns on the key-range shape")
	f13Peak(t, "run")
}

// TestFloor13902v17PeakSplitSets / TestFloor13902v17PeakRunParts: the K measure of the FLOOR-13902-17 F1 parts (f13Peak, F1 tiling of 4
// parts per set from the S1 cells; PLAN-13902-38-8 (b)): every point peak <= K x U + B (U with the edge), slopes per T1 / T2 / T4 / T16.
// The "other" statements are byte-equal to FLOOR-13902-15 (measured on push 3, job 144014639841, PASS): no v17 cell.
func TestFloor13902v17PeakSplitSets(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): the F1 run-cell / range shape is VOID; SIZE-13902-11 cells (floor13902_18) replace it")
	f13Peak(t, "split")
}

func TestFloor13902v17PeakRunParts(t *testing.T) {
	t.Skip("method (B) (PLAN-13902-38-15 s6): the F1 run-cell / range shape is VOID; SIZE-13902-11 cells (floor13902_18) replace it")
	f13Peak(t, "run")
}

func TestFloor13902v15PeakOthers(t *testing.T) {
	t.Skip("FLOOR-13902-16 stage 1: the hash-split shape is VOID (PLAN-13902-38-6 / -8: the read does not fall with N); the K measure returns on the key-range shape")
	f13Peak(t, "other")
}

// f13Cell = the K measure cell of a FLOOR statement label: "split" (a stmt2 / stmt6 set part), "run" (a test-suite run part), "other".
func f13Cell(label string) string {
	for _, ss := range f11Sets[1:] {
		for _, p := range ss.parts {
			if p == label {
				return "split"
			}
		}
	}
	for _, p := range f6Parts {
		if p == label {
			return "run"
		}
	}
	return "other"
}

// f13Peak = the K measure of the labels of one cell (TestFloor13902v6PeakMemoryWithinTheGateBound before -15).
func f13Peak(t *testing.T, cell string) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	tmpl := f6Split(t)
	var forms map[string]string
	tail := map[string]bool{} // (-17) F1 parts past the K-measure tiling: empty, not measured
	old := floor2Split(f3Form)
	conn := f3Schema(t, ctx, f6Tables())
	var db string
	if err := conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	run := &f6Run{t: t, ctx: ctx, conn: conn, peaks: map[string]f6Point{}}
	repos := f17Repos(11)
	big := map[string]bool{"test_suite_results": true, "ci_pipeline_runs": true, "coverage_snapshots": true, "deployments": true, "git_commits": true,
		"git_pull_requests": true, "git_pull_request_reviews": true, "user_metrics_daily": true, "work_items": true, "operational_incidents": true, "ai_attribution": true}
	runID := "toString(rand(10) % 60000)" // (-17) numeric run ids: the F1 run cells split them
	special := map[string]map[string]string{
		"test_suite_results": {"run_id": runID, "suite_id": "concat('s', toString(rand(11) % 50))", "report_slot": "arrayElement(['', 'a', 'b', 'c'], 1 + rand(12) % 4)",
			"run_attempt": "rand(13) % 3", "legacy_suite_ids": "if(rand(14) % 3 = 0, arrayMap(j -> concat('s', toString(rand(15 + j) % 50)), range(1 + rand(16) % 3)), [])"},
		"ci_pipeline_runs":      {"run_id": runID},
		"coverage_snapshots":    {"run_id": runID},
		"operational_incidents": {"id": "concat('i', toString(rand(17) % 20000))"},
	}
	var names []string
	for table := range f6Tables() {
		names = append(names, table)
	}
	sort.Strings(names)
	// (-15) this cell's statements and the tables they read (the S fixtures fill only those)
	var cellLabels []string
	need := map[string]bool{}
	for _, label := range f6Labels {
		if f13Cell(label) != cell {
			continue
		}
		cellLabels = append(cellLabels, label)
		for _, table := range f6Specs[label].tables {
			need[table] = true
		}
	}
	fired := map[string]bool{}
	rowsAt := map[string][]map[string]string{} // size + " " + label -> the T1 rows (the gated run, or its K-0 copy when the gate fired)
	sizeRun := func(size string, labels []string) {
		for _, threads := range []int{1, 2, 4, 16} {
			seq := time.Now()
			for _, label := range labels {
				if tail[label] {
					continue
				}
				sp := f6Specs[label]
				text := f6Fill(t, forms[label], "2020-01-01", f3RunDayN)
				phase := fmt.Sprintf("%s-T%d", size, threads)
				if sp.split {
					sp.from, sp.to = "2020-01-01", f3RunDayN
				}
				if sp.f1 {
					sp.rawAtom, sp.stoAtom = f17Atoms(t, text, sp)
				}
				m := sp.meta(t, ctx, conn)
				if sp.bound(m.u) < 1073741824 {
					got, err := run.query(phase, label, text, threads, nil)
					if err != nil {
						t.Errorf("%s %s: U %d under the gate limit, err %v", phase, label, m.u, err)
					}
					if threads == 1 {
						rowsAt[size+" "+label] = got
					}
					continue
				}
				if _, err := run.query(phase+"-GATE", label, text, threads, nil); err == nil || !strings.Contains(err.Error(), "STOP-MEM-GATE") || !strings.Contains(err.Error(), "395") {
					t.Errorf("%s %s: U %d, bound %d >= 1 GiB: err = %v, want code 395 STOP-MEM-GATE", phase, label, m.u, sp.bound(m.u), err)
				} else {
					t.Logf("%s %s FIRED: code 395 STOP-MEM-GATE (U %d > gate limit %d)", phase, label, m.u, (1073741824-sp.B-1)/sp.K)
					fired[label+" "+phase] = true
				}
				gate := fmt.Sprintf("throwIf(cost_gate = 0 AND (%d * ", sp.K)
				if strings.Count(text, gate) != 1 {
					t.Fatalf("%s: gate text %q not found once", label, gate)
				}
				got, err := run.query(phase+"-K0", label, strings.Replace(text, gate, "throwIf(cost_gate = 0 AND (0 * ", 1), threads, nil)
				if err != nil {
					t.Errorf("%s %s MEASURE (gate K 0): %v", phase, label, err)
				}
				if threads == 1 {
					rowsAt[size+" "+label] = got
				}
			}
			t.Logf("SEQ %s-T%d: %d statements in %s (client wall: Go meta reads + every call, gated or fired)", size, threads, len(labels), time.Since(seq).Round(time.Millisecond))
		}
	}
	// sizeCheck runs SIZE-13902-5 (7 calls, f10SizeRun) on the data now: 30 rows, each = the Go derivation of its FLOOR-13902-12
	// gate; each call within its own cap and memory bound.
	sizeCheck := func(size string) {
		if cell != "other" {
			// (-17) SIZE-13902-8 calls 4, 6, 7 (the hash parts) are void: the F1 call T of the cell's sets (depth 3, T4) on the data now
			for _, s := range f17Sets {
				if f13Cell(s.labels[0]) == cell {
					f17SizeLog(t, ctx, conn, run, "SIZE-"+size, s, 3)
				}
			}
			return
		}
		s4, at, err := f10SizeRun(t, ctx, conn, run, "SIZE-"+size, 0, nil)
		if err != nil {
			t.Errorf("SIZE %s call %d: %v", size, at+1, err)
			return
		}
		if len(s4) != len(f6Labels) {
			t.Errorf("SIZE %s: %d rows, want %d", size, len(s4), len(f6Labels))
		}
	}
	// partsAt: at an S size, the FLOOR-13902-9 stmt3 / stmt4 (gate K 0: rows at any U) = the union of the T1 rows of their parts.
	partsAt := func(size string) {
		for _, ps := range f10PartSets {
			if cell != "other" {
				continue
			}
			sp := f6Specs[ps.ref]
			text := f6Fill(t, ps.text, "2020-01-01", f3RunDayN)
			gate := fmt.Sprintf("throwIf(cost_gate = 0 AND (%d * ", sp.K)
			if strings.Count(text, gate) != 1 {
				t.Fatalf("%s: gate text %q not found once", ps.ref, gate)
			}
			got, err := run.query("PARTS-EQ-"+size, ps.ref, strings.Replace(text, gate, "throwIf(cost_gate = 0 AND (0 * ", 1), 1, nil)
			if err != nil {
				t.Errorf("PARTS-EQ-%s %s: %v", size, ps.ref, err)
				continue
			}
			var union []string
			for _, label := range ps.parts {
				union = append(union, f6Family(rowsAt[size+" "+label])...)
			}
			union = f3Sorted(union)
			if want := f6Family(got); strings.Join(want, "\n") != strings.Join(union, "\n") {
				t.Errorf("PARTS-EQ-%s %s: FLOOR-13902-9 rows:\n %s\n parts %v:\n %s", size, ps.ref, strings.Join(want, "\n "), ps.parts, strings.Join(union, "\n "))
			} else {
				t.Logf("PARTS-EQUAL %s: FLOOR-13902-9 %s = the union of %v: %d family rows", size, strings.TrimPrefix(ps.ref, "f9"), ps.parts, len(union))
			}
		}
		// the same for each FLOOR-13902-12 split set: FLOOR-13902-10 stmt1 / stmt2 / stmt6 (gate K 0) = the MERGE of its hash parts' T1 rows
		for _, ss := range f11Sets {
			if f13Cell(ss.parts[0]) != cell {
				continue
			}
			sp := f6Specs[ss.ref]
			text := f6Fill(t, ss.text, "2020-01-01", f3RunDayN)
			gate := fmt.Sprintf("throwIf(cost_gate = 0 AND (%d * ", sp.K)
			if strings.Count(text, gate) != 1 {
				t.Fatalf("%s: gate text %q not found once", ss.ref, gate)
			}
			got, err := run.query("SPLIT-EQ-"+size, ss.ref, strings.Replace(text, gate, "throwIf(cost_gate = 0 AND (0 * ", 1), 1, nil)
			if err != nil {
				t.Errorf("SPLIT-EQ-%s %s: %v", size, ss.ref, err)
				continue
			}
			var parts [][]string
			for _, label := range ss.parts {
				parts = append(parts, f6Family(rowsAt[size+" "+label]))
			}
			m := f11Merge(t, parts)
			if want := f6Family(got); strings.Join(want, "\n") != strings.Join(m, "\n") {
				t.Errorf("SPLIT-EQ-%s %s: FLOOR-13902-10 rows:\n %s\n MERGE of %v:\n %s", size, ss.ref, strings.Join(want, "\n "), ss.parts, strings.Join(m, "\n "))
			} else {
				t.Logf("SPLIT-EQUAL %s: FLOOR-13902-10 %s = the MERGE of %v: %d family rows", size, strings.TrimPrefix(ss.ref, "f10"), ss.parts, len(m))
			}
		}
	}
	for i, size := range []string{"S1", "S2", "S3"} {
		for _, table := range names {
			if !need[table] {
				continue
			}
			n := 2666
			if big[table] {
				n = 120000
			}
			f6Scale(t, ctx, conn, table, n, 1, 1000+i, repos, special[table], "")
		}
		if i == 0 {
			// (-17) the K-measure tiling: 4 parts of about equal bytes per F1 set from the S1 cells (depth 3), fixed for every later size
			// (the cuts are constants: later rows fall in the same cells, so each part grows with the data)
			kn := map[string]int{"run": 4}
			if cell == "split" {
				kn = map[string]int{"stmt2": 4, "stmt6": 4}
			}
			tl := f17Tile(t, run, 3, kn)
			forms = f17FillAll(tmpl, tl)
			var live []string
			for _, label := range cellLabels {
				if si, p, ok := f17SetOf(label); ok && p >= len(tl.starts[f17Sets[si].name]) {
					tail[label] = true
					continue
				}
				live = append(live, label)
			}
			cellLabels = live
			t.Logf("K-MEASURE %s: parts measured %v (tail parts of the tiling skipped)", cell, cellLabels)
		}
		sizeRun(size, cellLabels)
		partsAt(size)
		sizeCheck(size)
		run.checkLog(db)
	}
	if cell == "run" {
		// The FLOOR-13902-5 stmt2 on the S3 data (the shape that stopped on prod), capped at 3 GB here.
		if _, err := run.query("OLD-T16", "old-stmt2", f6Fill(t, old[1].text, "2020-01-01", f3RunDayN), 16, clickhouse.Settings{"max_memory_usage": 3000000000}); err != nil {
			t.Logf("OLD-T16 FLOOR-13902-5 stmt2: %v", err)
		}
	}
	run.checkLog(db)
	if cell == "split" {
		// SPLIT BAND (-14, as FLOOR-13902-11): B1, B2 add 750,000 ci_pipeline_runs rows each (2 parts, the S shape) so that every stmt2 /
		// stmt6 hash part (N 8 / 7) gets steps of dU >= 8 MB (S1 -> S3 gives a stmt2 part ~3 MB); those parts run at T1 / T4 / T16 there
		// (pairs S3 -> B1 -> B2). The stmt1 parts have dU >= 8 MB in S1 -> S3.
		var bandLabels []string
		for _, ss := range f11Sets[1:] {
			bandLabels = append(bandLabels, ss.parts...)
		}
		for i, size := range []string{"B1", "B2"} {
			f6Scale(t, ctx, conn, "ci_pipeline_runs", 750000, 2, 4000+2*i, repos, special["ci_pipeline_runs"], "")
			sizeRun(size, bandLabels)
			sizeCheck(size)
			run.checkLog(db)
		}
	}
	if cell == "run" {
		// ADVERSE stmt5 shapes: every row its own run and slot, legacy lists of 20 ids of 30 chars (A1 1 part, A2 +2 parts).
		adverse := map[string]string{"run_id": "concat('x', toString(rand(20)))", "report_slot": "if(rand(21) % 4 = 0, '', concat('z', toString(rand(22))))",
			"suite_id": "concat('s', toString(rand(23) % 50))", "run_attempt": "rand(24) % 3",
			"legacy_suite_ids": "arrayMap(j -> concat(repeat('L', 22), toString(rand(25 + j) % 100000000)), range(20))"}
		f6Scale(t, ctx, conn, "test_suite_results", 33000, 1, 1000, repos, adverse, "")
		sizeRun("A1", f6Parts)
		sizeCheck("A1")
		run.checkLog(db)
		f6Scale(t, ctx, conn, "test_suite_results", 66000, 2, 1001, repos, adverse, "")
		sizeRun("A2", f6Parts)
		sizeCheck("A2")
		if _, err := run.query("ADVERSE-OLD-T16", "old-stmt2", f6Fill(t, old[1].text, "2020-01-01", f3RunDayN), 16, clickhouse.Settings{"max_memory_usage": 3000000000}); err != nil {
			t.Logf("ADVERSE-OLD-T16 FLOOR-13902-5 stmt2: %v", err)
		}
		run.checkLog(db)
		// PROD BAND (acp read of card -31 REQ-3: the prod U band was ~14-25 MB per part at N 10; -15: N 20 -> ~7-12.5 MB, and ~4.3 MB per step,
		// so the pair P1 -> P3 is enforced; K 22):
		// P1..P3 add the S shape on new runs to EVERY part, ~8.6 MB of U per part per step (A2 ~14 MB -> P3 ~40 MB, under the K 16
		// limit 41,943,039), so each part has its own slopes at U >= 14 MB (every pair's first point there is enforced).
		band := map[string]string{"run_id": "concat('p', toString(rand(30) % 200000))"}
		for k, v := range special["test_suite_results"] {
			if k != "run_id" {
				band[k] = v
			}
		}
		for i, size := range []string{"P1", "P2", "P3"} {
			f6Scale(t, ctx, conn, "test_suite_results", 600000, 3, 2000+3*i, repos, band, "")
			sizeRun(size, f6Parts)
			sizeCheck(size)
			run.checkLog(db)
		}
		// HEAVY: H1 = ADVERSE rows whose runs all hash to part 0 (+18,000 rows; stmt5 alone grows): crosses the K 16 gate of stmt5 at
		// T1 and T16 (FIRE), and gives the K0 point above the limit (P3 -> H1 slope).
		// (-17) F1: the heavy rows sit in cell 0 (repo below C_1 in both UUID halves, run_id below '000'), the first cell of part 0 (stmt5)
		heavy := map[string]string{"run_id": "concat(' h', toString(rand(26)))", "repo_id": "'00000000-0000-4000-8000-0000000000aa'"}
		for k, v := range adverse {
			if k != "run_id" {
				heavy[k] = v
			}
		}
		f6Scale(t, ctx, conn, "test_suite_results", 18000, 1, 3000, repos, heavy, "")
		sizeRun("H1", []string{"stmt5"})
		sizeCheck("H1")
		run.checkLog(db)
		for _, threads := range []string{"T1", "T16"} {
			if !fired["stmt5 H1-"+threads] {
				t.Errorf("H1-%s stmt5: the one-part heavy fixture did not fire STOP-MEM-GATE at K 16", threads)
			}
		}
	}
	if cell == "other" {
		// the cost gate line of each SIZE-13902-5 call (once in each statement): call i with the gate at >= 0 STOPs at call i (the calls
		// before it run; none after it).
		sizeGate := "(SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate"
		for i := 0; i < len(f10SizeSplit(t)); i++ {
			_, at, err := f10SizeRun(t, ctx, conn, run, fmt.Sprintf("SIZE-FIRE-COST-%d", i+1), 0, func(j int, s string) string {
				if j != i {
					return s
				}
				return f6ReplaceNth(t, s, sizeGate, "(SELECT throwIf(read_rows_cap >= 0, 'STOP-COST-GATE')) AS cost_gate", 0, 1)
			})
			if err == nil || at != i || !strings.Contains(err.Error(), "STOP-COST-GATE") || !strings.Contains(err.Error(), "395") {
				t.Errorf("SIZE FIRE-COST call %d: STOP at call %d err %v, want call %d code 395 STOP-COST-GATE", i+1, at+1, err, i+1)
			} else {
				t.Logf("SIZE FIRE-COST call %d: code 395 STOP-COST-GATE at call %d, calls 1..%d ran, none after", i+1, at+1, i)
			}
		}
	}
	run.checkLog(db)
	// The old size (S3 = the FLOOR-13902-7 PEAK fixture): -9 stmt3 fired its K 6 gate here (U 164,624,129); INFO which -10 statements fire.
	for _, threads := range []string{"T1", "T16"} {
		var f []string
		for _, label := range cellLabels {
			if fired[label+" S3-"+threads] {
				f = append(f, label)
			}
		}
		t.Logf("OLD-SIZE S3-%s: FIRED at K: %v", threads, f)
	}
	point := func(phase, label string) (f6Point, bool) {
		if p, ok := run.peaks[phase+" "+label]; ok {
			return p, true
		}
		p, ok := run.peaks[phase+"-K0 "+label]
		return p, ok
	}
	shapeSlope := map[string]float64{}
	for _, label := range cellLabels {
		sp := f6Specs[label]
		limit := (1073741824 - sp.B - 1) / sp.K
		pairs := [][2]string{{"S1", "S2"}, {"S2", "S3"}, {"S1", "S3"}}
		sizes := []string{"S1", "S2", "S3"}
		if sp.parted {
			pairs = append(pairs, [2]string{"A1", "A2"}, [2]string{"S3", "A2"}, [2]string{"A2", "P1"}, [2]string{"P1", "P2"}, [2]string{"P2", "P3"}, [2]string{"A2", "P3"}, [2]string{"P1", "P3"})
			sizes = append(sizes, "A1", "A2", "P1", "P2", "P3")
		}
		if label == "stmt5" {
			pairs = append(pairs, [2]string{"P3", "H1"})
			sizes = append(sizes, "H1")
		}
		if sp.split && sp.keys["ci_pipeline_runs"] != "" {
			pairs = append(pairs, [2]string{"S3", "B1"}, [2]string{"B1", "B2"}, [2]string{"S3", "B2"})
			sizes = append(sizes, "B1", "B2")
		}
		for _, threads := range []string{"T1", "T2", "T4", "T16"} {
			maxSlope, lineSlope, enforced := 0.0, 0.0, 0
			var parts []string
			for _, pr := range pairs {
				a, okA := point(pr[0]+"-"+threads, label)
				b, okB := point(pr[1]+"-"+threads, label)
				if !okA || !okB || b.u <= a.u {
					t.Errorf("SLOPE %s %s %s->%s: points missing or U not growing (%v %v)", label, threads, pr[0], pr[1], a, b)
					continue
				}
				s := (float64(b.mem) - float64(a.mem)) / float64(b.u-a.u)
				if b.u-a.u < 8000000 {
					// a step under 8 MB: the peak moves in hash-table growth steps of a few MB, so the ratio is noise (INFO)
					parts = append(parts, fmt.Sprintf("%s->%s %.3f INFO dU<8MB (U %d->%d, peak %d->%d)", pr[0], pr[1], s, a.u, b.u, a.mem, b.mem))
					continue
				}
				if s > lineSlope {
					lineSlope = s
				}
				if sp.parted && a.u < limit/4 {
					// a run part under 0.25 x u_limit: the 16 threads start up (the peak climbs to ~240 MB by U ~14 MB, far under
					// K x U + B there); the slope rule applies from 0.25 x u_limit up (lead word); every point still
					// holds peak <= K x U + B (checkLog) and this slope still feeds the line at the limit (INFO here)
					parts = append(parts, fmt.Sprintf("%s->%s %.3f INFO U<0.25 limit (U %d->%d, peak %d->%d)", pr[0], pr[1], s, a.u, b.u, a.mem, b.mem))
					continue
				}
				enforced++
				parts = append(parts, fmt.Sprintf("%s->%s %.3f (U %d->%d, peak %d->%d)", pr[0], pr[1], s, a.u, b.u, a.mem, b.mem))
				if s > maxSlope {
					maxSlope = s
				}
				if s > float64(sp.K) {
					t.Errorf("SLOPE %s %s %s->%s = %.3f > K %d", label, threads, pr[0], pr[1], s, sp.K)
				}
			}
			if sp.parted {
				if label == "stmt5" {
					shapeSlope[threads] = maxSlope
				} else if enforced == 0 || shapeSlope[threads] > maxSlope {
					parts = append(parts, fmt.Sprintf("shape slope of stmt5 %.3f (enforced)", shapeSlope[threads]))
					maxSlope = shapeSlope[threads]
				}
			}
			if maxSlope > lineSlope {
				lineSlope = maxSlope
			}
			if label == "stmt5" && enforced == 0 {
				t.Errorf("SLOPE stmt5 %s: no pair with dU >= 8 MB (the prod-band steps must give one)", threads)
			}
			var last f6Point
			for _, size := range sizes {
				if p, ok := run.peaks[size+"-"+threads+" "+label]; ok && p.u <= limit && p.u >= last.u {
					last = p
				}
			}
			atLimit := float64(last.mem) + lineSlope*float64(limit-last.u)
			t.Logf("SLOPE %s %s max %.3f (K %d; line slope %.3f = the max of every pair with dU >= 8 MB): %s; line from U %d (peak %d) at the gate limit U %d: %.0f bytes = %.3f GiB",
				label, threads, maxSlope, sp.K, lineSlope, strings.Join(parts, "; "), last.u, last.mem, limit, atLimit, atLimit/1073741824)
			if last.u == 0 || atLimit >= 1073741824 {
				t.Errorf("SLOPE %s %s: the line at the gate limit is %.0f bytes, want < 1 GiB (last gated point U %d)", label, threads, atLimit, last.u)
			}
		}
	}
}

func TestFloor13902v6EveryGateFires(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	tmpl := f6Split(t)
	conn := f3Schema(t, ctx, f6Tables())
	var db string
	if err := conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	f3Exec(t, ctx, conn, f3Fixture(f3Synth(fOrg, "u9@x")))
	// (-17) one f0 ci_pipeline_runs row in its OWN data part ('deleted': no read of the forms takes it), so the f0 org has a granule
	// that starts with it: the mark-level ORG-1 (mergeTreeIndex, first row of each granule) sees f0 in ci_pipeline_runs (the base fixture
	// writes the f0 rows after a b0 row in one part)
	f3Exec(t, ctx, conn, "INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, provider, status, started_at, last_synced) VALUES ('"+fOrg+"', '"+r1+"', 'runMark', 'github_actions', 'deleted', '2026-02-01 10:00:00', '2026-02-01 11:00:00')")
	// (-17) a synthetic F1 tiling: N_max parts per set, starts evenly over the depth-3 grid (every part non-empty in key space)
	tl := f17Synth(3)
	forms := f17FillAll(tmpl, tl)
	fire := func(phase, label, want string, threads int) {
		_, err := run.query(phase, label, f6Fill(t, forms[label], f3RunDay1, f3RunDayN), threads, nil)
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "395") {
			t.Errorf("%s %s: err = %v, want code 395 %s", phase, label, err, want)
		} else {
			t.Logf("%s %s FIRED: code 395 %s", phase, label, want)
		}
	}
	for _, label := range f6Labels {
		if _, err := run.query("PASS", label, f6Fill(t, forms[label], f3RunDay1, f3RunDayN), 16, nil); err != nil {
			t.Fatalf("PASS %s at max_threads 16: %v", label, err)
		}
		fire("FIRE-THREADS", label, "STOP-MEM-GATE", 17)
	}
	// FIRE-MEM: e0 rows with 100 KB strings in a U column of each statement (few rows: the cost cap stays small).
	bigCols := []struct{ table, col, extra string }{
		{"git_commits", "hash", ""}, {"ci_pipeline_runs", "run_id", ", started_at"}, {"work_items", "work_item_id", ""},
		{"test_suite_results", "suite_id", ""}, {"coverage_snapshots", "snapshot_id", ""}, {"deployments", "deployment_id", ""},
	}
	need := uint64(0)
	for _, label := range f6Labels {
		sp := f6Specs[label]
		if v := (1073741824-sp.B)/sp.K + 1; v > need {
			need = v
		}
	}
	rows := int(need/100000) + 50
	for _, bc := range bigCols {
		extra := ""
		if bc.extra != "" {
			extra = ", toDateTime64('2026-01-01 00:00:00', 3, 'UTC')"
		}
		for done := 0; done < rows; done += 200 {
			q := fmt.Sprintf("INSERT INTO %s (org_id, repo_id, %s, last_synced%s) SELECT '%s', toUUID('00000000-0000-4000-8000-000000000009'), concat(toString(number + %d), repeat('x', 100000)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC')%s FROM numbers(200)",
				bc.table, bc.col, bc.extra, eOrg, done, extra)
			if err := conn.Exec(ctx, q); err != nil {
				t.Fatalf("fire-mem rows %s: %v", bc.table, err)
			}
		}
		t.Logf("FIRE-MEM rows: %s.%s %d x 100 KB (e0)", bc.table, bc.col, rows/200*200+200)
	}
	// user_metrics_daily.author_email: a U column of every stmt3 part (stmt17 and stmt18 read none of the tables above) and of stmt19.
	for done := 0; done < rows; done += 200 {
		q := fmt.Sprintf("INSERT INTO user_metrics_daily (org_id, repo_id, author_email, day, commits_count, computed_at, retracted) SELECT '%s', toUUID('00000000-0000-4000-8000-000000000009'), concat(toString(number + %d), repeat('x', 100000)), toDate('2026-01-01'), 0, toDateTime('2026-01-02 00:00:00', 'UTC'), 0 FROM numbers(200)",
			eOrg, done)
		if err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("fire-mem rows user_metrics_daily: %v", err)
		}
	}
	t.Logf("FIRE-MEM rows: user_metrics_daily.author_email %d x 100 KB (e0)", rows/200*200+200)
	// (-17) the F1 parts count only the f0 rows in their key range (u_part): per part of each F1 set (the synthetic tiling), f0 rows with
	// 100 KB values in the part's FIRST cell (f17CellKey), enough to cross the K bound of that part alone.
	for _, s := range f17Sets {
		for p, label := range s.labels {
			sp := f6Specs[label]
			rowsN := int(((1073741824-402653184)/sp.K+1)/100000) + 30
			repo, prefix := f17CellKey(tl.starts[s.name][p], tl.d)
			for done := 0; done < rowsN; done += 100 {
				q := fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT '%s', toUUID('%s'), concat('%s', toString(number)), concat(toString(number), repeat('y', 100000)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(%d, 100)", fOrg, repo, prefix, done)
				if s.raws[0] == "ci_pipeline_runs" {
					q = fmt.Sprintf("INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, status, started_at, last_synced) SELECT '%s', toUUID('%s'), concat('%s', toString(number)), concat('s', repeat('y', 100000)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(%d, 100)", fOrg, repo, prefix, done)
				}
				if err := conn.Exec(ctx, q); err != nil {
					t.Fatalf("fire-mem rows f0 %s part %d (%s): %v", s.raws[0], p, label, err)
				}
			}
		}
		t.Logf("FIRE-MEM rows: %s 100 KB values in the first cell of each of the %d %s parts (f0)", s.raws[0], len(s.labels), s.name)
	}
	// The FLOOR-13902-14 hash parts of the stmt1 set count only the f0 org's rows of their part (u_part): f0 git_commits rows with 100 KB
	// hashes, gRows per stmt1 part (cityHash64(hash) % 4 = p), each over the K 9 limit alone.
	gRows := int(((1073741824-402653184)/f6Specs["stmt1"].K+1)/100000) + 30
	for p := 0; p < 4; p++ {
		for done := 0; done < gRows; done += 100 {
			q := fmt.Sprintf("INSERT INTO git_commits (org_id, repo_id, hash, last_synced) SELECT '%s', toUUID('00000000-0000-4000-8000-000000000009'), h, toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT concat('g%d-', toString(number), repeat('x', 100000)) AS h FROM numbers(%d, 1000) WHERE cityHash64(h) %% 4 = %d LIMIT 100)", fOrg, p, done*10, p)
			if err := conn.Exec(ctx, q); err != nil {
				t.Fatalf("fire-mem rows f0 git_commits part %d: %v", p, err)
			}
		}
	}
	t.Logf("FIRE-MEM rows: git_commits.hash %d x 100 KB per stmt1 hash part (f0)", (gRows+99)/100*100)
	for _, label := range f6Labels {
		sp := f6Specs[label]
		if sp.split {
			sp.from, sp.to = f3RunDay1, f3RunDayN
		}
		if sp.f1 {
			sp.rawAtom, sp.stoAtom = f17Atoms(t, f6Fill(t, forms[label], f3RunDay1, f3RunDayN), sp)
		}
		m := sp.meta(t, ctx, conn)
		if sp.bound(m.u) < 1073741824 || m.capRows >= 20000000 {
			t.Fatalf("FIRE-MEM %s: derived bound %d, cap %d: the fixture must cross the memory bound only", label, sp.bound(m.u), m.capRows)
		}
		fire("FIRE-MEM", label, "STOP-MEM-GATE", 0)
	}
	// (-17) SIZE-13902-8 is not run here: its calls 4, 6, 7 (the hash parts) are void for FLOOR-13902-17 and calls 1-3, 5 are byte-equal
	// (their fires ran green on push 3); the SIZE-13902-10 fires: TestFloor13902v17F1SizeSkewAndOrgMarks.
	// FIRE-COST (as FLOOR-13902-5 FIRE-A..C): e0 rows, each its own key; the cost gate throws first (mem_gate reads cost_gate).
	insert := func(sql string) {
		start := time.Now()
		if err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("fire rows: %v", err)
		}
		t.Logf("fire rows inserted in %s", time.Since(start).Round(time.Millisecond))
	}
	insert(`INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, provider, status, started_at, last_synced)
SELECT '` + eOrg + `', toUUID('00000000-0000-4000-8000-000000000009'), concat('fire-', toString(number)), 'github_actions', 'success',
  toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(4200000)`)
	insert(`INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, suite_name, last_synced)
SELECT '` + eOrg + `', toUUID('00000000-0000-4000-8000-000000000009'), 'fire', concat('s', toString(number)), 'u', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(5800000)`)
	insert(`INSERT INTO deployments (org_id, repo_id, deployment_id, last_synced)
SELECT '` + eOrg + `', toUUID('00000000-0000-4000-8000-000000000009'), concat('d', toString(number)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(4200000)`)
	insert(`INSERT INTO repo_metrics_daily (org_id, repo_id, day, computed_at)
SELECT '` + eOrg + `', generateUUIDv4(number), toDate('2026-01-01') + (number % 300), toDateTime('2026-01-02 00:00:00', 'UTC') FROM numbers(8200000)`)
	insert(`INSERT INTO repos (org_id, id, repo, created_at, last_synced)
SELECT '` + eOrg + `', generateUUIDv4(number), 'x', toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM numbers(8200000)`)
	// user_metrics_daily: the stmt3 parts without a table above (stmt3 part 1, stmt18) read it (k 3 / 1, f 2: 2 x 1.25 x 8.2 M >= 20 M).
	insert(`INSERT INTO user_metrics_daily (org_id, repo_id, author_email, day, commits_count, computed_at, retracted)
SELECT '` + eOrg + `', generateUUIDv4(number), 'x', toDate('2026-01-01') + (number % 300), 0, toDateTime('2026-01-02 00:00:00', 'UTC'), 0 FROM numbers(8200000)`)
	for _, label := range f6Labels {
		sp := f6Specs[label]
		if sp.split {
			sp.from, sp.to = f3RunDay1, f3RunDayN
		}
		if sp.f1 {
			sp.rawAtom, sp.stoAtom = f17Atoms(t, f6Fill(t, forms[label], f3RunDay1, f3RunDayN), sp)
		}
		m := sp.meta(t, ctx, conn)
		if m.capRows < 20000000 {
			t.Fatalf("FIRE-COST %s: derived read_rows_cap %d, the fixture must make it fire", label, m.capRows)
		}
		fire("FIRE-COST", label, "STOP-COST-GATE", 0)
	}
	fired := run.checkLog(db)
	for _, label := range f6Labels {
		for _, phase := range []string{"FIRE-THREADS", "FIRE-MEM", "FIRE-COST"} {
			if fired[label+" "+phase] != "ExceptionBeforeStart" {
				t.Errorf("%s %s: query_log %q, want ExceptionBeforeStart", phase, label, fired[label+" "+phase])
			}
		}
	}
}

// f10CardCut = the card's sent text: from the ONE line that starts with marker to the first line after it that does not start with
// "--" and ends in ";" (comment lines are sent).
func f10CardCut(t *testing.T, name, text, marker string) string {
	t.Helper()
	lines := strings.Split(text, "\n")
	at := -1
	for i, l := range lines {
		if strings.HasPrefix(l, marker) {
			if at >= 0 {
				t.Fatalf("%s: marker %q starts 2 lines", name, marker)
			}
			at = i
		}
	}
	if at < 0 {
		t.Fatalf("%s: marker %q not found", name, marker)
	}
	for j := at + 1; j < len(lines); j++ {
		if !strings.HasPrefix(lines[j], "--") && strings.HasSuffix(lines[j], ";") {
			return strings.Join(lines[at:j+1], "\n")
		}
	}
	t.Fatalf("%s: marker %q has no ';' line", name, marker)
	return ""
}

// TestFloor13902v10EverySentStatementAtMost14000Chars (no ClickHouse): every statement pm sends, cut by the card rule (FLOOR-13902-12
// Q0 + stmt1..stmt30, SIZE-13902-5 stmt1..stmt7), is <= 14,000 chars (the connector took 14,033 at most; the one SIZE-13902-2 call of
// 43,563 chars ended "Internal server error"). Controls: the same rule gives the -32 lengths of FLOOR-13902-9 stmt3 / stmt4 (27,691 /
// 17,778); every FLOOR-13902-12 statement kept from -10 has the FLOOR-13902-10 CUT sha12 (byte-equal), and SIZE-13902-5 calls 2-4
// have the SIZE-13902-3 CUT sha12.
func TestFloor13902v10EverySentStatementAtMost14000Chars(t *testing.T) {
	const limit = 14000
	// (-15) stmt5, stmt8..stmt16 (the run parts) and SIZE call 4 changed on purpose: not kept (their texts are pinned by f6SHA256 /
	// f6SizeSHA256); the LEN check runs on every sent statement and call.
	kept := map[string]string{"Q0": "a89c63e55f8f", "stmt3": "ecc43b127701", "stmt4": "4d37a12bd99d", "stmt7": "d0f7420c372c",
		"stmt17": "305798d181bf", "stmt18": "2892b640d649", "stmt19": "6ff34118f61c"}
	keptSize := map[string]string{"stmt2": "852a4af9e3c5", "stmt3": "ad775b64cfb6"}
	f3Pin(t, "FLOOR-13902-17", f6Form, f6SHA256)
	f3Pin(t, "SIZE-13902-8", f6Size, f6SizeSHA256)
	f3Pin(t, "SIZE-13902-10", f17Size, f17SizeSHA256)
	f3Pin(t, "FLOOR-13902-9 stmt3", f9Stmt3+";", f9Stmt3SHA256)
	f3Pin(t, "FLOOR-13902-9 stmt4", f9Stmt4+";", f9Stmt4SHA256)
	check := func(name, label, cut string) string {
		if len(cut) > limit {
			t.Errorf("LEN %s %s: %d chars sent > %d", name, label, len(cut), limit)
		}
		return fmt.Sprintf("%s %d", label, len(cut))
	}
	var floor, size []string
	same := 0
	worst := f17Worst(f6Form) // (-17) the F1 parts as filled with the longest atoms (depth 6)
	for _, label := range append([]string{"Q0"}, f6Labels...) {
		cut := f10CardCut(t, "FLOOR-13902-12", worst, "-- "+label+" ")
		sum := sha256.Sum256([]byte(cut))
		if want, ok := kept[label]; ok {
			if got := hex.EncodeToString(sum[:])[:12]; got != want {
				t.Errorf("FLOOR-13902-12 %s: cut sha12 %s, want the FLOOR-13902-10 cut %s (byte-equal)", label, got, want)
			} else {
				same++
			}
		}
		floor = append(floor, check("FLOOR-13902-12", label, cut))
	}
	sameSize := 0
	for i := 1; i <= 7; i++ {
		label := fmt.Sprintf("stmt%d", i)
		cut := f10CardCut(t, "SIZE-13902-5", f6Size, "-- "+label+" ")
		if want, ok := keptSize[label]; ok {
			sum := sha256.Sum256([]byte(cut))
			if got := hex.EncodeToString(sum[:])[:12]; got != want {
				t.Errorf("SIZE-13902-5 %s: cut sha12 %s, want the SIZE-13902-3 cut %s (byte-equal)", label, got, want)
			} else {
				sameSize++
			}
		}
		size = append(size, check("SIZE-13902-5", label, cut))
	}
	c3, c4 := f10CardCut(t, "FLOOR-13902-9", f9Stmt3+";", "-- stmt3 "), f10CardCut(t, "FLOOR-13902-9", f9Stmt4+";", "-- stmt4 ")
	if len(c3) != 27691 || len(c4) != 17778 {
		t.Errorf("LEN control: FLOOR-13902-9 stmt3 %d / stmt4 %d, want the -32 measure 27691 / 17778", len(c3), len(c4))
	}
	var size10 []string
	for i := 1; i <= 12; i++ {
		label := fmt.Sprintf("stmt%d", i)
		size10 = append(size10, check("SIZE-13902-10", label, f10CardCut(t, "SIZE-13902-10", f17Size, "-- "+label+" ")))
	}
	t.Logf("LEN FLOOR-13902-17 as filled with the longest F1 atoms (chars sent, limit %d): %s", limit, strings.Join(floor, ", "))
	t.Logf("LEN SIZE-13902-5 (chars sent, limit %d): %s", limit, strings.Join(size, ", "))
	t.Logf("LEN SIZE-13902-10 (chars sent, limit %d): %s", limit, strings.Join(size10, ", "))
	t.Logf("LEN controls: FLOOR-13902-9 stmt3 %d, stmt4 %d (the -32 measure); %d of %d kept -10 cuts byte-equal; %d of 3 kept SIZE-13902-3 cuts byte-equal",
		len(c3), len(c4), same, len(kept), sameSize)
}

// f10Other = the other forms a card line sends by the CH connector (READBACK BEFORE / AFTER, step 3 / step 4 RB14285, the QZ forms),
// scrubbed for this public repo with every length kept: each comment line -> "--" + x's (same length), the org prefix -> f0f0f0f0,
// every date -> 2031-01-02. realSHA12 = the lane file; want = the statement lengths the lane measured on the real file (T0 filled:
// 19 chars, as the fill line writes it).
type f10OtherForm struct {
	name, realSHA12, text string
	t0                    bool
	want                  []int
}

var f10Other = []f10OtherForm{
	{name: "READBACK-13902-5.sql", realSHA12: "8a95fef669a8", t0: true, want: []int{4642, 948, 3602, 3246}, text: `--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf(
    (SELECT count() FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily')) > 100000,
    'STOP-COST-GATE') FROM system.one) AS cost_gate
SELECT table, sum(rows) AS table_rows, sum(bytes_on_disk) AS disk_bytes, count() AS active_parts
FROM system.parts
WHERE active AND database = currentDatabase()
  AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily') AND cost_gate = 0
GROUP BY table
ORDER BY table;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily')) > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT
  (SELECT uniqExact(org_id) FROM ci_pipeline_runs WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS raw_orgs,
  (SELECT uniqExact(org_id) FROM cicd_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS cicd_orgs,
  (SELECT uniqExact(org_id) FROM testops_pipeline_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS testops_orgs;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily')) > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT countIf(rr > 0) AS rerun_keys, countIf(rr > 0 AND NOT chg) AS keys_checked,
  countIf(rr > 0 AND c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_rerun,
  countIf(r = 0 AND c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_live,
  countIf(c >= toDateTime('{{T0_UTC}}', 'UTC')) AS rewritten,
  countIf(rr > 0 AND r = 1) AS retracted_rerun,
  countIf(r = 1 AND c >= toDateTime('{{T0_UTC}}', 'UTC')) AS retracted_after_cut,
  countIf(r = 0 AND runs = 0) AS no_raw_live, countIf(chg) AS raw_changed_after,
  countIf(rr > 0 AND NOT chg AND r = 0 AND NOT ok) AS mismatch,
  countIf(rr > 0 AND NOT chg AND r = 0 AND n_new = 0) AS to_null_checked,
  countIf(rr > 0 AND NOT chg AND r = 0 AND m = 1 AND np != n_new) AS pooled_mismatch,
  countIf(rr > 0 AND NOT chg AND r = 0 AND m != 1) AS pooled_unchecked,
  countIf(rr = 0 AND runs > 0 AND NOT chg AND r = 0) AS ctrl_checked,
  countIf(rr = 0 AND runs > 0 AND NOT chg AND r = 0 AND NOT ok) AS ctrl_mismatch
FROM (
  SELECT s.c AS c, s.r AS r, s.m AS m, s.np AS np, ifNull(raw.runs, 0) AS runs, ifNull(raw.rr, 0) AS rr,
    ifNull(raw.n_new, 0) AS n_new, ifNull(raw.ls >= s.c, 0) AS chg,
    if(ifNull(raw.n_new, 0) = 0, isNull(s.q),
       abs(ifNull(s.q, -1e9) - raw.sum_new / raw.n_new) <= 1e-6 * greatest(1, raw.sum_new / raw.n_new)) AS ok
  FROM (SELECT repo_id, day, max(computed_at) AS c, argMax(retracted, computed_at) AS r,
          tupleElement(argMax(tuple(avg_queue_minutes), computed_at), 1) AS q,
          argMax(pooled_samples_stored, computed_at) AS m,
          argMax(length(arrayFilter(x -> isNotNull(x), pooled_queue_minutes)), computed_at) AS np
        FROM cicd_metrics_daily
        WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('2031-01-02') AND day <= toDate('2031-01-02')
        GROUP BY repo_id, day) AS s
  LEFT JOIN (
    SELECT repo_id, toDate(assumeNotNull(finished_at)) AS day, count() AS runs, max(last_synced) AS ls,
      countIf(retry_count > 0 AND queued_at IS NOT NULL AND started_at >= queued_at) AS rr,
      countIf(retry_count = 0 AND queued_at IS NOT NULL AND started_at >= queued_at) AS n_new,
      sumIf(dateDiff('millisecond', queued_at, started_at) / 60000, retry_count = 0 AND queued_at IS NOT NULL AND started_at >= queued_at) AS sum_new
    FROM ci_pipeline_runs FINAL
    WHERE startsWith(org_id, 'f0f0f0f0') AND finished_at IS NOT NULL
      AND lowerUTF8(trimBoth(ifNull(status, ''))) NOT IN ('deleted', 'running', 'queued')
      AND toDate(assumeNotNull(finished_at)) >= toDate('2031-01-02') AND toDate(assumeNotNull(finished_at)) <= toDate('2031-01-02')
    GROUP BY repo_id, day
  ) AS raw ON raw.repo_id = s.repo_id AND raw.day = s.day
) AS cicd_k
WHERE cost_gate = 0;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf(
    (SELECT sum(rows) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'testops_pipeline_metrics_daily')) > 20000000
    OR (SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'testops_pipeline_metrics_daily')) > 4294967296,
    'STOP-COST-GATE')) AS cost_gate
SELECT countIf(rr > 0) AS rerun_keys, countIf(rr > 0 AND NOT chg) AS keys_checked,
  countIf(rr > 0 AND c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_rerun,
  countIf(r = 0 AND c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_live,
  countIf(c >= toDateTime('{{T0_UTC}}', 'UTC')) AS rewritten,
  countIf(rr > 0 AND r = 1) AS retracted_rerun,
  countIf(r = 1 AND c >= toDateTime('{{T0_UTC}}', 'UTC')) AS retracted_after_cut,
  countIf(r = 0 AND runs = 0) AS no_raw_live, countIf(chg) AS raw_changed_after,
  countIf(rr > 0 AND NOT chg AND r = 0 AND NOT ok) AS mismatch,
  countIf(rr > 0 AND NOT chg AND r = 0 AND n_new = 0) AS to_null_checked,
  countIf(rr > 0 AND NOT chg AND r = 0 AND m = 1 AND np != n_new) AS pooled_mismatch,
  countIf(rr > 0 AND NOT chg AND r = 0 AND m != 1) AS pooled_unchecked,
  countIf(rr = 0 AND runs > 0 AND NOT chg AND r = 0) AS ctrl_checked,
  countIf(rr = 0 AND runs > 0 AND NOT chg AND r = 0 AND NOT ok) AS ctrl_mismatch
FROM (
  SELECT s.c AS c, s.r AS r, s.m AS m, s.np AS np, ifNull(raw.runs, 0) AS runs, ifNull(raw.rr, 0) AS rr,
    ifNull(raw.n_new, 0) AS n_new, ifNull(raw.ls >= s.c, 0) AS chg,
    if(ifNull(raw.n_new, 0) = 0, isNull(s.q),
       abs(ifNull(s.q, -1e9) - raw.sum_new / raw.n_new) <= 1e-6 * greatest(1, raw.sum_new / raw.n_new)) AS ok
  FROM (SELECT repo_id, day, max(computed_at) AS c, argMax(retracted, computed_at) AS r,
          tupleElement(argMax(tuple(avg_queue_seconds), computed_at), 1) AS q,
          argMax(pooled_samples_stored, computed_at) AS m,
          argMax(length(arrayFilter(x -> isNotNull(x), pooled_queues)), computed_at) AS np
        FROM testops_pipeline_metrics_daily
        WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('2031-01-02') AND day <= toDate('2031-01-02')
        GROUP BY repo_id, day) AS s
  LEFT JOIN (
    SELECT repo_id, day, count() AS runs, max(run_ls) AS ls, countIf(retry_count > 0 AND qs IS NOT NULL) AS rr,
      countIf(retry_count = 0 AND qs IS NOT NULL) AS n_new, sumIf(qs, retry_count = 0) AS sum_new
    FROM (
      SELECT repo_id, toDate(started_at) AS day, last_synced AS run_ls, retry_count,
        if(queue_seconds >= 0, queue_seconds,
           if(started_at >= queued_at, dateDiff('millisecond', queued_at, started_at) / 1000, NULL)) AS qs
      FROM ci_pipeline_runs FINAL
      WHERE startsWith(org_id, 'f0f0f0f0') AND lowerUTF8(trimBoth(ifNull(status, ''))) != 'deleted'
        AND toDate(started_at) >= toDate('2031-01-02') AND toDate(started_at) <= toDate('2031-01-02')
    ) AS run_rows
    GROUP BY repo_id, day
  ) AS raw ON raw.repo_id = s.repo_id AND raw.day = s.day
) AS testops_k
WHERE cost_gate = 0;
`},
	{name: "FORM-RB14285-13902-1.sql", realSHA12: "58da11946244", t0: true, want: []int{2404, 3431, 3007}, text: `--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT 1 * intDiv(5 * (sum(marks) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('commit_metrics', 'git_commit_stats', 'git_commits', 'repo_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate
SELECT
  (SELECT uniqExact(org_id) FROM git_commits WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS commits_orgs,
  (SELECT uniqExact(org_id) FROM git_commit_stats WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS stats_orgs,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS repo_orgs,
  (SELECT uniqExact(org_id) FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS commit_orgs,
  read_rows_cap;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT 2 * intDiv(5 * (sum(marks) * 8192 + count()) + 3, 4) + 1 * (2 * count() + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('git_commit_stats', 'git_commits', 'repo_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS live_repo_days,
  countIf(ifNull(raw.n, 0) > 0) AS with_commits,
  countIf(ifNull(raw.n, 0) = 0 AND s.sn > 0) AS no_commit_now,
  countIf(s.c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_keys,
  countIf(s.c < toDateTime('{{T0_UTC}}', 'UTC') AND ifNull(raw.n, 0) > 0 AND raw.ls < s.c AND s.sl > raw.rl) AS stale_doubled,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c) AS keys_checked,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sl = raw.rl AND s.sn = raw.n) AS match_keys,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND (s.sl != raw.rl OR s.sn != raw.n)) AS after_mismatch,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sl > raw.rl) AS after_doubled,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sn != raw.n) AS count_mismatch,
  countIf(ifNull(raw.n, 0) > 0 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls >= s.c) AS raw_changed_after,
  read_rows_cap
FROM (SELECT repo_id, day, max(computed_at) AS c, argMax(retracted, computed_at) AS r,
        toInt64(argMax(total_loc_touched, computed_at)) AS sl, toInt64(argMax(commits_count, computed_at)) AS sn
      FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0')
        AND day >= toDate('2031-01-02') AND day <= toDate('2031-01-02') GROUP BY repo_id, day) AS s
LEFT JOIN (
  SELECT cm.c_repo AS k_repo, cm.c_day AS k_day, count() AS n, sum(ifNull(st.loc, 0)) AS rl,
    max(greatest(cm.c_ls, ifNull(st.s_ls, cm.c_ls))) AS ls
  FROM (SELECT org_id AS c_org, repo_id AS c_repo, hash AS c_hash, toDate(committer_when) AS c_day, last_synced AS c_ls
        FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0')) AS cm
  LEFT JOIN (SELECT org_id AS s_org, repo_id AS s_repo, commit_hash AS s_hash,
               sum(greatest(0, additions)) + sum(greatest(0, deletions)) AS loc, max(last_synced) AS s_ls
             FROM git_commit_stats FINAL WHERE startsWith(org_id, 'f0f0f0f0')
             GROUP BY org_id, repo_id, commit_hash) AS st
    ON st.s_org = cm.c_org AND st.s_repo = cm.c_repo AND st.s_hash = cm.c_hash
  GROUP BY cm.c_repo, cm.c_day
) AS raw ON raw.k_repo = s.repo_id AND raw.k_day = s.day
WHERE s.r = 0 AND cost_gate = 0;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT 2 * intDiv(5 * (sum(marks) * 8192 + count()) + 3, 4) + 1 * (2 * count() + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('commit_metrics', 'git_commit_stats', 'git_commits')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS stored_commits,
  countIf(ifNull(raw.present, 0) = 1) AS with_raw,
  countIf(ifNull(raw.present, 0) = 0) AS commit_no_raw,
  countIf(s.c < toDateTime('{{T0_UTC}}', 'UTC')) AS stale_commits,
  countIf(ifNull(raw.present, 0) = 1 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c) AS keys_checked,
  countIf(ifNull(raw.present, 0) = 1 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sl = raw.rl) AS match_commits,
  countIf(ifNull(raw.present, 0) = 1 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sl != raw.rl) AS after_mismatch,
  countIf(ifNull(raw.present, 0) = 1 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls < s.c
          AND s.sl > raw.rl) AS after_doubled,
  countIf(ifNull(raw.present, 0) = 1 AND s.c >= toDateTime('{{T0_UTC}}', 'UTC') AND raw.ls >= s.c) AS raw_changed_after,
  read_rows_cap
FROM (SELECT repo_id, commit_hash, day, max(computed_at) AS c, toInt64(argMax(total_loc, computed_at)) AS sl
      FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0')
        AND day >= toDate('2031-01-02') AND day <= toDate('2031-01-02') GROUP BY repo_id, commit_hash, day, author_email) AS s
LEFT JOIN (
  SELECT cm.c_repo AS k_repo, cm.c_hash AS k_hash, cm.c_day AS k_day, toUInt8(1) AS present,
    toInt64(ifNull(st.loc, 0)) AS rl, greatest(cm.c_ls, ifNull(st.s_ls, cm.c_ls)) AS ls
  FROM (SELECT org_id AS c_org, repo_id AS c_repo, hash AS c_hash, toDate(committer_when) AS c_day, last_synced AS c_ls
        FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0')) AS cm
  LEFT JOIN (SELECT org_id AS s_org, repo_id AS s_repo, commit_hash AS s_hash,
               sum(greatest(0, additions)) + sum(greatest(0, deletions)) AS loc, max(last_synced) AS s_ls
             FROM git_commit_stats FINAL WHERE startsWith(org_id, 'f0f0f0f0')
             GROUP BY org_id, repo_id, commit_hash) AS st
    ON st.s_org = cm.c_org AND st.s_repo = cm.c_repo AND st.s_hash = cm.c_hash
) AS raw ON raw.k_repo = s.repo_id AND raw.k_hash = s.commit_hash AND raw.k_day = s.day
WHERE cost_gate = 0;
`},
	{name: "FORM-QZ1-13902-3.sql", realSHA12: "eac3883da4b8", t0: false, want: []int{2007, 1684}, text: `--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf((SELECT count() FROM system.tables WHERE database = currentDatabase()) > 100000, 'STOP-COST-GATE')) AS cost_gate
SELECT name AS table_name, engine AS engine, toUInt8(positionCaseInsensitive(create_table_query, ' TTL ') > 0) AS has_ttl,
  partition_key AS partition_key, sorting_key AS sorting_key
FROM system.tables
WHERE database = currentDatabase()
  AND name IN ('ai_attribution', 'ci_pipeline_runs', 'coverage_snapshots', 'deployments', 'git_commit_stats', 'git_commits',
               'git_pull_request_reviews', 'git_pull_requests', 'operational_incidents', 'test_suite_results', 'work_items')
  AND cost_gate = 0
ORDER BY name;

--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT throwIf((SELECT count() FROM system.mutations WHERE database = currentDatabase()) > 100000, 'STOP-COST-GATE')) AS cost_gate
SELECT count() AS mutations, countIf(positionCaseInsensitive(command, 'DELETE') > 0 OR positionCaseInsensitive(command, '_row_exists') > 0) AS delete_mutations,
  countIf((positionCaseInsensitive(command, 'DELETE') > 0 OR positionCaseInsensitive(command, '_row_exists') > 0) AND is_done = 0) AS delete_mutations_open,
  min(toDate(create_time)) AS first_mutation_day
FROM system.mutations
WHERE database = currentDatabase()
  AND table IN ('ai_attribution', 'ci_pipeline_runs', 'coverage_snapshots', 'deployments', 'git_commit_stats', 'git_commits',
                'git_pull_request_reviews', 'git_pull_requests', 'operational_incidents', 'test_suite_results', 'work_items')
  AND cost_gate = 0;
`},
	{name: "FORM-QZ3-13902-2.sql", realSHA12: "12843b094390", t0: false, want: []int{2513}, text: `--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT 2 * intDiv(5 * (sum(marks * multiIf(table = 'repo_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('git_commits', 'repo_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate
SELECT (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS orgs,
  count() AS repos_with_commit_days,
  countIf(ifNull(r.present, 0) = 1 AND s.sf < r.rf) AS repos_stored_before_raw,
  countIf(ifNull(r.present, 0) = 0) AS repos_commit_days_no_raw,
  min(s.sf) AS first_stored_commit_day,
  minIf(r.rf, ifNull(r.present, 0) = 1) AS first_raw_commit_day,
  read_rows_cap
FROM (SELECT k.repo_id AS repo_id, min(k.day) AS sf
      FROM (SELECT repo_id, day, argMax(retracted, computed_at) AS rt, argMax(commits_count, computed_at) AS cc
            FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id, day) AS k
      WHERE k.rt = 0 AND k.cc > 0 GROUP BY k.repo_id) AS s
LEFT JOIN (SELECT repo_id, min(toDate(committer_when)) AS rf, toUInt8(1) AS present
           FROM git_commits FINAL WHERE startsWith(org_id, 'f0f0f0f0') GROUP BY repo_id) AS r ON r.repo_id = s.repo_id
WHERE cost_gate = 0;
`},
	{name: "FORM-QZ4-13902-3.sql", realSHA12: "68c1d1951e91", t0: false, want: []int{10189}, text: `--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
--xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
WITH (SELECT 1 * intDiv(5 * (sum(marks * multiIf(table = 'repo_metrics_daily', 2, 1)) * 8192 + count()) + 3, 4) + 2 * (2 * count() + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('commit_metrics', 'file_hotspot_daily', 'file_metrics_daily', 'ic_landscape_rolling_30d', 'repo_metrics_daily', 'team_cognitive_load_daily', 'team_metrics_daily', 'user_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate
SELECT o.table_name AS table_name, o.rows_in_range AS rows_in_range, o.keys_in_range AS keys_in_range,
  o.commit_rows_any_version AS commit_rows_any_version, o.commit_keys_newest AS commit_keys_newest, o.first_day AS first_day, read_rows_cap,
  (SELECT uniqExact(org_id) FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) AS orgs
FROM (
  SELECT 'repo_metrics_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, day, day AS d, count() AS n, countIf(commits_count > 0 OR total_loc_touched > 0 OR avg_commit_size_loc > 0 OR large_commit_ratio > 0 OR rework_churn_ratio_30d > 0 OR single_owner_file_ratio_30d > 0 OR bus_factor > 0 OR code_ownership_gini > 0) AS c_any, argMax(toUInt8(commits_count > 0 OR total_loc_touched > 0 OR avg_commit_size_loc > 0 OR large_commit_ratio > 0 OR rework_churn_ratio_30d > 0 OR single_owner_file_ratio_30d > 0 OR bus_factor > 0 OR code_ownership_gini > 0), computed_at) AS c_new
        FROM repo_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY repo_id, day) AS k
  UNION ALL
  SELECT 'user_metrics_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, author_email, day, day AS d, count() AS n, countIf(commits_count > 0 OR loc_added > 0 OR loc_deleted > 0 OR files_changed > 0 OR large_commits_count > 0 OR avg_commit_size_loc > 0 OR loc_touched > 0) AS c_any, argMax(toUInt8(commits_count > 0 OR loc_added > 0 OR loc_deleted > 0 OR files_changed > 0 OR large_commits_count > 0 OR avg_commit_size_loc > 0 OR loc_touched > 0), computed_at) AS c_new
        FROM user_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY repo_id, author_email, day) AS k
  UNION ALL
  SELECT 'commit_metrics' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, day, author_email, commit_hash, day AS d, count() AS n, countIf(1 = 1) AS c_any, argMax(toUInt8(1 = 1), computed_at) AS c_new
        FROM commit_metrics WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY repo_id, day, author_email, commit_hash) AS k
  UNION ALL
  SELECT 'team_metrics_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT team_id, repo_id, day, day AS d, count() AS n, countIf(commits_count > 0 OR after_hours_commits_count > 0 OR weekend_commits_count > 0) AS c_any, argMax(toUInt8(commits_count > 0 OR after_hours_commits_count > 0 OR weekend_commits_count > 0), computed_at) AS c_new
        FROM team_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY team_id, repo_id, day) AS k
  UNION ALL
  SELECT 'file_metrics_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, day, path, day AS d, count() AS n, countIf(churn > 0 OR commits_count > 0) AS c_any, argMax(toUInt8(churn > 0 OR commits_count > 0), computed_at) AS c_new
        FROM file_metrics_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY repo_id, day, path) AS k
  UNION ALL
  SELECT 'file_hotspot_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, day, file_path, day AS d, count() AS n, countIf(churn_commits_30d > 0 OR churn_loc_30d > 0) AS c_any, argMax(toUInt8(churn_commits_30d > 0 OR churn_loc_30d > 0), computed_at) AS c_new
        FROM file_hotspot_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY repo_id, day, file_path) AS k
  UNION ALL
  SELECT 'ic_landscape_rolling_30d' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT repo_id, team_id, map_name, as_of_day, identity_id, as_of_day AS d, count() AS n, countIf(churn_loc_30d > 0) AS c_any, argMax(toUInt8(churn_loc_30d > 0), computed_at) AS c_new
        FROM ic_landscape_rolling_30d WHERE startsWith(org_id, 'f0f0f0f0') AND as_of_day < toDate('2031-01-02')
        GROUP BY repo_id, team_id, map_name, as_of_day, identity_id) AS k
  UNION ALL
  SELECT 'team_cognitive_load_daily' AS table_name, sum(k.n) AS rows_in_range, count() AS keys_in_range,
    sum(k.c_any) AS commit_rows_any_version, countIf(k.c_new = 1) AS commit_keys_newest, min(k.d) AS first_day
  FROM (SELECT team_id, day, day AS d, count() AS n, countIf(ifNull(after_hours_commit_ratio, 0) > 0 OR ifNull(weekend_commit_ratio, 0) > 0) AS c_any, argMax(toUInt8(ifNull(after_hours_commit_ratio, 0) > 0 OR ifNull(weekend_commit_ratio, 0) > 0), computed_at) AS c_new
        FROM team_cognitive_load_daily WHERE startsWith(org_id, 'f0f0f0f0') AND day < toDate('2031-01-02')
        GROUP BY team_id, day) AS k
) AS o
WHERE cost_gate = 0
ORDER BY o.table_name;
`},
}

// f10SplitAll = the statements of a form as sent: each ends at a line that does not start with "--" and ends in ";", and starts at the
// first non-blank line after the one before (comment lines are sent).
func f10SplitAll(text string) []string {
	lines := strings.Split(text, "\n")
	var out []string
	start := 0
	for i, l := range lines {
		if strings.HasPrefix(l, "--") || !strings.HasSuffix(l, ";") {
			continue
		}
		a := start
		for a < i && strings.TrimSpace(lines[a]) == "" {
			a++
		}
		out = append(out, strings.Join(lines[a:i+1], "\n"))
		start = i + 1
	}
	return out
}

// f10OneStatement: the sent text holds exactly one ';' outside its comment lines (one statement per call).
func f10OneStatement(cut string) bool {
	var code []string
	for _, l := range strings.Split(cut, "\n") {
		if !strings.HasPrefix(l, "--") {
			code = append(code, l)
		}
	}
	return strings.Count(strings.Join(code, "\n"), ";") == 1
}

// TestFloor13902v10EveryConnectorCallAtMost14000Chars (no ClickHouse; pm card-wide rule): every statement any card line sends by the CH
// connector is ONE statement and <= 14,000 chars as sent: the Q-f1 statements as FILLED (FROM 2020-01-01, TO a day, the 12-hex nonce;
// a chunk fill has the same lengths), the SIZE-13902-5 calls, and the other forms of f10Other (T0 filled).
func TestFloor13902v10EveryConnectorCallAtMost14000Chars(t *testing.T) {
	const limit = 14000
	filled := f6Fill(t, f17Worst(f6Form), "2020-01-01", "2031-01-02")
	var floor []string
	for _, label := range append([]string{"Q0"}, f6Labels...) {
		cut := f10CardCut(t, "FLOOR-13902-12 filled", filled, "-- "+label+" ")
		if len(cut) > limit || !f10OneStatement(cut) {
			t.Errorf("CALL FLOOR-13902-12 filled %s: %d chars, one statement %v (want <= %d, true)", label, len(cut), f10OneStatement(cut), limit)
		}
		floor = append(floor, fmt.Sprintf("%s %d", label, len(cut)))
	}
	for i := 1; i <= 7; i++ {
		if cut := f10CardCut(t, "SIZE-13902-5", f6Size, fmt.Sprintf("-- stmt%d ", i)); len(cut) > limit || !f10OneStatement(cut) {
			t.Errorf("CALL SIZE-13902-5 stmt%d: %d chars, one statement %v (want <= %d, true)", i, len(cut), f10OneStatement(cut), limit)
		}
	}
	for i := 1; i <= 12; i++ {
		if cut := f10CardCut(t, "SIZE-13902-10", f17Size, fmt.Sprintf("-- stmt%d ", i)); len(cut) > limit || !f10OneStatement(cut) {
			t.Errorf("CALL SIZE-13902-10 stmt%d: %d chars, one statement %v (want <= %d, true)", i, len(cut), f10OneStatement(cut), limit)
		}
	}
	t.Logf("CALL FLOOR-13902-17 as filled, longest F1 atoms (chars sent, limit %d): %s", limit, strings.Join(floor, ", "))
	for _, f := range f10Other {
		text := f.text
		if f.t0 {
			text = strings.ReplaceAll(text, "{{T0_UTC}}", "2031-01-02 03:04:05")
		}
		if strings.Contains(text, "{{") {
			t.Errorf("CALL %s: a placeholder is left after the fill", f.name)
		}
		var got []string
		for i, cut := range f10SplitAll(text) {
			if len(cut) > limit || !f10OneStatement(cut) {
				t.Errorf("CALL %s statement %d: %d chars, one statement %v (want <= %d, true)", f.name, i+1, len(cut), f10OneStatement(cut), limit)
			}
			if i >= len(f.want) || len(cut) != f.want[i] {
				t.Errorf("CALL %s statement %d: %d chars, the lane measured %v on the real file %s (the scrub must keep every length)", f.name, i+1, len(cut), f.want, f.realSHA12)
			}
			got = append(got, fmt.Sprint(len(cut)))
		}
		if len(got) != len(f.want) {
			t.Errorf("CALL %s: %d statements, want %d", f.name, len(got), len(f.want))
		}
		t.Logf("CALL %s (real %s): %d statements, chars sent %s (limit %d)", f.name, f.realSHA12, len(got), strings.Join(got, ", "), limit)
	}
}
