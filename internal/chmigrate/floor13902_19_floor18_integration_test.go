//go:build integration

package chmigrate_test

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

// Throwaway exec proof of FLOOR-13902-18 (CHAOS-13902 method (B) + option R; PLAN-13902-38-18 / -19): not for merge.
// f19Form = FLOOR-13902-18 with the org prefix swapped (sha256 pinned): Q0 + 20 statements; the run ranges stmt5, stmt8..stmt14 and
// stmt2 / stmt6 at N 1 carry the Kc gate in hundredths and the P = 1 SETTINGS clause; every other statement = FLOOR-13902-17.
const f19FormSHA256 = "9f495a2e8907f18c171b6b04bd2add73ef5b0f995c29051e19c4a3140ff19777"

const f19Form = `-- FLOOR-13902-18: raw floor + gone-repository read of CHAOS-13902 (card -39), every family the recompute can ERASE. = FLOOR-13902-17
--   (ca993d21a71a) under method (B) + option R (PLAN-13902-38-15 / -16 / -18 / -19; acp + pm 2026-12-03). Lane l13902-39 (lead fcsup),
--   2026-12-03. Prod: NOT EXECUTED. ClickHouse, SELECT only, no SET statement; Q0 + 20 statements (cut marker '-- stmtN ' / '-- Q0 ').
-- Changed statements (every other statement is byte-equal to FLOOR-13902-17):
--   RUN RANGES stmt5, stmt8..stmt14 (N_max 8; FLOOR-13902-17 run parts 0..7): RUN_RAW_Sn = a method (B) repo range (repo_id >= /
--     < OUR cell constants: the C_h grid and its depth-d steps of both UUID halves, as SIZE-13902-13), filled by the R fill from the call-S
--     cells (CALLS-13902-15: R INPUT at D3); '0' = an empty slot. The lib MIN-merges raw_first_day over the ranges (as the run parts).
--   stmt2, stmt6 at N 1 (call S set_over 0): no key atoms.
--   REMOVED (VOID under (B)): stmt15, stmt16, stmt36..stmt45 (run parts 8..19), stmt23..stmt27, stmt31, stmt32, stmt46, stmt47 (stmt2-set
--     parts), stmt28..stmt30, stmt33..stmt35 (stmt6-set parts); the F1 run cells; the edge term in u_part.
--   In the changed statements: gate throwIf(intDiv(Kc x u, 100) + 402653184 >= 1 GiB OR max_threads != 1 OR max_final_threads != 1,
--     'STOP-MEM-GATE') with Kc = KC_RUN / KC_S2 / KC_S6 (from the push 8b SLOPE lines, a Kc ledger line; never a paper value);
--     every one ends "SETTINGS max_threads = 1, max_final_threads = 1"; the cost cap counts the raw tables by their org marks
--     (mergeTreeIndex under the prefix + 1 per part; acp read-size-13902-12-acp-1 C1).
--   Margin rows (the fill's checks, not in the SQL): run ranges x1.25 (option R: budget_run(Kc) = intDiv(intDiv(67108863900, Kc) x 16, 25),
--     only at Kc_run <= 116 with EDGE-ONLY green; else the run ranges are parked = option P), stmt2 / stmt6 x1.5.
-- (The FLOOR-13902-17 header follows as history; its F1 grid, run cells and edge rules do not apply to this file.)
-- FLOOR-13902-17: raw floor + gone-repository read of CHAOS-13902 (card -39), every family the recompute can ERASE.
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

-- stmt2 CI/CD set at N 1 (FLOOR-13902-18, PLAN-13902-38-18 / -19; call S stmt2-D1: set_over 0): the whole org read in ONE
--   statement. Body = FLOOR-13902-17 stmt2 with no key atoms. Gate: u = u_part (bytes of the org rows of the raw and stored tables, NO
--   edge term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_S2, from the push 8b
--   SLOPE lines; the x1.5 margin row is the fill's check). Cost cap: the raw tables by their org marks (mergeTreeIndex under the prefix
--   + 1 per part), the stored tables by their marks, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT n_rep * (2 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'ci_pipeline_runs')) + sumIf(marks * multiIf(table = 'cicd_metrics_daily', 3, table = 'testops_pipeline_metrics_daily', 2, table = 'testops_pipeline_stability', 2, table = 'testops_quality_drag', 2, table = 'testops_release_confidence', 2, 1), table NOT IN ('ci_pipeline_runs'))) * 8192 + count()) + 3, 4) + 10 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('ci_pipeline_runs')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'cicd_metrics_daily', 'testops_pipeline_metrics_daily', 'testops_pipeline_stability', 'testops_quality_drag', 'testops_release_confidence')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM cicd_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_pipeline_stability
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_quality_drag
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_release_confidence
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_S2}} * toUInt64(u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
  FULL OUTER JOIN (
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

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

-- stmt5 TESTOPS TEST family, RUN RANGE 0 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S5 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt5 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S5}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S5}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt6 COVERAGE set at N 1 (FLOOR-13902-18, PLAN-13902-38-18 / -19; call S stmt6-D1: set_over 0): the whole org read in ONE
--   statement. Body = FLOOR-13902-17 stmt6 with no key atoms. Gate: u = u_part (bytes of the org rows of the raw and stored tables, NO
--   edge term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_S6, from the push 8b
--   SLOPE lines; the x1.5 margin row is the fill's check). Cost cap: the raw tables by their org marks (mergeTreeIndex under the prefix
--   + 1 per part), the stored tables by their marks, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk2,
  (SELECT n_rep * (2 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'ci_pipeline_runs')) + 2 * (org_mk2 + countIf(table = 'coverage_snapshots')) + sumIf(marks * multiIf(table = 'testops_coverage_metrics_daily', 3, 1), table NOT IN ('ci_pipeline_runs', 'coverage_snapshots'))) * 8192 + count()) + 3, 4) + 9 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('ci_pipeline_runs', 'coverage_snapshots')) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('ci_pipeline_runs', 'coverage_snapshots', 'testops_coverage_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'ci_pipeline_runs') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1 OR (SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'coverage_snapshots') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  ((SELECT sum(byteSize(org_id, repo_id, run_id, last_synced, status, started_at, finished_at)) FROM ci_pipeline_runs
     WHERE startsWith(org_id, 'f0f0f0f0') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, run_id, snapshot_id, last_synced)) FROM coverage_snapshots
     WHERE startsWith(org_id, 'f0f0f0f0') AND org_gate = 0)
   + (SELECT sum(byteSize(org_id, repo_id, day, retracted, computed_at)) FROM testops_coverage_metrics_daily
     WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}') AND org_gate = 0)) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_S6}} * toUInt64(u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
          WHERE startsWith(org_id, 'f0f0f0f0') AND day >= toDate('{{FROM}}') AND day <= toDate('{{TO}}')
          GROUP BY repo_id, day) AS k
    WHERE k.rt = 0 GROUP BY k.repo_id
    ) AS st
    ARRAY JOIN multiIf(st.s_family = 'testops_coverage_metrics_daily', ['ci_pipeline_runs.started', 'coverage_snapshots'],
                     ['?']) AS raw_name
  ) AS p
  FULL OUTER JOIN (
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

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

-- stmt8 TESTOPS TEST family, RUN RANGE 1 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S8 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt8 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S8}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S8}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt9 TESTOPS TEST family, RUN RANGE 2 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S9 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt9 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S9}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S9}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt10 TESTOPS TEST family, RUN RANGE 3 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S10 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt10 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S10}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S10}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt11 TESTOPS TEST family, RUN RANGE 4 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S11 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt11 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S11}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S11}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt12 TESTOPS TEST family, RUN RANGE 5 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S12 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt12 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S12}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S12}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt13 TESTOPS TEST family, RUN RANGE 6 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S13 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt13 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S13}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S13}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

-- stmt14 TESTOPS TEST family, RUN RANGE 7 of N_max 8 (FLOOR-13902-18, option R, PLAN-13902-38-18 / -19): FLOOR-13902-5 stmt2 on
--   the repo range RUN_RAW_S14 (method (B): repo_id >= / < OUR cell constants, filled by the R fill from the call-S cells; '0' =
--   an empty slot, control row only). Body = FLOOR-13902-17 stmt14 (one FINAL read of test_suite_results; every stored scope in every
--   range; the lib MIN-merges raw_first_day over the ranges). Gate: u = mem_in.1 + u_part (the range bytes, every version, NO edge
--   term); throwIf(intDiv(Kc x u, 100) + B >= 1 GiB OR max_threads != 1 OR max_final_threads != 1) (Kc = KC_RUN, from the push 8b
--   SLOPE lines; R margin x1.25 is the fill's check). Cost cap: test_suite_results by its org marks (mergeTreeIndex under the prefix
--   + 1 per part) x 3, the stored table by its marks x 2, + 2 x the mergeTreeIndex rows. P = 1 (SETTINGS clause).
WITH (SELECT count() FROM clusterAllReplicas('default', system.one)) AS n_rep,
  ifNull((SELECT count() FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0')), 0) AS org_mk1,
  (SELECT (sumIf(if(part_type = 'Wide', column_data_uncompressed_bytes, data_uncompressed_bytes), active AND (part_type = 'Wide' OR column = 'org_id') AND ((table, column) IN (('testops_test_metrics_daily', 'org_id'), ('testops_test_metrics_daily', 'repo_id'), ('testops_test_metrics_daily', 'day'), ('testops_test_metrics_daily', 'retracted'), ('testops_test_metrics_daily', 'computed_at')))), count())
     FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('testops_test_metrics_daily')) AS mem_in,
  (SELECT n_rep * (1 * intDiv(5 * ((3 * (org_mk1 + countIf(table = 'test_suite_results')) + sumIf(marks * multiIf(table = 'testops_test_metrics_daily', 2, 1), table NOT IN ('test_suite_results'))) * 8192 + count()) + 3, 4) + 5 * (2 * count() + 1) + 2 * sumIf(marks + 1, table IN ('test_suite_results')) + 2 * tupleElement(mem_in, 2) + 1) FROM system.parts WHERE active AND database = currentDatabase()
      AND table IN ('test_suite_results', 'testops_test_metrics_daily')) AS read_rows_cap,
  (SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE')) AS cost_gate,
  (SELECT throwIf((SELECT uniqExact(org_id) FROM mergeTreeIndex(currentDatabase(), 'test_suite_results') WHERE startsWith(org_id, 'f0f0f0f0') AND cost_gate = 0) != 1, 'STOP-ORG-MARKS')) AS org_gate,
  (SELECT sum(byteSize(org_id, repo_id, run_id, suite_id, last_synced, report_slot, run_attempt, retracted, legacy_suite_ids, started_at, finished_at)) FROM test_suite_results
     WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S14}} AND org_gate = 0) AS u_part,
  (SELECT throwIf(cost_gate = 0 AND (intDiv({{KC_RUN}} * toUInt64(tupleElement(mem_in, 1) + u_part), 100) + 402653184 >= 1073741824 OR getSetting('max_threads') != 1
     OR getSetting('max_final_threads') != 1), 'STOP-MEM-GATE')) AS mem_gate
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
                      FROM test_suite_results FINAL WHERE startsWith(org_id, 'f0f0f0f0') AND {{RUN_RAW_S14}}) AS v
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
ORDER BY family, raw_table, scope_id
SETTINGS max_threads = 1, max_final_threads = 1;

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
`

var f19Run = []string{"stmt5", "stmt8", "stmt9", "stmt10", "stmt11", "stmt12", "stmt13", "stmt14"}

var f19Labels = []string{"stmt1", "stmt2", "stmt3", "stmt4", "stmt5", "stmt6", "stmt7", "stmt8", "stmt9", "stmt10", "stmt11", "stmt12", "stmt13",
	"stmt14", "stmt17", "stmt18", "stmt19", "stmt20", "stmt21", "stmt22"}

// f19Changed = the statements FLOOR-13902-18 changed (every other statement is byte-equal to FLOOR-13902-17).
func f19Changed(label string) bool {
	if label == "stmt2" || label == "stmt6" {
		return true
	}
	for _, l := range f19Run {
		if l == label {
			return true
		}
	}
	return false
}

// f19Split = the statements of FLOOR-13902-18 by label ("Q0" too), each without its ';'.
func f19Split(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, st := range floor2Split(f19Form) {
		if st.label == "" {
			out["Q0"] = st.text
			continue
		}
		out[st.label] = st.text
	}
	if len(out) != 1+len(f19Labels) {
		t.Fatalf("FLOOR-13902-18: %d statements, want Q0 + %d", len(out), len(f19Labels))
	}
	return out
}

// f19Atom = the method (B) repo range atom [lo, hi) ("" = open side; both open = "1").
func f19Atom(lo, hi string) string {
	var a []string
	if lo != "" {
		a = append(a, "repo_id >= toUUID('"+lo+"')")
	}
	if hi != "" {
		a = append(a, "repo_id < toUUID('"+hi+"')")
	}
	if len(a) == 0 {
		return "1"
	}
	return "(" + strings.Join(a, " AND ") + ")"
}

// f19Ranges = the run-range atoms of the cut constants (CH order): [-, c1), [c1, c2), .., [ck, -); the unused slots get '0'.
func f19Ranges(cuts []string) map[string]string {
	out := map[string]string{}
	for i, label := range f19Run {
		switch {
		case i > len(cuts):
			out[label] = "0"
		case i == 0 && len(cuts) == 0:
			out[label] = "1"
		case i == 0:
			out[label] = f19Atom("", cuts[0])
		case i == len(cuts):
			out[label] = f19Atom(cuts[i-1], "")
		default:
			out[label] = f19Atom(cuts[i-1], cuts[i])
		}
	}
	return out
}

// f19Fill = text with the run-range atom of every run slot (default '0' = an empty slot), the three Kc values, FROM / TO / FILL_ID.
func f19Fill(t *testing.T, text string, atoms map[string]string, kcRun, kc2, kc6 uint64, from, to string) string {
	t.Helper()
	pairs := []string{"{{KC_RUN}}", fmt.Sprint(kcRun), "{{KC_S2}}", fmt.Sprint(kc2), "{{KC_S6}}", fmt.Sprint(kc6)}
	for _, label := range f19Run {
		atom, ok := atoms[label]
		if !ok {
			atom = "0"
		}
		pairs = append(pairs, "{{RUN_RAW_S"+strings.TrimPrefix(label, "stmt")+"}}", atom)
	}
	return f6Fill(t, strings.NewReplacer(pairs...).Replace(text), from, to)
}

// f19Stmt = one statement of FLOOR-13902-18 as filled, cut by the card rule, without its ';'.
func f19Stmt(t *testing.T, label string, atoms map[string]string, kcRun, kc2, kc6 uint64, from, to string) string {
	t.Helper()
	return strings.TrimSuffix(f10CardCut(t, "FLOOR-13902-18", f19Fill(t, f19Form, atoms, kcRun, kc2, kc6, from, to), "-- "+label+" "), ";")
}

// f19BudgetRun = the option-R margin row: intDiv(intDiv(67108863900, Kc) x 16, 25) = u_limit(Kc / 100) x 0.8 / 1.25.
func f19BudgetRun(kc uint64) uint64 { return 67108863900 / kc * 16 / 25 }

// f19Kc = max(100, ceil(125 x slope)): K in hundredths from the measured T1 slope (PLAN-13902-38-16 (iii)).
func f19Kc(slope float64) uint64 {
	if s := math.Ceil(125 * slope); s > 100 {
		return uint64(s)
	}
	return 100
}

// f19Decide = the R fill branch (PLAN-13902-38-19 s4): exit 0 R-OK, 6 R-RECOMPUTED (pass + INFO), 5 OPTION-P, with the message.
func f19Decide(kcRun uint64, edgeGreen bool, rangeBytes, rangeMaxRepo []uint64) (int, string) {
	b := f19BudgetRun(kcRun)
	switch {
	case !edgeGreen:
		return 5, "OPTION-P run parts parked: EDGE-ONLY red"
	case kcRun > 116:
		return 5, fmt.Sprintf("OPTION-P run parts parked: Kc_run=%d > 116", kcRun)
	}
	for i := range rangeBytes {
		if rangeBytes[i] > b || rangeMaxRepo[i] > b {
			return 5, fmt.Sprintf("OPTION-P run parts parked: range %d bytes %d (max repo %d) > budget_run %d", i, rangeBytes[i], rangeMaxRepo[i], b)
		}
	}
	if kcRun > 102 {
		return 6, fmt.Sprintf("R-RECOMPUTED Kc_run=%d budget_run=%d (Kc 103..116, A fits)", kcRun, b)
	}
	return 0, fmt.Sprintf("R-OK Kc_run=%d budget_run=%d", kcRun, b)
}

// f19U = the gate U of a filled statement, read by its own WITH (cost / ORG gates included): mem_in.1 + u_part or u_part.
func f19U(t *testing.T, ctx context.Context, conn driver.Conn, text string) uint64 {
	t.Helper()
	i := strings.Index(text, "\nWITH ")
	j := strings.Index(text, " AS u_part,")
	if i < 0 || j < 0 {
		t.Fatalf("f19U: no WITH / u_part")
	}
	expr := "u_part"
	if strings.Contains(text[:j], " AS mem_in,") {
		expr = "tupleElement(mem_in, 1) + u_part"
	}
	var u uint64
	if err := conn.QueryRow(ctx, text[i+1:j+len(" AS u_part")]+"\nSELECT toUInt64(ifNull("+expr+", 0))").Scan(&u); err != nil {
		t.Fatalf("f19U: %v", err)
	}
	return u
}

// f19Fired = the call stopped with code 395 and want, before the scan (query_log ExceptionBeforeStart only).
func f19Fired(err error, q f6QL, want string) bool {
	return err != nil && strings.Contains(err.Error(), want) && strings.Contains(err.Error(), "395") && len(q.types) == 1 && q.types[0] == "ExceptionBeforeStart"
}

var f19GateRE = regexp.MustCompile(`\(SELECT throwIf\(cost_gate = 0 AND \(intDiv\(\{\{KC_(RUN|S2|S6)\}\} \* toUInt64\(`)

// TestFloor13902v19StaticTextAndFill (no ClickHouse): the FLOOR-13902-18 shape and the R fill branch.
// TEXT: Q0 + 20 statements; every unchanged statement = its FLOOR-13902-17 text byte for byte; each changed one holds the Kc gate once,
// "SETTINGS max_threads = 1, max_final_threads = 1" once (its last line), the max_threads / max_final_threads != 1 arms, the org-mark
// cost cap, no edge term (24576), no F1 placeholder; every statement filled with the longest atoms is ONE statement of <= 14,000 chars;
// every hash call in a changed statement sits inside toString( (none is fine).
// FILL: the f19Decide exits on synthetic sizes (budget_run fractions, not prod numbers): 0, 6 (Kc 110), 5 (Kc 117 on an A-shaped repo
// = 0.9 x budget_run(102)), 5 (EDGE-ONLY red), 5 (a 2-repo range at 1.2 x budget_run(102)).
func TestFloor13902v19StaticTextAndFill(t *testing.T) {
	const limit = 14000
	f3Pin(t, "FLOOR-13902-18", f19Form, f19FormSHA256)
	forms := f19Split(t)
	old := map[string]string{}
	for _, st := range floor2Split(f6Form) {
		old[st.label] = st.text
	}
	d4 := f18Lower([]uint64{2, 9, 3, 12}).uuid()
	d4b := f18Lower([]uint64{2, 9, 3, 13}).uuid()
	long := map[string]string{}
	for _, label := range f19Run {
		long[label] = f19Atom(d4, d4b)
	}
	most := 0
	var lens []string
	for _, label := range f19Labels {
		text := forms[label]
		if !f19Changed(label) {
			if text != old[label] {
				t.Errorf("TEXT %s: not byte-equal to FLOOR-13902-17", label)
			}
		} else {
			body := chmigrate.StripLineComments(text)
			for _, one := range []string{"SETTINGS max_threads = 1, max_final_threads = 1", "getSetting('max_threads') != 1", "getSetting('max_final_threads') != 1",
				"'STOP-MEM-GATE'", "'STOP-COST-GATE'", "'STOP-ORG-MARKS'", "AS org_mk1,"} {
				if strings.Count(body, one) != 1 {
					t.Errorf("TEXT %s: %q %d times, want 1", label, one, strings.Count(body, one))
				}
			}
			if len(f19GateRE.FindAllString(body, -1)) != 1 || strings.Contains(body, "24576") || strings.Contains(text, "{{F1_") || !strings.HasSuffix(strings.TrimSpace(text), "SETTINGS max_threads = 1, max_final_threads = 1") {
				t.Errorf("TEXT %s: Kc gate %d times (want 1), edge term %v, F1 placeholder %v, SETTINGS last %v", label, len(f19GateRE.FindAllString(body, -1)),
					strings.Contains(body, "24576"), strings.Contains(text, "{{F1_"), strings.HasSuffix(strings.TrimSpace(text), "SETTINGS max_threads = 1, max_final_threads = 1"))
			}
			code := chmigrate.StripLineComments(text)
			for _, m := range f18HashRE.FindAllStringIndex(code, -1) {
				if !strings.HasSuffix(code[:m[0]], "toString(") {
					t.Errorf("HASH %s: %q not inside toString(", label, code[m[0]:m[1]])
				}
			}
		}
		cut := f10CardCut(t, "FLOOR-13902-18 filled", f19Fill(t, f19Form, long, 999, 999, 999, "2020-01-01", "2031-01-02"), "-- "+label+" ")
		if len(cut) > limit || !f10OneStatement(cut) {
			t.Errorf("LEN %s: %d chars, one statement %v (want <= %d, true)", label, len(cut), f10OneStatement(cut), limit)
		}
		most = max(most, len(cut))
		lens = append(lens, fmt.Sprintf("%s %d", label, len(cut)))
	}
	t.Logf("LEN FLOOR-13902-18 as filled (longest atoms, Kc 999): %s; max %d", strings.Join(lens, ", "), most)
	b := f19BudgetRun(102)
	a900, a250, a1200, half := b*9/10, b/4, b*12/10, b/2
	cases := []struct {
		name      string
		kc        uint64
		edge      bool
		bytes, mx []uint64
		exit      int
		prefix    string
	}{
		{"R-OK", 102, true, []uint64{a900, a250}, []uint64{a900, a250}, 0, "R-OK"},
		{"R-RECOMPUTED", 110, true, []uint64{a900}, []uint64{a900}, 6, "R-RECOMPUTED Kc_run=110"},
		{"P-KC-117", 117, true, []uint64{a900}, []uint64{a900}, 5, "OPTION-P run parts parked: Kc_run=117"},
		{"P-EDGE", 102, false, []uint64{half}, []uint64{half}, 5, "OPTION-P run parts parked: EDGE-ONLY red"},
		{"P-TWO-REPOS", 102, true, []uint64{a1200}, []uint64{a900}, 5, "OPTION-P run parts parked: range 0"},
	}
	for _, c := range cases {
		exit, msg := f19Decide(c.kc, c.edge, c.bytes, c.mx)
		if exit != c.exit || !strings.HasPrefix(msg, c.prefix) {
			t.Errorf("FILL %s: exit %d %q, want %d %q...", c.name, exit, msg, c.exit, c.prefix)
		} else {
			t.Logf("FILL %s: exit %d %s", c.name, exit, msg)
		}
	}
}

// f19Point = one K-measure point: the gate U, the query_log peak, read_rows, the cap, how it ran (K0 = the gate set to 0 to measure).
type f19Point struct {
	u, peak, read, capRows uint64
	k0                     bool
	mt, mft                string
}

// f19Measure runs one filled statement at T1 (the client sends 16, the SETTINGS clause pins 1): when the gate would fire at kc it
// runs the copy with Kc 0 (measure only; the data path is the same).
func f19Measure(t *testing.T, ctx context.Context, conn driver.Conn, run *f6Run, phase, text string, kc uint64) f19Point {
	t.Helper()
	u := f19U(t, ctx, conn, text)
	p := f19Point{u: u}
	if kc*u/100+402653184 >= 1073741824 {
		gate := fmt.Sprintf("intDiv(%d * toUInt64(", kc)
		if strings.Count(text, gate) != 1 {
			t.Fatalf("%s: gate %q not once", phase, gate)
		}
		text = strings.Replace(text, gate, "intDiv(0 * toUInt64(", 1)
		p.k0 = true
	}
	got, q, mt, err := f18One(t, ctx, conn, run, phase, text, 16)
	if err != nil || len(got) == 0 || len(q.types) != 1 || q.types[0] != "QueryFinish" {
		t.Fatalf("%s: rows %d err %v query_log %v", phase, len(got), err, q.types)
	}
	var mft string
	if serr := conn.QueryRow(ctx, "SELECT Settings['max_final_threads'] FROM system.query_log WHERE type = 'QueryFinish' AND is_initial_query AND log_comment LIKE ? ORDER BY event_time_microseconds DESC LIMIT 1", "f6-"+phase+"-%").Scan(&mft); serr != nil {
		t.Fatalf("%s: max_final_threads: %v", phase, serr)
	}
	p.peak, p.read, p.mt, p.mft = q.memory, q.read, mt, mft
	p.capRows = f6Uint(t, got[0]["read_rows_cap"])
	return p
}

// f19Slope = the max slope over the pairs with dU >= minDU (and the pair list), for the K measure.
func f19Slope(pts []f19Point, minDU uint64) (float64, []string) {
	best := -1.0
	var lines []string
	for i := range pts {
		for j := i + 1; j < len(pts); j++ {
			if pts[j].u < pts[i].u+minDU {
				continue
			}
			s := (float64(pts[j].peak) - float64(pts[i].peak)) / float64(pts[j].u-pts[i].u)
			lines = append(lines, fmt.Sprintf("U %d->%d peak %d->%d slope %.3f", pts[i].u, pts[j].u, pts[i].peak, pts[j].peak, s))
			best = math.Max(best, s)
		}
	}
	return best, lines
}

// f19Set = one K measure: the points, slope, Kc and the WANT checks (>= 1 pair; a top point >= 0.8 x u_limit(paper Kc); every point
// peak <= (Kc x U / 100 + B) / 1.25; every point read <= cap and ran with max_threads / max_final_threads 1).
func f19Set(t *testing.T, name string, paper uint64, pts []f19Point) (uint64, []string) {
	t.Helper()
	uLimit := 67108863900 / paper
	slope, pairs := f19Slope(pts, uLimit/4)
	kc := f19Kc(slope)
	var lines []string
	top := uint64(0)
	for i, p := range pts {
		top = max(top, p.u)
		bound := (kc*p.u/100 + 402653184) * 4 / 5
		lines = append(lines, fmt.Sprintf("POINT %s %d: U %d peak %d (bound %d) read %d cap %d k0 %v max_threads %s max_final_threads %s", name, i, p.u, p.peak, bound, p.read, p.capRows, p.k0, p.mt, p.mft))
		if p.peak > bound || p.read > p.capRows || p.mt != "1" || p.mft != "1" {
			t.Errorf("K %s point %d: peak %d > bound %d, or read %d > cap %d, or threads %s / %s != 1", name, i, p.peak, bound, p.read, p.capRows, p.mt, p.mft)
		}
	}
	if len(pairs) == 0 || top < uLimit*4/5 {
		t.Errorf("K %s: %d pairs with dU >= %d, top U %d (want >= 1 pair and top >= %d)", name, len(pairs), uLimit/4, top, uLimit*4/5)
	}
	lines = append(lines, fmt.Sprintf("SLOPE %s T1 max %.3f -> Kc %d (paper %d); pairs: %s", name, slope, kc, paper, strings.Join(pairs, "; ")))
	return kc, lines
}

// TestFloor13902v19Peak (PLAN-13902-38-16 (i) / -18 s6): the K measure at P = 1 of the FLOOR-13902-18 run range (one repo per range,
// >= 6 data parts), of stmt2 and of stmt6 at N 1, the EDGE-ONLY arm, the R band, and the DIAG print (one deliberate red, subtest DIAG:
// INFO; it prints the SLOPE / POINT lines, the Kc ledger line, the EDGE-ONLY numbers and the call-S rows of the K data).
// WANT (the other subtests): per set >= 1 pair with dU >= 0.25 x u_limit(paper Kc), a top point >= 0.8 x u_limit(paper Kc), every point
// under (Kc x U / 100 + B) / 1.25 with the measured Kc, read <= cap, max_threads 1 and max_final_threads 1 when the client sends 16;
// EDGE-ONLY (a ~0-row range between two repos in every data part): peak <= (Kc x U / 100 + B) / 1.25 and read <= cap; the R band: a run
// point with U in [0.8, 1.0] x budget_run(Kc_run) ran with the real gate (not K0).
func TestFloor13902v19Peak(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-18", f19Form, f19FormSHA256)
	f19Split(t)
	var diag []string
	// rows of about the prod width (the legacy lists and the status / snapshot ids padded): the 0.8 x u_limit point stays on the 20 M pass
	// path of the cost cap
	runID := map[string]string{"run_id": "toString(rand(19) % 400000)", "suite_id": "concat('s', toString(rand(11) % 50))",
		"legacy_suite_ids": "arrayMap(j -> concat('s', toString(rand(25 + j) % 50), repeat('x', 24)), range(1 + rand(16) % 4))"}
	setID := map[string]string{"run_id": "toString(rand(19) % 400000)", "snapshot_id": "concat(toString(rand(30)), repeat('z', 150))",
		"status": "concat(arrayElement(['success', 'failure', 'deleted', 'running', 'canceled'], 1 + rand(8) % 5), repeat(' ', 160))"}
	r1 := f18Plus(f18Lower([]uint64{2}), 1, 1)
	r2 := f18Plus(f18Lower([]uint64{9}), 1, 1)
	edgeOK := true
	var kcRun, kc2, kc6 uint64
	t.Run("PeakRunRanges", func(t *testing.T) {
		conn := f3Schema(t, ctx, f18Tables())
		run := &f6Run{t: t, ctx: ctx, conn: conn}
		f6Scale(t, ctx, conn, "test_suite_results", 600000, 6, 6100, []string{r1, r2}, runID, "")
		f6Scale(t, ctx, conn, "testops_test_metrics_daily", 4000, 2, 6110, []string{r1, r2}, nil, "")
		atom := map[string]string{"stmt5": f19Atom(f18Lower([]uint64{2}).uuid(), f18Lower([]uint64{3}).uuid())}
		text := func(kc uint64) string {
			return f19Stmt(t, "stmt5", atom, kc, 178, 100, "2020-01-01", f3RunDayN)
		}
		var pts []f19Point
		target := uint64(67108863900 / 102 * 85 / 100)
		for step := 0; step < 24; step++ {
			p := f19Measure(t, ctx, conn, run, fmt.Sprintf("K-RUN-%d", step), text(102), 102)
			pts = append(pts, p)
			if p.u >= target {
				break
			}
			f6Scale(t, ctx, conn, "test_suite_results", 250000, 1, 6200+step, []string{r1}, runID, "")
		}
		var lines []string
		kcRun, lines = f19Set(t, "run", 102, pts)
		diag = append(diag, lines...)
		band := false
		b := f19BudgetRun(kcRun)
		for _, p := range pts {
			if !p.k0 && p.u >= b*4/5 && p.u <= b {
				band = true
			}
		}
		diag = append(diag, fmt.Sprintf("R-BAND run: budget_run(%d) %d, a real-gate point in [0.8, 1.0] x budget_run: %v", kcRun, b, band))
		if !band {
			t.Errorf("R-BAND: no run point with U in [%d, %d] ran with the real gate", b*4/5, b)
		}
		// EDGE-ONLY: the range between r1's and r2's cells (cells 3..8: no repo), cut inside every data part
		edge := map[string]string{"stmt5": f19Atom(f18Lower([]uint64{3}).uuid(), f18Lower([]uint64{9}).uuid())}
		et := f19Stmt(t, "stmt5", edge, kcRun, 178, 100, "2020-01-01", f3RunDayN)
		var inRange, parts uint64
		if err := conn.QueryRow(ctx, "SELECT count() FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0') AND "+edge["stmt5"]).Scan(&inRange); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRow(ctx, "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'test_suite_results'").Scan(&parts); err != nil {
			t.Fatal(err)
		}
		ep := f19Measure(t, ctx, conn, run, "EDGE-ONLY", et, kcRun)
		eb := (kcRun*ep.u/100 + 402653184) * 4 / 5
		diag = append(diag, fmt.Sprintf("EDGE-ONLY: rows in range %d, data parts %d, read_rows %d (boundary rows %d), U %d, peak %d (bound %d), cap %d, k0 %v",
			inRange, parts, ep.read, ep.read-inRange, ep.u, ep.peak, eb, ep.capRows, ep.k0))
		if ep.k0 || ep.peak > eb || ep.read > ep.capRows || parts < 6 {
			edgeOK = false
			t.Errorf("EDGE-ONLY: peak %d (bound %d), read %d (cap %d), k0 %v, parts %d (want <= bound, <= cap, false, >= 6)", ep.peak, eb, ep.read, ep.capRows, ep.k0, parts)
		}
		got, _, mt, err := f18One(t, ctx, conn, run, "CALLS-run-D1", f18Call(t, "run", 1), 16)
		diag = append(diag, fmt.Sprintf("CALL-S run D1 on the K data: err %v, max_threads %s", err, mt))
		for _, r := range got {
			diag = append(diag, fmt.Sprintf("  cell %s rows %s bytes %s marks %s repos %s max_repo_bytes %s heavy_n %s cover %s org %s cap %s", r["cell"], r["rows"], r["bytes"], r["marks"], r["repos"], r["max_repo_bytes"], r["heavy_n"], r["cover_rows"], r["org_rows"], r["read_rows_cap"]))
		}
	})
	t.Run("PeakStmt2N1AndStmt6N1", func(t *testing.T) {
		conn := f3Schema(t, ctx, f18Tables())
		run := &f6Run{t: t, ctx: ctx, conn: conn}
		repos := []string{r1, r2, f18Plus(f18Lower([]uint64{12}), 1, 1)}
		for _, table := range []string{"cicd_metrics_daily", "testops_pipeline_metrics_daily", "testops_pipeline_stability", "testops_quality_drag", "testops_release_confidence", "testops_coverage_metrics_daily"} {
			f6Scale(t, ctx, conn, table, 4000, 2, 6300, repos, nil, "")
		}
		f6Scale(t, ctx, conn, "ci_pipeline_runs", 300000, 6, 6310, repos, setID, "")
		f6Scale(t, ctx, conn, "coverage_snapshots", 300000, 6, 6320, repos, setID, "")
		text := func(label string, kc2, kc6 uint64) string {
			return f19Stmt(t, label, nil, 102, kc2, kc6, "2020-01-01", f3RunDayN)
		}
		var p2, p6 []f19Point
		t2, t6 := uint64(67108863900/178*85/100), uint64(67108863900/100*85/100)
		for step := 0; step < 24; step++ {
			a := f19Measure(t, ctx, conn, run, fmt.Sprintf("K-STMT2-%d", step), text("stmt2", 178, 100), 178)
			b := f19Measure(t, ctx, conn, run, fmt.Sprintf("K-STMT6-%d", step), text("stmt6", 178, 100), 100)
			p2, p6 = append(p2, a), append(p6, b)
			if a.u >= t2 && b.u >= t6 {
				break
			}
			if a.u < t2 || b.u < t6 {
				f6Scale(t, ctx, conn, "ci_pipeline_runs", 150000, 1, 6400+step, repos, setID, "")
			}
			if b.u < t6 {
				f6Scale(t, ctx, conn, "coverage_snapshots", 150000, 1, 6500+step, repos, setID, "")
			}
		}
		var l2, l6 []string
		kc2, l2 = f19Set(t, "stmt2", 178, p2)
		kc6, l6 = f19Set(t, "stmt6", 100, p6)
		diag = append(diag, l2...)
		diag = append(diag, l6...)
		for _, set := range []string{"stmt2", "stmt6"} {
			got, _, mt, err := f18One(t, ctx, conn, run, "CALLS-"+set+"-D1", f18Call(t, set, 1), 16)
			diag = append(diag, fmt.Sprintf("CALL-S %s D1 on the K data: err %v, max_threads %s", set, err, mt))
			for _, r := range got {
				diag = append(diag, fmt.Sprintf("  cell %s rows %s bytes %s repos %s max_repo_bytes %s set_over %s cs_rows %s cover %s org %s cap %s", r["cell"], r["rows"], r["bytes"], r["repos"], r["max_repo_bytes"], r["set_over"], r["cs_rows"], r["cover_rows"], r["org_rows"], r["read_rows_cap"]))
			}
		}
	})
	edge := "GREEN"
	if !edgeOK {
		edge = "RED"
	}
	diag = append(diag, fmt.Sprintf("KC-LEDGER run=%d stmt2=%d stmt6=%d edge_only=%s", kcRun, kc2, kc6, edge))
	t.Run("DIAG", func(t *testing.T) {
		t.Errorf("DIAG (INFO, a deliberate red that prints the K measure):\n%s", strings.Join(diag, "\n"))
	})
}

// TestFloor13902v19FiresAndPin: per changed shape (run range stmt5, stmt2, stmt6) on a small fixture, the client at max_threads 16:
// PASS (QueryFinish, read <= cap, query_log max_threads 1 and max_final_threads 1); FIRE-COST (cap >= 0) and FIRE-MEM (Kc so large that
// Kc x U / 100 + B >= 1 GiB): code 395 before the scan; the Kc -> 0 mutant at that U does NOT fire (so a fire check on it FAILS, wanted);
// the copy without the SETTINGS clause and the copy with max_final_threads = 2: STOP-MEM-GATE 395 before the scan.
func TestFloor13902v19FiresAndPin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-18", f19Form, f19FormSHA256)
	conn := f3Schema(t, ctx, f18Tables())
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	repos := []string{f18Plus(f18Lower([]uint64{2}), 1, 1), f18Plus(f18Lower([]uint64{9}), 1, 1)}
	runID := map[string]string{"run_id": "toString(rand(19) % 40000)"}
	for table := range f18Tables() {
		n := 2000
		if table == "test_suite_results" || table == "ci_pipeline_runs" || table == "coverage_snapshots" {
			n = 50000
		}
		f6Scale(t, ctx, conn, table, n, 2, 6600, repos, runID, "")
	}
	atoms := map[string]string{"stmt5": "1"}
	for _, label := range []string{"stmt5", "stmt2", "stmt6"} {
		withKc := func(kc uint64) string {
			kcRun, kc2, kc6 := uint64(102), uint64(178), uint64(100)
			switch label {
			case "stmt5":
				kcRun = kc
			case "stmt2":
				kc2 = kc
			default:
				kc6 = kc
			}
			return f19Stmt(t, label, atoms, kcRun, kc2, kc6, "2020-01-01", f3RunDayN)
		}
		paper := map[string]uint64{"stmt5": 102, "stmt2": 178, "stmt6": 100}[label]
		cut := withKc(paper)
		p := f19Measure(t, ctx, conn, run, "PIN-"+label, cut, paper)
		if p.k0 || p.read > p.capRows || p.mt != "1" || p.mft != "1" {
			t.Errorf("PIN %s: k0 %v read %d cap %d max_threads %s max_final_threads %s (want false, <= cap, 1, 1)", label, p.k0, p.read, p.capRows, p.mt, p.mft)
		} else {
			t.Logf("PIN %s: QueryFinish, read %d <= cap %d, max_threads 1, max_final_threads 1 (client 16)", label, p.read, p.capRows)
		}
		u := f19U(t, ctx, conn, cut)
		big := (1073741824-402653184)*100/u + 1
		fires := []struct {
			name, text, want string
			fire             bool
		}{
			{"COST", f6ReplaceNth(t, cut, "(SELECT throwIf(read_rows_cap >= 20000000, 'STOP-COST-GATE'))", "(SELECT throwIf(read_rows_cap >= 0, 'STOP-COST-GATE'))", 0, 1), "STOP-COST-GATE", true},
			{"MEM", withKc(big), "STOP-MEM-GATE", true},
			{"KC0-MUTANT", withKc(0), "STOP-MEM-GATE", false},
			{"NO-SETTINGS", strings.TrimSuffix(cut, "\nSETTINGS max_threads = 1, max_final_threads = 1"), "STOP-MEM-GATE", true},
			{"FINAL-THREADS-2", f6ReplaceNth(t, cut, "max_final_threads = 1", "max_final_threads = 2", 0, 1), "STOP-MEM-GATE", true},
		}
		for _, f := range fires {
			_, q, _, err := f18One(t, ctx, conn, run, "FIRE-"+f.name+"-"+label, f.text, 16)
			fired := f19Fired(err, q, f.want)
			if fired != f.fire {
				t.Errorf("FIRE-%s %s: fired %v (err %v, query_log %v), want %v", f.name, label, fired, err, q.types, f.fire)
			} else {
				t.Logf("FIRE-%s %s: fired %v as wanted (U %d, Kc for the fire %d)", f.name, label, fired, u, big)
			}
		}
	}
}

// TestFloor13902v19SplitEqualFloor5 (SPLIT-EQUAL; the EqualsFloor5 cell on FLOOR-13902-18): on the FLOOR-13902-5 fixture, for the windows
// PASS, QF1 and ZERO, the family rows of FLOOR-13902-18 (Q0 aside) merged as the lib merges them (the split sets by f11Merge: stmt1 +
// stmt20..stmt22, stmt2, stmt6; then the MIN merge of the run ranges by f6Merge) = the FLOOR-13902-5 stmt1-4 rows; each statement holds one
// control row and orgs 1. Two arms: P (option P, the shipped card: every run slot '0'; testops_test_metrics_daily is dropped from BOTH sides)
// and R (CI only, the run ranges cut at C_8 and C_12, all families: the run-range MIN merge is right if the run set is ever un-parked).
func TestFloor13902v19SplitEqualFloor5(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-18", f19Form, f19FormSHA256)
	conn := f3Schema(t, ctx, f6Tables())
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	f3Exec(t, ctx, conn, f3Fixture(f3Synth(fOrg, "u9@x")))
	f3Exec(t, ctx, conn, f6TSRFixture())
	f3Exec(t, ctx, conn, "INSERT INTO ci_pipeline_runs (org_id, repo_id, run_id, provider, status, started_at, last_synced) VALUES ('"+fOrg+"', '"+r1+"', 'runMark', 'github_actions', 'deleted', '2026-02-01 10:00:00', '2026-02-01 11:00:00')")
	old := map[string]string{}
	for i, st := range floor2Split(f3Form) {
		old[fmt.Sprintf("stmt%d", i+1)] = st.text
	}
	equal := func(phase, from, to string, atoms map[string]string, parked bool) {
		var r5 []map[string]string
		for _, label := range []string{"stmt1", "stmt2", "stmt3", "stmt4"} {
			got, err := run.query(phase+"-F5", "old-"+label, f6Fill(t, old[label], from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s FLOOR-5 %s: %v", phase, label, err)
			}
			r5 = append(r5, got...)
		}
		per := map[string][]string{}
		for _, label := range f19Labels {
			got, err := run.query(phase, "v19-"+label, f19Stmt(t, label, atoms, 102, 178, 100, from, to), 0, nil)
			if err != nil {
				t.Fatalf("%s %s: %v", phase, label, err)
			}
			ctl := 0
			for _, r := range got {
				if r["family"] == "_stmt" {
					ctl++
				}
				if r["orgs"] != "1" {
					t.Errorf("%s %s: orgs %s, want 1", phase, label, r["orgs"])
					break
				}
			}
			if ctl != 1 {
				t.Errorf("%s %s: %d control rows, want 1", phase, label, ctl)
			}
			per[label] = f6Family(got)
		}
		// the split sets as the lib merges them (f11Merge: '_raw' rows into the raw MIN, stored MIN / SUM): stmt1 + stmt20..stmt22 (hash, N 4),
		// stmt2 and stmt6 (N 1); every other statement as it is; then the MIN merge of the run ranges (f6Merge)
		var all []string
		inSet := map[string]bool{}
		for _, set := range [][]string{{"stmt1", "stmt20", "stmt21", "stmt22"}, {"stmt2"}, {"stmt6"}} {
			var parts [][]string
			for _, label := range set {
				parts = append(parts, per[label])
				inSet[label] = true
			}
			all = append(all, f11Merge(t, parts)...)
		}
		for _, label := range f19Labels {
			if !inSet[label] {
				all = append(all, per[label]...)
			}
		}
		a, b := f6Family(r5), f6Merge(all)
		if parked {
			drop := func(rows []string) []string {
				var out []string
				for _, r := range rows {
					if !strings.HasPrefix(r, "testops_test_metrics_daily ") {
						out = append(out, r)
					}
				}
				return out
			}
			a, b = drop(a), drop(b)
		}
		if strings.Join(a, "\n") != strings.Join(b, "\n") {
			t.Errorf("%s [%s, %s]: FLOOR-13902-18 family rows != FLOOR-13902-5:\n FLOOR-5  %s\n FLOOR-18 %s", phase, from, to, strings.Join(a, "\n          "), strings.Join(b, "\n          "))
		} else {
			t.Logf("SPLIT-EQUAL %s [%s, %s]: %d family rows, FLOOR-13902-18 (split sets merged, run ranges MIN-merged; parked %v) = FLOOR-13902-5 stmt1-4", phase, from, to, len(a), parked)
		}
	}
	rArm := f19Ranges([]string{f17RC[7], f17RC[11]})
	for _, w := range [][2]string{{f3RunDay1, f3RunDayN}, {"2020-01-01", f3RunDayN}, {"2026-04-17", "2026-04-19"}} {
		name := map[string]string{f3RunDay1: "PASS", "2020-01-01": "QF1", "2026-04-17": "ZERO"}[w[0]]
		equal("P-"+name, w[0], w[1], nil, true)
		equal("R-"+name, w[0], w[1], rArm, false)
	}
	run.checkLog("")
}

// TestFloor13902v19CoverRanges: the call-S probes (f18Probes: every C_h and its neighbours, the zero / max UUID, depth-2..4 constants,
// 200 random) in test_suite_results; the run-range atoms of a depth-3 tiling (cuts at the opening constants of 3 depth-3 cells): every row
// in exactly one range; the sum of the ranges = the org rows; the same after a second plant.
func TestFloor13902v19CoverRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	conn := f3Schema(t, ctx, map[string]bool{"test_suite_results": true})
	cuts := []string{f18Lower([]uint64{2, 9, 3}).uuid(), f18Lower([]uint64{2, 9, 4}).uuid(), f18Lower([]uint64{9, 8, 8}).uuid()}
	atoms := f19Ranges(cuts)
	var preds []string
	for _, label := range f19Run {
		preds = append(preds, "toUInt8("+atoms[label]+")")
	}
	for _, salt := range []int{1, 2} {
		lit := "['" + strings.Join(f18Probes(salt), "', '") + "']"
		f3Exec(t, ctx, conn, fmt.Sprintf("INSERT INTO test_suite_results (org_id, repo_id, run_id, suite_id, last_synced) SELECT '%s', toUUID(r), 'r', 's', toDateTime64('2026-01-01 00:00:00', 3, 'UTC') FROM (SELECT arrayJoin(%s) AS r)", fOrg, lit))
		var n, notOne, sum uint64
		q := "SELECT count(), countIf(arraySum([" + strings.Join(preds, ", ") + "]) != 1), sum(arraySum([" + strings.Join(preds, ", ") + "])) FROM test_suite_results WHERE startsWith(org_id, 'f0f0f0f0')"
		if err := conn.QueryRow(ctx, q).Scan(&n, &notOne, &sum); err != nil {
			t.Fatalf("COVER: %v", err)
		}
		if n == 0 || notOne != 0 || sum != n {
			t.Errorf("COVER plant %d: %d rows, %d not in exactly 1 range, ranges sum %d (want > 0, 0, = rows)", salt, n, notOne, sum)
		} else {
			t.Logf("COVER plant %d: %d rows, each in exactly 1 of %d ranges (4 non-empty + 4 empty slots)", salt, n, len(f19Run))
		}
	}
}

// TestFloor13902v19SkewHeavyRepo (PLAN-13902-38-15 s5): one repo holds 80 % of the org's test_suite_results rows, two light repos the rest,
// each repo in its own run range (cuts at C_5 and C_9). PASS: every range statement runs with the real gate (QueryFinish, peak <=
// (Kc x U / 100 + B) / 1.25 at the paper Kc 102, read <= cap). FIRE: the heavy range with its Kc swapped so that Kc x U / 100 + B >= 1 GiB:
// code 395 STOP-MEM-GATE before the scan. MERGE: the MIN merge of the 3 range statements = the one-statement (atom '1') family rows.
func TestFloor13902v19SkewHeavyRepo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	f3Pin(t, "FLOOR-13902-18", f19Form, f19FormSHA256)
	conn := f3Schema(t, ctx, f18Tables())
	run := &f6Run{t: t, ctx: ctx, conn: conn}
	heavy := f18Plus(f18Lower([]uint64{2}), 1, 1)
	light := []string{f18Plus(f18Lower([]uint64{6}), 1, 1), f18Plus(f18Lower([]uint64{12}), 1, 1)}
	runID := map[string]string{"run_id": "toString(rand(19) % 40000)", "suite_id": "concat('s', toString(rand(11) % 50))"}
	f6Scale(t, ctx, conn, "test_suite_results", 240000, 3, 6700, []string{heavy}, runID, "")
	f6Scale(t, ctx, conn, "test_suite_results", 60000, 3, 6710, light, runID, "")
	f6Scale(t, ctx, conn, "testops_test_metrics_daily", 3000, 2, 6720, append([]string{heavy}, light...), nil, "")
	ranges := f19Ranges([]string{f17RC[4], f17RC[8]})
	var merged []string
	for i, label := range []string{"stmt5", "stmt8", "stmt9"} {
		text := f19Stmt(t, label, ranges, 102, 178, 100, "2020-01-01", f3RunDayN)
		p := f19Measure(t, ctx, conn, run, "SKEW-"+label, text, 102)
		bound := (102*p.u/100 + 402653184) * 4 / 5
		t.Logf("SKEW range %d (%s): U %d peak %d (bound %d) read %d cap %d k0 %v", i, label, p.u, p.peak, bound, p.read, p.capRows, p.k0)
		if p.k0 || p.peak > bound || p.read > p.capRows {
			t.Errorf("SKEW PASS %s: k0 %v peak %d bound %d read %d cap %d (want false, <= bound, <= cap)", label, p.k0, p.peak, bound, p.read, p.capRows)
		}
		got, err := run.query("SKEW-ROWS-"+label, "v19-"+label, text, 0, nil)
		if err != nil {
			t.Fatalf("SKEW rows %s: %v", label, err)
		}
		merged = append(merged, f6Family(got)...)
		if i == 0 {
			big := (1073741824-402653184)*100/p.u + 1
			_, q, _, ferr := f18One(t, ctx, conn, run, "SKEW-FIRE", f19Stmt(t, label, ranges, big, 178, 100, "2020-01-01", f3RunDayN), 16)
			if !f19Fired(ferr, q, "STOP-MEM-GATE") {
				t.Errorf("SKEW FIRE %s at Kc %d: err %v query_log %v, want code 395 STOP-MEM-GATE before start", label, big, ferr, q.types)
			} else {
				t.Logf("SKEW FIRE %s at Kc %d (U %d): code 395 STOP-MEM-GATE, ExceptionBeforeStart", label, big, p.u)
			}
		}
	}
	whole, err := run.query("SKEW-WHOLE", "v19-stmt5", f19Stmt(t, "stmt5", map[string]string{"stmt5": "1"}, 102, 178, 100, "2020-01-01", f3RunDayN), 0, nil)
	if err != nil {
		t.Fatalf("SKEW whole: %v", err)
	}
	a, b := f6Merge(f6Family(whole)), f6Merge(merged)
	if strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Errorf("SKEW MERGE: one statement:\n %s\n the 3 ranges MIN-merged:\n %s", strings.Join(a, "\n "), strings.Join(b, "\n "))
	} else {
		t.Logf("SKEW MERGE: the 3 ranges MIN-merged = the one statement: %d family rows", len(a))
	}
}
