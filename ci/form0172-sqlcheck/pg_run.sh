#!/usr/bin/env bash
# Throwaway (never merged): train44 post-roll read-back of pgmigrate 0172. Executes FORM-0172-64-2.pg.sql (a byte copy of the lane
# file, no literal swap) in the pm venue's psql form on one PostgreSQL database, migrated by the REAL dho binaries:
#   shape A = pre-roll: the dho of P = 148457f1d202 (main before #7308, chain tail 0171);
#   shape B = the roll: the dho of this tree (980d4fb748cc = the #7308 merge, checked below) upgrades A, which applies 0172.
# Mutants are copies of B. Every log line carries the cell name. The job ends red when any check fails.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CELL=form0172
PIN_P=148457f1d20203663cba149c15695bd3e7954042
PIN_N=980d4fb748cc36ad71c4bf7858cdf3391aa0c0f7
FORM_SHA12=4626897d493e
FORM="$here/FORM-0172-64-2.pg.sql"
work=$(mktemp -d)
status=0
say() { echo "[$CELL] $*"; }
fail() { echo "[$CELL] FAIL: $*"; status=1; }
die() { echo "[$CELL] FAIL: $*"; echo "[$CELL] RESULT FAIL"; exit 1; }

# --- 0. inputs
[ "$(sha256sum "$FORM" | cut -c1-12)" = "$FORM_SHA12" ] || die "FORM-0172-64-2 sha12 is not $FORM_SHA12"
say "FORM-0172-64-2.pg.sql sha256 $(sha256sum "$FORM" | cut -c1-64)"
git -C "$root" fetch -q --no-tags --depth=1 origin "$PIN_N" "$PIN_P"
changed=$(git -C "$root" diff --name-only "$PIN_N" HEAD)
say "HEAD $(git -C "$root" rev-parse HEAD); files that differ from N:"
printf '%s\n' "$changed" | sed "s/^/[$CELL] diff-vs-N /"
while IFS= read -r path; do
  case "$path" in
    .github/workflows/form0172-sqlcheck.yml | ci/form0172-sqlcheck/*) ;;
    *) die "the tree differs from N outside the cell: $path" ;;
  esac
done <<< "$changed"
srcP="$work/src-P"
git -C "$root" worktree add -q --detach "$srcP" "$PIN_P"
say "P source = worktree at $(git -C "$srcP" rev-parse HEAD)"

# --- 1. the dho of P and of N, built as the image builds it
for side in P N; do
  src=$root; [ "$side" = P ] && src=$srcP
  mkdir -p "$work/bin-$side"
  (cd "$src" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$work/bin-$side/dho" ./cmd/dho)
  say "built $side cmd/dho"
done

# --- 2. PostgreSQL
: "${PG_IMAGE:?PG_IMAGE is required}"
docker run -d --name pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=ci -p 127.0.0.1:55432:5432 "$PG_IMAGE" >/dev/null
for _ in $(seq 1 90); do
  docker exec pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
  sleep 1
done
docker exec pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 || die "PostgreSQL did not come up"
psql_adm() { local db=$1; shift; docker exec -i pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d "$db" "$@"; }
say "server_version $(psql_adm postgres -Atc 'SHOW server_version')"
say "FORM psql client (the server container's own psql) $(docker exec pg psql --version)"
psql_adm postgres -c 'CREATE DATABASE devhealth'
DSN='postgres://postgres:ci@127.0.0.1:55432/devhealth?sslmode=disable'
MIGRATE_ENV=(MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1 RIVER_DATABASE_SCHEMA=river)

hook() {
  local side=$1 label=$2; shift 2
  local src=$root rc=0
  [ "$side" = P ] && src=$srcP
  (cd "$src" && env -i PATH="$PATH" HOME="$HOME" "${MIGRATE_ENV[@]}" "$@") > "$work/hook-$label.log" 2>&1 || rc=$?
  sed "s/^/[$CELL hook $label] /" "$work/hook-$label.log"
  echo "[$CELL hook $label] rc=$rc"
  if [ "$rc" != 0 ]; then
    docker logs pg 2>&1 | grep -E 'ERROR|STATEMENT|DETAIL|HINT' | tail -n 40 | sed "s/^/[$CELL hook $label pglog] /" || true
    die "hook $label exited $rc"
  fi
}
ledger_line() { psql_adm devhealth -Atc "SELECT 'chain_tail ' || max(revision) || ' rows_0172 ' || count(*) FILTER (WHERE revision = '0172') FROM public.dho_chain_applied" | sed "s/^/[$CELL $1] /"; }

# FORM runs: the pm PG venue's in-container sh -c text, byte for byte (pm README :693).
VENUE_PSQL='PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d devhealth -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -'
say "FORM venue command: $VENUE_PSQL"
rename_db() {
  for _ in $(seq 1 40); do
    if docker exec pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d postgres -c "ALTER DATABASE $1 RENAME TO $2" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  die "could not rename database $1 to $2"
}
run() {
  local label=$1 db=$2 rc=0
  if [ "$db" != devhealth ]; then rename_db devhealth fg_base; rename_db "$db" devhealth; fi
  docker exec -i pg sh -c "$VENUE_PSQL" < "$FORM" > "$work/$label.out" 2> "$work/$label.err" || rc=$?
  if [ "$db" != devhealth ]; then rename_db devhealth "$db"; rename_db fg_base devhealth; fi
  echo "$rc" > "$work/$label.rc"
  sed "s/^/[$CELL $label out] /" "$work/$label.out"
  sed "s/^/[$CELL $label err] /" "$work/$label.err"
  echo "[$CELL $label] rc=$rc"
}
count() { grep -c -E "$1" "$2" || true; }
# check_lines <label> <want file>: rc 0, no stderr, 4 footers (1 row), result lines = the want lines in order.
check_lines() {
  local label=$1 want=$2 f="$work/$1.out" e="$work/$1.err" ok=1 footers
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  [ "$footers" = '(1 row),(1 row),(1 row),(1 row)' ] || { fail "$label: footers '$footers'"; ok=0; }
  { grep -vxE 'line|\([0-9]+ rows?\)' "$f" || true; } > "$work/$label.got"
  # ROWS is INFO in FORM -2 (acp): a want line "ROWS-INFO" accepts any count and prints it; a mutant's want names the count.
  if grep -qx 'ROWS-INFO' "$want"; then
    grep -E '^ROWS\|scheduled_sync_occurrences\|detail_not_null=[0-9]+$' "$work/$label.got" | sed "s/^/[$CELL $label INFO] /" || true
    sed -E 's/^ROWS\|scheduled_sync_occurrences\|detail_not_null=[0-9]+$/ROWS-INFO/' "$work/$label.got" > "$work/$label.got2"
    mv "$work/$label.got2" "$work/$label.got"
  fi
  if ! diff "$want" "$work/$label.got" > "$work/$label.diff"; then
    sed "s/^/[$CELL $label want-vs-got] /" "$work/$label.diff"
    fail "$label: the result lines differ from the WANT"; ok=0
  fi
  [ "$ok" = 1 ] && say "PASS $label"
  return 0
}
check_stop() {
  local label=$1 want=$2 f="$work/$1.out" e="$work/$1.err" ok=1
  [ "$(cat "$work/$label.rc")" != 0 ] || { fail "$label: psql rc 0, want the ON_ERROR_STOP abort"; ok=0; }
  grep -qF "invalid input syntax for type integer: \"$want\"" "$e" || { fail "$label: stderr lacks the cast abort '$want'"; ok=0; }
  [ "$(count '^[A-Z0-9-]+\|' "$f")" = 0 ] || { fail "$label: a result line printed before the abort"; ok=0; }
  [ "$ok" = 1 ] && say "PASS $label: $want"
  return 0
}
COL_WANT='COL|scheduled_sync_occurrences|reconcile_error_detail|present=1|data_type=character varying|character_maximum_length=256|is_nullable=YES|column_default=none'
CHK_WANT='CHK|ck_scheduled_sync_occurrence_reconcile_error_detail|present=1|type=c|validated=true|def=CHECK (((reconcile_error_detail IS NULL) OR (reconcile_error_code IS NOT NULL)))'
printf '%s\n' 'G0|0' "$COL_WANT" "$CHK_WANT" 'ROWS-INFO' > "$work/want-B"

# --- 3. SHAPE A: P's dho (chain to 0171)
hook P A-migrate-postgres-0171 "$work/bin-P/dho" migrate postgres upgrade
ledger_line shapeA
run A-pre-0172 devhealth
check_stop A-pre-0172 'STOP-G stmt0 m0172=0 column=0'

# --- 4. SHAPE B: the roll, N's dho applies 0172
hook N B-migrate-postgres-0172 "$work/bin-N/dho" migrate postgres upgrade
ledger_line shapeB
run B-post-0172 devhealth
check_lines B-post-0172 "$work/want-B"

# --- 5. mutants: copies of B, each changes ONE thing
for db in fg_k1 fg_k2 fg_k3 fg_k4 fg_k5; do psql_adm postgres -c "CREATE DATABASE $db TEMPLATE devhealth"; done
psql_adm fg_k1 -c 'ALTER TABLE public.scheduled_sync_occurrences DROP COLUMN reconcile_error_detail'
psql_adm fg_k2 -c 'ALTER TABLE public.scheduled_sync_occurrences ALTER COLUMN reconcile_error_detail TYPE varchar(255)'
psql_adm fg_k3 -c 'ALTER TABLE public.scheduled_sync_occurrences DROP CONSTRAINT ck_scheduled_sync_occurrence_reconcile_error_detail'
# k4: one quarantined row with a stored detail (synthetic; the FK triggers are off for this one fixture session only).
psql_adm fg_k4 -c 'SET session_replication_role = replica' -c "INSERT INTO public.scheduled_sync_occurrences
  (occurrence_id, identity_version, org_id, sync_config_id, scheduled_job_id, scheduled_for, reconcile_status,
   reconcile_error_code, reconcile_error_at, reconcile_error_detail)
  VALUES ('ci-occ-1', 'ci-v1', 'ci-org', '00000000-0000-4000-8000-0000000000d1', '00000000-0000-4000-8000-0000000000d2',
   '2026-12-01 00:00:00+00', 'quarantined', 'planner_error', '2026-12-01 00:00:00+00', 'ci detail')"
psql_adm fg_k5 -c "DELETE FROM public.dho_chain_applied WHERE revision = '0172'"
run k1-column-missing fg_k1
check_stop k1-column-missing 'STOP-G stmt0 m0172=1 column=0'
sed 's/|character_maximum_length=256|/|character_maximum_length=255|/' "$work/want-B" > "$work/want-k2"
run k2-wrong-length fg_k2
check_lines k2-wrong-length "$work/want-k2"
sed 's/^CHK|.*$/CHK|ck_scheduled_sync_occurrence_reconcile_error_detail|present=0|type=none|validated=none|def=none/' "$work/want-B" > "$work/want-k3"
run k3-check-missing fg_k3
check_lines k3-check-missing "$work/want-k3"
sed 's/^ROWS-INFO$/ROWS|scheduled_sync_occurrences|detail_not_null=1/' "$work/want-B" > "$work/want-k4"
run k4-detail-row fg_k4
check_lines k4-detail-row "$work/want-k4"
run k5-no-0172-ledger-row fg_k5
check_stop k5-no-0172-ledger-row 'STOP-G stmt0 m0172=0 column=1'
for m in k2 k3 k4; do if cmp -s "$work/want-B" "$work/want-$m"; then fail "$m: the mutant WANT equals the good WANT (sed did not apply)"; fi; done

docker rm -f pg >/dev/null
if [ "$status" = 0 ]; then say "RESULT PASS (A-pre-0172, B-post-0172, k1, k2, k3, k4, k5)"; else say "RESULT FAIL"; fi
exit "$status"
