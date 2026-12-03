#!/usr/bin/env bash
# Throwaway (never merged): STEP 362 post-roll read of pgmigrate 0171. Executes FORM-0171-62-1.pg.sql (a byte copy of the lane
# file, no literal swap) in the pm venue's psql form on one PostgreSQL database, migrated by the REAL dho binaries:
#   shape A = the live pre-roll chain: the dho of P = ff988eb12f6e (STEP 360, chain tail 0170) + the synthetic S0-shape seed;
#   shape B = the roll: the dho of this tree (0fa2c2403c8b, checked below) upgrades A, which applies 0171 (the copy).
# Mutants are copies of B. Every log line carries the cell name. The job ends red when any check fails.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CELL=form0171
PIN_P=ff988eb12f6e2f136f98ddb9e6337614c91b5f82
PIN_N=0fa2c2403c8b13426ff0081af6e04488ccb4369f
FORM_SHA12=d6cbc90f8f74
FORM="$here/FORM-0171-62-1.pg.sql"
work=$(mktemp -d)
status=0
say() { echo "[$CELL] $*"; }
fail() { echo "[$CELL] FAIL: $*"; status=1; }
die() { echo "[$CELL] FAIL: $*"; echo "[$CELL] RESULT FAIL"; exit 1; }

# --- 0. inputs
[ "$(sha256sum "$FORM" | cut -c1-12)" = "$FORM_SHA12" ] || die "FORM-0171-62-1 sha12 is not $FORM_SHA12"
say "FORM-0171-62-1.pg.sql sha256 $(sha256sum "$FORM" | cut -c1-64)"
git -C "$root" fetch -q --no-tags --depth=1 origin "$PIN_N" "$PIN_P"
changed=$(git -C "$root" diff --name-only "$PIN_N" HEAD)
say "HEAD $(git -C "$root" rev-parse HEAD); files that differ from N:"
printf '%s\n' "$changed" | sed "s/^/[$CELL] diff-vs-N /"
while IFS= read -r path; do
  case "$path" in
    .github/workflows/form0171-sqlcheck.yml | ci/form0171-sqlcheck/*) ;;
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
ledger_line() { psql_adm devhealth -Atc "SELECT 'chain_tail ' || max(revision) || ' rows_0171 ' || count(*) FILTER (WHERE revision = '0171') FROM public.dho_chain_applied" | sed "s/^/[$CELL $1] /"; }
control_line() {
  psql_adm devhealth -Atc "SELECT 'orgs ' || (SELECT count(*) FROM public.organizations)
    || ' legacy_rows ' || (SELECT count(*) FROM public.org_feature_overrides o JOIN public.feature_flags f ON f.id = o.feature_id WHERE f.key = 'agent_context_runtime')
    || ' ask_rows ' || (SELECT count(*) FROM public.org_feature_overrides o JOIN public.feature_flags f ON f.id = o.feature_id WHERE f.key = 'ask_dev')" \
    | sed "s/^/[$CELL $1 control] /"
}

# FORM runs: the pm PG venue's in-container sh -c text, byte for byte (pm README :693).
VENUE_PSQL='PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d devhealth -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -'
say "FORM venue command: $VENUE_PSQL"
rename_db() {
  local _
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
# check_ov <label> <the exact OV line>: rc 0, no stderr, footers (1 row),(1 row), result lines = exactly G0|0 + the OV line.
check_ov() {
  local label=$1 ov=$2 f="$work/$1.out" e="$work/$1.err" ok=1 footers
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  [ "$footers" = '(1 row),(1 row)' ] || { fail "$label: footers '$footers'"; ok=0; }
  { grep -vxE 'line|\([0-9]+ rows?\)' "$f" || true; } > "$work/$label.got"
  printf '%s\n%s\n' 'G0|0' "$ov" > "$work/$label.want"
  if ! diff "$work/$label.want" "$work/$label.got" > "$work/$label.diff"; then
    sed "s/^/[$CELL $label want-vs-got] /" "$work/$label.diff"
    fail "$label: the result lines differ from the WANT"; ok=0
  fi
  [ "$ok" = 1 ] && say "PASS $label: $ov"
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
ov() { echo "OV|legacy_rows=$1|legacy_active_enabled_orgs=$2|legacy_active_disabled_orgs=0|legacy_expired_rows=0|ask_rows=$3|copied_orgs=$4|override_orgs_with_ask_dev=$5|override_orgs_without_ask_dev=$6|ask_without_legacy=$7"; }

# --- 3. SHAPE A: P's dho (chain to 0170) + the S0-shape seed
hook P A-migrate-postgres-0170 "$work/bin-P/dho" migrate postgres upgrade
ledger_line shapeA
psql_adm devhealth -f - < "$here/seed.sql"
control_line shapeA
run A-pre-0171 devhealth
check_stop A-pre-0171 'STOP-G stmt0 m0171=0 flags=2'

# --- 4. SHAPE B: the roll, N's dho applies 0171
hook N B-migrate-postgres-0171 "$work/bin-N/dho" migrate postgres upgrade
ledger_line shapeB
control_line shapeB
before=$(psql_adm devhealth -Atc "SELECT md5(string_agg(o::text, ',' ORDER BY o.id)) FROM public.org_feature_overrides o")
run B-post-0171 devhealth
after=$(psql_adm devhealth -Atc "SELECT md5(string_agg(o::text, ',' ORDER BY o.id)) FROM public.org_feature_overrides o")
check_ov B-post-0171 "$(ov 2 2 2 2 2 0 0)"
if [ "$before" = "$after" ]; then say "PASS B-post-0171: read-only (override rows digest unchanged)"; else fail "B-post-0171: override rows changed"; fi

# --- 5. mutants: copies of B, each changes ONE thing
A1='00000000-0000-4000-8000-0000000000a1'; A2='00000000-0000-4000-8000-0000000000a2'; A3='00000000-0000-4000-8000-0000000000a3'
LEG="(SELECT id FROM public.feature_flags WHERE key = 'agent_context_runtime')"; ASK="(SELECT id FROM public.feature_flags WHERE key = 'ask_dev')"
for db in fg_m1 fg_m2 fg_m3 fg_m4 fg_m5; do psql_adm postgres -c "CREATE DATABASE $db TEMPLATE devhealth"; done
psql_adm fg_m1 -c "DELETE FROM public.org_feature_overrides WHERE org_id = '$A2' AND feature_id = $ASK"
psql_adm fg_m2 -c "INSERT INTO public.org_feature_overrides (id, org_id, feature_id, is_enabled, created_at, updated_at)
  VALUES ('00000000-0000-4000-8000-0000000000c9', '$A3', $ASK, true, '2026-11-05 00:00:00+00', '2026-11-05 00:00:00+00')"
psql_adm fg_m3 -c "DELETE FROM public.org_feature_overrides WHERE org_id = '$A1' AND feature_id = $LEG"
psql_adm fg_m4 -c "DELETE FROM public.dho_chain_applied WHERE revision = '0171'"
psql_adm fg_m5 -c "UPDATE public.org_feature_overrides SET reason = 'ci changed' WHERE org_id = '$A1' AND feature_id = $ASK"
run m1-override-org-not-copied fg_m1
check_ov m1-override-org-not-copied "$(ov 2 2 1 1 1 1 0)"
run m2-extra-org-copied fg_m2
check_ov m2-extra-org-copied "$(ov 2 2 3 2 2 0 1)"
run m3-legacy-row-deleted fg_m3
check_ov m3-legacy-row-deleted "$(ov 1 1 2 1 1 0 1)"
run m4-no-0171-ledger-row fg_m4
check_stop m4-no-0171-ledger-row 'STOP-G stmt0 m0171=0 flags=2'
run m5-copy-not-exact fg_m5
check_ov m5-copy-not-exact "$(ov 2 2 2 1 2 0 0)"

docker rm -f pg >/dev/null
if [ "$status" = 0 ]; then say "RESULT PASS (A-pre-0171, B-post-0171, m1, m2, m3, m4, m5)"; else say "RESULT FAIL"; fi
exit "$status"
