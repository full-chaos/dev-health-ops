#!/usr/bin/env bash
# Throwaway (never merged): executes FORM-GRANT-59-3.pg.sql and FORM-SHDEP-59-3.pg.sql (byte copies of the lane files, no literal swap) on a
# PostgreSQL whose auth-schema and public.sync_run_cancel_requests grants are made by THIS commit's own code at the
# pin c8aab7c66b31 (checked below: the tree differs from the pin only in this cell's files). No GRANT is hand-written
# for the good path: the real binaries (cmd/auth-migrate, cmd/dho) run the prod hook chain in hook-weight order, with
# the role env of the prod render of the pin:
#   pre  role logins: `dho migrate roles` (+ CREATE ROLE for the auth runtime login and the 2 NOLOGIN writer roles,
#        the documented privileged pre-step; role creation only, no table privilege)
#   w0   auth-migrate              (auth schema 0001..head + grants; session readers devhealth_api,devhealth_query_api,
#                                   workload reader devhealth_api, platform roles owned)
#   w0   dho migrate postgres upgrade (baseline head.json + chain to 0169 = public.sync_run_cancel_requests)
#   w1   auth-migrate grants       (the auth-grants Job: no session reader env)
#   w5   dho migrate roles         (the provision-roles Job)
#   w10  dho migrate river --apply-and-check (api role posture = APIPostureFor; query-api session read)
# Then the FORM runs UNCHANGED with psql -X -q -A -F"|" -v ON_ERROR_STOP=1 on the good DB, on a pre-river copy, and on
# 5 mutant copies. Every log line carries the cell name. The job ends red when any check fails.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CELL=formgrant59
PIN=c8aab7c66b31e4df9a07c0b6b18f842681c8de65
FORM_SHA12=1e7cea5cb2b3
FORM="$here/FORM-GRANT-59-3.pg.sql"
SHDEP_SHA12=22a5d71f758a
SHDEP="$here/FORM-SHDEP-59-3.pg.sql"
work=$(mktemp -d)
bin="$work/bin"
status=0
say() { echo "[$CELL] $*"; }
fail() { echo "[$CELL] FAIL: $*"; status=1; }
die() { echo "[$CELL] FAIL: $*"; echo "[$CELL] RESULT FAIL"; exit 1; }

# --- 0. inputs: the FORM bytes and the code under test
[ "$(sha256sum "$FORM" | cut -c1-12)" = "$FORM_SHA12" ] || die "FORM sha12 is not $FORM_SHA12"
say "FORM-GRANT-59-3.pg.sql sha256 $(sha256sum "$FORM" | cut -c1-64)"
[ "$(sha256sum "$SHDEP" | cut -c1-12)" = "$SHDEP_SHA12" ] || die "FORM-SHDEP sha12 is not $SHDEP_SHA12"
say "FORM-SHDEP-59-3.pg.sql sha256 $(sha256sum "$SHDEP" | cut -c1-64)"
git -C "$root" fetch -q --no-tags --depth=1 origin "$PIN"
changed=$(git -C "$root" diff --name-only "$PIN" HEAD)
say "HEAD $(git -C "$root" rev-parse HEAD); files that differ from the pin:"
printf '%s\n' "$changed" | sed "s/^/[$CELL] diff-vs-pin /"
while IFS= read -r path; do
  case "$path" in
    .github/workflows/formgrant59-sqlcheck.yml | ci/formgrant59-sqlcheck/*) ;;
    *) die "the tree differs from the pin outside the cell: $path (the binaries would not be the pin's code)" ;;
  esac
done <<< "$changed"

# --- 1. the pin's binaries, built as the image builds them (docker/go-worker.Dockerfile: CGO off, -trimpath)
mkdir -p "$bin"
for command in auth-migrate dho; do
  (cd "$root" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$bin/$command" "./cmd/$command")
  say "built cmd/$command"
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

# hook <label> <env...> -- <command...>: runs one step with ONLY the given env (env -i), from the repo root.
hook() {
  local label=$1; shift
  local -a vars=()
  while [ "$1" != "--" ]; do vars+=("$1"); shift; done
  shift
  local rc=0
  (cd "$root" && env -i PATH="$PATH" HOME="$HOME" "${vars[@]}" "$@") > "$work/hook-$label.log" 2>&1 || rc=$?
  sed "s/^/[$CELL hook $label] /" "$work/hook-$label.log"
  echo "[$CELL hook $label] rc=$rc"
  if [ "$rc" != 0 ]; then
    # The server's own ERROR / STATEMENT lines name the failing SQL (a migrate stage error prints no cause).
    docker logs pg 2>&1 | grep -E 'ERROR|STATEMENT|DETAIL|HINT' | tail -n 40 | sed "s/^/[$CELL hook $label pglog] /" || true
    die "hook $label exited $rc: the grants under test were not applied by the code"
  fi
}

# Role env of the prod render of the pin (role names are code names; the passwords are synthetic CI values).
ROLES_ENV=(MIGRATION_DATABASE_URI="$DSN"
  RIVER_DOMAIN_DATABASE_ROLE=devhealth_domain RIVER_DOMAIN_DATABASE_PASSWORD=ci-domain
  RIVER_QUEUE_DATABASE_ROLE=devhealth_queue RIVER_QUEUE_DATABASE_PASSWORD=ci-queue
  RIVER_COORDINATOR_DATABASE_ROLE=devhealth_coordinator RIVER_COORDINATOR_DATABASE_PASSWORD=ci-coordinator
  OPS_MIGRATOR_DATABASE_ROLE=devhealth_migrator OPS_MIGRATOR_DATABASE_PASSWORD=ci-migrator
  RIVER_DATABASE_SCHEMA=river)
AUTH_COMMON_ENV=(AUTH_MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth AUTH_RUNTIME_DATABASE_ROLE=devhealth_auth
  AUTH_USERS_OWNED=true AUTH_PLATFORM_ROLES_OWNED=true AUTH_SSO_PROVIDERS_OWNED=true
  AUTH_PROJECTION_READER_ROLES=devhealth_domain
  AUTH_PUSH_LIFECYCLE_WRITER_ROLE=devhealth_auth_push_writer AUTH_PUSH_LIFECYCLE_CALLER_ROLES=devhealth_api,devhealth_domain
  AUTH_REPO_IDENTITY_WRITER_ROLE=devhealth_auth_repo_identity_writer AUTH_REPO_IDENTITY_CALLER_ROLES=devhealth_domain)

# run <label> <db> [file]: the FORM, unchanged, with the FORM's psql flags. Out -> $work/<label>.out / .err / .rc
# The pm PG venue's in-container sh -c text, byte for byte (pm README :693): the FORM on stdin, the server container's
# own psql, the container's superuser login and password ($POSTGRES_USER / $POSTGRES_PASSWORD, expanded inside it),
# database devhealth, TCP to 127.0.0.1.
VENUE_PSQL='PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d devhealth -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -'
say "FORM venue command: $VENUE_PSQL"
# rename_db <old> <new>: retried, because a just-closed session can still hold the database for a moment.
rename_db() {
  local i
  for i in $(seq 1 40); do
    if docker exec pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d postgres -c "ALTER DATABASE $1 RENAME TO $2" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  die "could not rename database $1 to $2"
}
# run <label> <db> [file]: the FORM, unchanged, with the venue command. A case on another database is swapped in under
# the name devhealth for the run (devhealth -> fg_base, <db> -> devhealth), then swapped back.
run() {
  local label=$1 db=$2 file=${3:-$FORM} rc=0
  if [ "$db" != devhealth ]; then rename_db devhealth fg_base; rename_db "$db" devhealth; fi
  docker exec -i pg sh -c "$VENUE_PSQL" < "$file" > "$work/$label.out" 2> "$work/$label.err" || rc=$?
  if [ "$db" != devhealth ]; then rename_db devhealth "$db"; rename_db fg_base devhealth; fi
  echo "$rc" > "$work/$label.rc"
  sed "s/^/[$CELL $label out] /" "$work/$label.out"
  sed "s/^/[$CELL $label err] /" "$work/$label.err"
  echo "[$CELL $label] rc=$rc"
}
count() { grep -c -E "$1" "$2" || true; }
# The FORMs print booleans as bool::text = true/false (not psql's t/f): the matchers follow the real printed text.
CANCEL_WANT='CANCEL|devhealth_api|select=true|insert=true|update=false|delete=false|truncate=false|references=false|trigger=false'
FOOTERS_WANT='(1 row),(33 rows),(2 rows),(0 rows),(1 row)'
# check_full <label> <want COL |false line or -> <want EXTRA line or -> <want CANCEL line or -INFO>
check_full() {
  local label=$1 wantf=$2 wantx=$3 wantc=$4 f="$work/$1.out" e="$work/$1.err" ok=1 footers
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  [ "$(count '^line$' "$f")" = 5 ] || { fail "$label: $(count '^line$' "$f") result headers, want 5 (each statement once)"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  local fw=$FOOTERS_WANT; [ "$wantx" = - ] || fw='(1 row),(33 rows),(2 rows),(1 row),(1 row)'   # one planted EXTRA row = the EXTRA footer (1 row)
  [ "$footers" = "$fw" ] || { fail "$label: footers '$footers', want '$fw'"; ok=0; }
  [ "$(count '^G0\|' "$f")" = 1 ] && [ "$(count '^G0\|0$' "$f")" = 1 ] || { fail "$label: no exact G0|0 line"; ok=0; }
  [ "$(count '^COL\|' "$f")" = 33 ] || { fail "$label: $(count '^COL\|' "$f") COL rows, want 33"; ok=0; }
  if [ "$wantf" = - ]; then
    [ "$(count '^COL\|[^|]+\|[^|]+\|[^|]+\|true$' "$f")" = 33 ] || { fail "$label: not every COL row ends |true"; ok=0; }
  else
    [ "$(count '^COL\|[^|]+\|[^|]+\|[^|]+\|true$' "$f")" = 32 ] || { fail "$label: want 32 COL rows |true"; ok=0; }
    [ "$(count '^COL\|.*\|false$' "$f")" = 1 ] && grep -qxF "$wantf" "$f" || { fail "$label: the one |false row is not '$wantf'"; ok=0; }
  fi
  [ "$(count '^USAGE\|' "$f")" = 2 ] && grep -qxF 'USAGE|devhealth_api|auth|true' "$f" && grep -qxF 'USAGE|devhealth_query_api|auth|true' "$f" \
    || { fail "$label: USAGE rows are not the 2 |true rows"; ok=0; }
  if [ "$wantx" = - ]; then
    [ "$(count '^EXTRA\|' "$f")" = 0 ] || { fail "$label: $(count '^EXTRA\|' "$f") EXTRA rows, want 0"; ok=0; }
  else
    [ "$(count '^EXTRA\|' "$f")" = 1 ] && grep -qxF "$wantx" "$f" || { fail "$label: want exactly the EXTRA row '$wantx'"; ok=0; }
  fi
  [ "$(count '^CANCEL\|' "$f")" = 1 ] || { fail "$label: $(count '^CANCEL\|' "$f") CANCEL rows, want 1"; ok=0; }
  if [ "$wantc" = -INFO ]; then
    say "$label: INFO CANCEL line: $(grep '^CANCEL|' "$f" || true)"
  else
    grep -qxF "$wantc" "$f" || { fail "$label: CANCEL line is not '$wantc'"; ok=0; }
  fi
  [ "$ok" = 1 ] && say "PASS $label"
  return 0
}
# check_stop <label> <stderr prefix that must appear>: the gate aborted the run before any result line.
check_stop() {
  local label=$1 want=$2 f="$work/$1.out" e="$work/$1.err" ok=1
  [ "$(cat "$work/$label.rc")" != 0 ] || { fail "$label: psql rc 0, want the ON_ERROR_STOP abort"; ok=0; }
  grep -qF "invalid input syntax for type integer: \"$want" "$e" || { fail "$label: stderr lacks the cast abort of '$want'"; ok=0; }
  [ "$(count '^(G0|COL|USAGE|EXTRA|CANCEL)\|' "$f")" = 0 ] || { fail "$label: a result line printed before the abort"; ok=0; }
  [ "$ok" = 1 ] && say "PASS $label: $(grep -oE 'STOP-G[^"]*' "$e" | head -n 1)"
  return 0
}
acl_digest() {
  psql_adm "$1" -Atc "SELECT md5(coalesce((SELECT string_agg(format('%s.%s=%s', n.nspname, c.relname, c.relacl), ',' ORDER BY n.nspname, c.relname)
      FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN ('auth', 'public')), '')
    || coalesce((SELECT string_agg(format('%s.%s.%s=%s', n.nspname, c.relname, a.attname, a.attacl), ',' ORDER BY n.nspname, c.relname, a.attname)
      FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname IN ('auth', 'public') AND a.attacl IS NOT NULL), '')
    || coalesce((SELECT string_agg(format('%s=%s', nspname, nspacl), ',' ORDER BY nspname) FROM pg_catalog.pg_namespace WHERE nspname IN ('auth', 'public')), ''))"
}

MIGRATE_ENV=(MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1
  RIVER_DATABASE_SCHEMA=river AUTH_PROXY_SESSIONS=true AUTH_PLATFORM_ROLES_OWNED=true OPERATIONAL_ORDERING_CONTRACT=2)
RIVER_ENV=(MIGRATION_DATABASE_URI="$DSN" RIVER_DATABASE_SCHEMA=river RIVER_DOMAIN_DATABASE_ROLE=devhealth_domain
  RIVER_QUEUE_DATABASE_ROLE=devhealth_queue RIVER_COORDINATOR_DATABASE_ROLE=devhealth_coordinator
  QUERY_API_DATABASE_ROLE=devhealth_query_api AUTH_DATABASE_SCHEMA=auth AUTH_PROXY_SESSIONS=true AUTH_PLATFORM_ROLES_OWNED=true)
KEDA_ENV=(RIVER_KEDA_READONLY_DATABASE_ROLE=devhealth_keda_readonly RIVER_KEDA_READONLY_PASSWORD=ci-keda)
alembic_line() { psql_adm devhealth -Atc "SELECT 'alembic_version ' || string_agg(version_num, ',' ORDER BY version_num) FROM public.alembic_version" | sed "s/^/[$CELL $1] /" || true; }

# --- 3. the hook chain
# pre: the logins exist before the first hook (auth-migrate refuses a reader role that does not exist).
hook pre-roles "${ROLES_ENV[@]}" API_DATABASE_ROLE=devhealth_api API_DATABASE_PASSWORD=ci-api \
  QUERY_API_DATABASE_ROLE=devhealth_query_api QUERY_API_DATABASE_PASSWORD=ci-query-api -- "$bin/dho" migrate roles
psql_adm devhealth -c "CREATE ROLE devhealth_auth LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'ci-auth'" \
  -c 'CREATE ROLE devhealth_auth_push_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS' \
  -c 'CREATE ROLE devhealth_auth_repo_identity_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
say "pre: CREATE ROLE devhealth_auth (LOGIN), devhealth_auth_push_writer, devhealth_auth_repo_identity_writer (NOLOGIN)"
# w0 auth-migrate (the auth-migrate Job env)
hook w0-auth-migrate "${AUTH_COMMON_ENV[@]}" AUTH_SESSION_READER_ROLES=devhealth_api,devhealth_query_api \
  AUTH_WORKLOAD_READER_ROLES=devhealth_api -- "$bin/auth-migrate"
# w0 migrate: the PostgreSQL step of `dho migrate upgrade --river=false` (features seed + ClickHouse are not grants)
hook w0-migrate-postgres "${MIGRATE_ENV[@]}" -- "$bin/dho" migrate postgres upgrade
# w1 auth-grants (the auth-grants Job env: no session or workload reader roles)
hook w1-auth-grants "${AUTH_COMMON_ENV[@]}" -- "$bin/auth-migrate" grants
# w5 provision-roles
hook w5-provision-roles "${ROLES_ENV[@]}" -- "$bin/dho" migrate roles
# pre-river FORM run, on devhealth itself (no second database before w10: the river query-api leg enumerates the
# role's pg_shdepend ACL rows of EVERY database and refuses one it cannot explain, internal/storage/roleacl/roleacl.go
# :327-352 + :451-454 -> internal/storage/river/migrate.go:1007-1009). The auth lines as auth-migrate alone leaves them
# (prod's river login may skip the auth leg, migrate.go resolveAuthLeg :969-979); the CANCEL line is INFO (w10 makes it).
pre_before=$(acl_digest devhealth)
run preriver devhealth
pre_after=$(acl_digest devhealth)
check_full preriver - - -INFO
if [ "$pre_before" = "$pre_after" ]; then say "PASS preriver: read-only (auth/public ACL digest unchanged)"; else fail "preriver: ACL digest changed"; fi
# w10 river-migrate (API_DATABASE_ROLE unset = the default devhealth_api, rivermigrate.go:42/216, as in the prod render)
hook w10-river-migrate "${RIVER_ENV[@]}" -- "$bin/dho" migrate river --apply-and-check
alembic_line after-w10
psql_adm devhealth -Atc "SELECT 'auth_schema_migrations_max ' || max(version) FROM auth.schema_migrations" | sed "s/^/[$CELL] /" || true

# --- 3b. FORM-SHDEP-59-3 (PRECOND -3 P0i): River-leg roles' ACL rows in databases other than the app DB.
# Runs while devhealth is the only database with grants (before any copy). The KEDA login is provisioned first, by a
# second provision-roles pass with the prod render's KEDA env (the River schema exists now; on a fresh install the w5
# pass cannot make it), so all 6 roles exist as in prod.
hook w5b-provision-roles-keda "${ROLES_ENV[@]}" "${KEDA_ENV[@]}" -- "$bin/dho" migrate roles
# check_shdep <label> <devhealth_query_api count> <total>: every statement ran; the other 5 roles |true|0
# (the exists column is EXISTS (...)::text, so it prints true/false).
check_shdep() {
  local label=$1 q=$2 total=$3 f="$work/$1.out" e="$work/$1.err" ok=1 footers line
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  [ "$(count '^line$' "$f")" = 3 ] || { fail "$label: want 3 result headers"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  [ "$footers" = '(1 row),(6 rows),(1 row)' ] || { fail "$label: footers '$footers'"; ok=0; }
  [ "$(count '^SHDEP\|' "$f")" = 6 ] || { fail "$label: want 6 SHDEP rows"; ok=0; }
  for line in 'G0|0' "SHDEP|devhealth_query_api|true|$q" 'SHDEP|devhealth_domain|true|0' 'SHDEP|devhealth_queue|true|0' \
      'SHDEP|devhealth_coordinator|true|0' 'SHDEP|devhealth_keda_readonly|true|0' 'SHDEP|devhealth_migrator|true|0' "SHDEP-OTHERDB-TOTAL|$total"; do
    grep -qxF "$line" "$f" || { fail "$label: missing exact line '$line'"; ok=0; }
  done
  [ "$ok" = 1 ] && say "PASS $label"
  return 0
}
# PRE-ROLL shape (P0i runs on prod BEFORE the roll, so public.sync_run_cancel_requests, revision 0169, is absent).
# The real dho cannot stop the chain at 0167: the chain is embedded (internal/pgmigrate/pgmigrate.go:84 go:embed sql,
# no target flag), and its own downgrade refuses 0168 -> 0167 (internal/pgmigrate/sql/down/0168_*.sql RAISE: forward
# only). So the pre-roll shape is the real `dho migrate postgres downgrade 0168` (sql/down/0169_*.sql: DROP TABLE
# public.sync_run_cancel_requests + alembic_version 0168). For this FORM it is the pre-roll shape: the 3 markers
# (auth.sessions, river.river_job, public.sync_runs, baseline head.json), the 6 roles, no other database; the only
# 0168 difference (public.internal_service_credentials dropped) is no marker and no ACL row the FORM reads.
hook preroll-downgrade-0168 "${MIGRATE_ENV[@]}" -- "$bin/dho" migrate postgres downgrade 0168
alembic_line preroll
[ "$(psql_adm devhealth -Atc "SELECT (to_regclass('public.sync_run_cancel_requests') IS NULL)::text || '|' || (to_regclass('public.sync_runs') IS NOT NULL)::text")" = 'true|true' ] \
  || fail "preroll: want the 0169 table absent and public.sync_runs present"
run shdep-preroll devhealth "$SHDEP"
check_shdep shdep-preroll 0 0
# THE ROLL: the same hook chain again on the pre-roll DB, prod hook order (provision-roles with the prod KEDA env).
hook roll-w0-auth-migrate "${AUTH_COMMON_ENV[@]}" AUTH_SESSION_READER_ROLES=devhealth_api,devhealth_query_api \
  AUTH_WORKLOAD_READER_ROLES=devhealth_api -- "$bin/auth-migrate"
hook roll-w0-migrate-postgres "${MIGRATE_ENV[@]}" -- "$bin/dho" migrate postgres upgrade
hook roll-w1-auth-grants "${AUTH_COMMON_ENV[@]}" -- "$bin/auth-migrate" grants
hook roll-w5-provision-roles "${ROLES_ENV[@]}" "${KEDA_ENV[@]}" -- "$bin/dho" migrate roles
hook roll-w10-river-migrate "${RIVER_ENV[@]}" -- "$bin/dho" migrate river --apply-and-check
alembic_line after-roll
# POST-ROLL: good, planted (other-DB row), wrong DB.
run shdep-good devhealth "$SHDEP"
check_shdep shdep-good 0 0
# planted: a 2nd database; 1 table grant to devhealth_query_api there (dbid = that db: counted, the River leg's
# self-check cannot explain it) + 1 CONNECT on that database to devhealth_domain (dbid 0, a shared object: explained by
# roleacl's database branch, NOT counted). WANT query_api 1, the others 0, total 1.
psql_adm postgres -c 'CREATE DATABASE fg_shdep'
psql_adm fg_shdep -c 'CREATE TABLE public.planted (id int)' -c 'GRANT SELECT ON public.planted TO devhealth_query_api' \
  -c 'GRANT CONNECT ON DATABASE fg_shdep TO devhealth_domain'
run shdep-planted devhealth "$SHDEP"
check_shdep shdep-planted 1 1
# gate: not the app DB -> the STOP abort.
run shdep-wrongdb fg_shdep "$SHDEP"
check_stop shdep-wrongdb 'STOP-G stmt0 app_db_markers=0 query_api_role=1 acl_rows='
psql_adm postgres -c 'DROP DATABASE fg_shdep'

# --- 4. mutant copies (made after w10, before the good run; each one changes ONE thing)
for db in fg_m1 fg_m2 fg_m3 fg_m4 fg_m5; do psql_adm postgres -c "CREATE DATABASE $db TEMPLATE devhealth"; done
psql_adm fg_m1 -c 'REVOKE SELECT (web_session_id) ON auth.sessions FROM devhealth_query_api'
psql_adm fg_m2 -c 'GRANT SELECT (expires_at) ON auth.sessions TO devhealth_api'
psql_adm fg_m3 -c 'DROP TABLE public.sync_run_cancel_requests'
psql_adm fg_m5 -c 'REVOKE INSERT ON public.sync_run_cancel_requests FROM devhealth_api'


# --- 5. good path (the code's grants) + read-only proof
before=$(acl_digest devhealth)
run good devhealth
after=$(acl_digest devhealth)
check_full good - - "$CANCEL_WANT"
if [ "$before" = "$after" ]; then say "PASS good: read-only (auth/public ACL digest $after unchanged)"; else fail "good: ACL digest changed $before -> $after"; fi

# --- 6. mutants
run m1-revoke-col fg_m1
check_full m1-revoke-col 'COL|devhealth_query_api|sessions|web_session_id|false' - "$CANCEL_WANT"
run m2-extra-col fg_m2
check_full m2-extra-col - 'EXTRA|devhealth_api|sessions|expires_at' "$CANCEL_WANT"
run m3-drop-cancel fg_m3
check_stop m3-drop-cancel 'STOP-G roles=2 auth_tables=5 cancel_table=0 auth_columns='
# m3b: the stmt4 gate on its own (stmt4 text cut from the same FORM bytes, in the FORM's own transaction form).
{ echo 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;'; awk '/^-- stmt4 CANCEL/{p=1} /^ROLLBACK;$/{p=0} p' "$FORM"; echo 'ROLLBACK;'; } > "$work/stmt4.sql"
grep -q "^SELECT 'CANCEL|devhealth_api|select=" "$work/stmt4.sql" || fail "m3b: stmt4 cut is empty"
run m3b-drop-cancel-stmt4 fg_m3 "$work/stmt4.sql"
check_stop m3b-drop-cancel-stmt4 'STOP-G stmt4 cancel_table=0'
run m5-revoke-insert fg_m5
check_full m5-revoke-insert - - 'CANCEL|devhealth_api|select=true|insert=false|update=false|delete=false|truncate=false|references=false|trigger=false'
# m4 last: a role is cluster-wide. Rename keeps every grant and removes the name the FORM gates on.
psql_adm fg_m4 -c 'ALTER ROLE devhealth_query_api RENAME TO devhealth_query_api_m4'
run m4-missing-role fg_m4
check_stop m4-missing-role 'STOP-G roles=1 auth_tables=5 cancel_table=1 auth_columns='
psql_adm fg_m4 -c 'ALTER ROLE devhealth_query_api_m4 RENAME TO devhealth_query_api'

docker rm -f pg >/dev/null
if [ "$status" = 0 ]; then say "RESULT PASS (preriver, shdep-preroll, shdep-good, shdep-planted, shdep-wrongdb, good, m1, m2, m3, m3b, m4, m5)"; else say "RESULT FAIL"; fi
exit "$status"
