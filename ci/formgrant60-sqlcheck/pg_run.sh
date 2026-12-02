#!/usr/bin/env bash
# Throwaway (never merged): STEP 360 grant read. Executes FORM-GRANT-60-1.pg.sql and FORM-SHDEP-59-3.pg.sql (byte copies of
# the lane files, no literal swap) in the pm venue's psql form on 2 shapes of one PostgreSQL database, both made by the real
# binaries (cmd/auth-migrate, cmd/dho) running the prod hook chain in hook-weight order with the role env of the prod render:
#   shape A = the LIVE pre-roll state: the binaries of L = c8aab7c66b31 (fresh install: chain to 0169, the 359 grants);
#   shape B = the roll: the binaries of N = ff988eb12f6e (this commit's tree; checked below) on top of A (0170, the #7209
#             reduced org grants, AUTH_PROXY_ORG_PROVISIONING + AUTH_USERS_OWNED on, as N's render sets them).
# No GRANT is hand-written for A or B. Mutants are copies of B, made after every hook (no 2nd database during a hook: the
# River query-api leg's roleacl self-check refuses an ACL row in another database). Every log line carries the cell name.
# The job ends red when any check fails.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CELL=formgrant60
PIN_L=c8aab7c66b31e4df9a07c0b6b18f842681c8de65
PIN_N=ff988eb12f6e2f136f98ddb9e6337614c91b5f82
FORM_SHA12=b3fadc08b3b8
FORM="$here/FORM-GRANT-60-1.pg.sql"
SHDEP_SHA12=22a5d71f758a
SHDEP="$here/FORM-SHDEP-59-3.pg.sql"
work=$(mktemp -d)
status=0
say() { echo "[$CELL] $*"; }
fail() { echo "[$CELL] FAIL: $*"; status=1; }
die() { echo "[$CELL] FAIL: $*"; echo "[$CELL] RESULT FAIL"; exit 1; }

# --- 0. inputs: the FORM bytes and the code under test
[ "$(sha256sum "$FORM" | cut -c1-12)" = "$FORM_SHA12" ] || die "FORM-GRANT-60-1 sha12 is not $FORM_SHA12"
say "FORM-GRANT-60-1.pg.sql sha256 $(sha256sum "$FORM" | cut -c1-64)"
[ "$(sha256sum "$SHDEP" | cut -c1-12)" = "$SHDEP_SHA12" ] || die "FORM-SHDEP-59-3 sha12 is not $SHDEP_SHA12"
say "FORM-SHDEP-59-3.pg.sql sha256 $(sha256sum "$SHDEP" | cut -c1-64)"
git -C "$root" fetch -q --no-tags --depth=1 origin "$PIN_N" "$PIN_L"
changed=$(git -C "$root" diff --name-only "$PIN_N" HEAD)
say "HEAD $(git -C "$root" rev-parse HEAD); files that differ from N:"
printf '%s\n' "$changed" | sed "s/^/[$CELL] diff-vs-N /"
while IFS= read -r path; do
  case "$path" in
    .github/workflows/formgrant60-sqlcheck.yml | ci/formgrant60-sqlcheck/*) ;;
    *) die "the tree differs from N outside the cell: $path (the N binaries would not be N's code)" ;;
  esac
done <<< "$changed"
srcL="$work/src-L"
git -C "$root" worktree add -q --detach "$srcL" "$PIN_L"
say "L source = worktree at $(git -C "$srcL" rev-parse HEAD)"

# --- 1. the binaries of L and N, built as the image builds them (docker/go-worker.Dockerfile: CGO off, -trimpath)
for side in L N; do
  src=$root; [ "$side" = L ] && src=$srcL
  mkdir -p "$work/bin-$side"
  for command in auth-migrate dho; do
    (cd "$src" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$work/bin-$side/$command" "./cmd/$command")
    say "built $side cmd/$command"
  done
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

# hook <side L|N> <label> <env...> -- <command...>: one step with ONLY the given env (env -i), from that side's source tree.
hook() {
  local side=$1 label=$2; shift 2
  local -a vars=()
  while [ "$1" != "--" ]; do vars+=("$1"); shift; done
  shift
  local src=$root rc=0
  [ "$side" = L ] && src=$srcL
  (cd "$src" && env -i PATH="$PATH" HOME="$HOME" "${vars[@]}" "$@") > "$work/hook-$label.log" 2>&1 || rc=$?
  sed "s/^/[$CELL hook $label] /" "$work/hook-$label.log"
  echo "[$CELL hook $label] rc=$rc"
  if [ "$rc" != 0 ]; then
    docker logs pg 2>&1 | grep -E 'ERROR|STATEMENT|DETAIL|HINT' | tail -n 40 | sed "s/^/[$CELL hook $label pglog] /" || true
    die "hook $label exited $rc: the grants under test were not applied by the code"
  fi
}
alembic_line() { psql_adm devhealth -Atc "SELECT 'alembic_version ' || string_agg(version_num, ',' ORDER BY version_num) FROM public.alembic_version" | sed "s/^/[$CELL $1] /" || true; }

# Role env of the prod renders (role names are code names; the passwords are synthetic CI values).
# L = the 359 render of c8aab7c6; N = the 360 render (b4d8d28): N adds AUTH_PROXY_ORG_PROVISIONING + AUTH_USERS_OWNED to
# the migrate and river-migrate Jobs (N:_helpers.tpl authTableSwitchEnv). The auth Jobs' env is the same in both.
ROLES_ENV=(MIGRATION_DATABASE_URI="$DSN"
  RIVER_DOMAIN_DATABASE_ROLE=devhealth_domain RIVER_DOMAIN_DATABASE_PASSWORD=ci-domain
  RIVER_QUEUE_DATABASE_ROLE=devhealth_queue RIVER_QUEUE_DATABASE_PASSWORD=ci-queue
  RIVER_COORDINATOR_DATABASE_ROLE=devhealth_coordinator RIVER_COORDINATOR_DATABASE_PASSWORD=ci-coordinator
  OPS_MIGRATOR_DATABASE_ROLE=devhealth_migrator OPS_MIGRATOR_DATABASE_PASSWORD=ci-migrator
  RIVER_DATABASE_SCHEMA=river)
KEDA_ENV=(RIVER_KEDA_READONLY_DATABASE_ROLE=devhealth_keda_readonly RIVER_KEDA_READONLY_PASSWORD=ci-keda)
AUTH_COMMON_ENV=(AUTH_MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth AUTH_RUNTIME_DATABASE_ROLE=devhealth_auth
  AUTH_USERS_OWNED=true AUTH_PLATFORM_ROLES_OWNED=true AUTH_SSO_PROVIDERS_OWNED=true
  AUTH_PROJECTION_READER_ROLES=devhealth_domain
  AUTH_PUSH_LIFECYCLE_WRITER_ROLE=devhealth_auth_push_writer AUTH_PUSH_LIFECYCLE_CALLER_ROLES=devhealth_api,devhealth_domain
  AUTH_REPO_IDENTITY_WRITER_ROLE=devhealth_auth_repo_identity_writer AUTH_REPO_IDENTITY_CALLER_ROLES=devhealth_domain)
AUTH_MIGRATE_ENV=("${AUTH_COMMON_ENV[@]}" AUTH_SESSION_READER_ROLES=devhealth_api,devhealth_query_api AUTH_WORKLOAD_READER_ROLES=devhealth_api)
MIGRATE_ENV_L=(MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1
  RIVER_DATABASE_SCHEMA=river AUTH_PROXY_SESSIONS=true AUTH_PLATFORM_ROLES_OWNED=true OPERATIONAL_ORDERING_CONTRACT=2)
MIGRATE_ENV_N=("${MIGRATE_ENV_L[@]}" AUTH_PROXY_ORG_PROVISIONING=true AUTH_USERS_OWNED=true)
RIVER_ENV_L=(MIGRATION_DATABASE_URI="$DSN" RIVER_DATABASE_SCHEMA=river RIVER_DOMAIN_DATABASE_ROLE=devhealth_domain
  RIVER_QUEUE_DATABASE_ROLE=devhealth_queue RIVER_COORDINATOR_DATABASE_ROLE=devhealth_coordinator
  QUERY_API_DATABASE_ROLE=devhealth_query_api AUTH_DATABASE_SCHEMA=auth AUTH_PROXY_SESSIONS=true AUTH_PLATFORM_ROLES_OWNED=true)
RIVER_ENV_N=("${RIVER_ENV_L[@]}" AUTH_PROXY_ORG_PROVISIONING=true AUTH_USERS_OWNED=true)

# FORM runs: the pm PG venue's in-container sh -c text, byte for byte (pm README :693): the FORM on stdin, the server
# container's own psql, the container's superuser login, database devhealth, TCP to 127.0.0.1.
VENUE_PSQL='PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d devhealth -X -q -A -F"|" -v ON_ERROR_STOP=1 -f -'
say "FORM venue command: $VENUE_PSQL"
rename_db() {
  local i
  for i in $(seq 1 40); do
    if docker exec pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d postgres -c "ALTER DATABASE $1 RENAME TO $2" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  die "could not rename database $1 to $2"
}
# run <label> <db> [file]: a case on another database is swapped in under the name devhealth for the run, then back.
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
# check_set <label> <want file> <footers>: rc 0, no stderr, the footers in order, and the result lines (headers and
# footers out) EQUAL the want lines as a multiset (order-free: the COL order follows the server collation).
check_set() {
  local label=$1 want=$2 fw=$3 f="$work/$1.out" e="$work/$1.err" ok=1 footers
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  [ "$footers" = "$fw" ] || { fail "$label: footers '$footers', want '$fw'"; ok=0; }
  { grep -vxE 'line|\([0-9]+ rows?\)' "$f" || true; } | LC_ALL=C sort > "$work/$label.got"
  LC_ALL=C sort "$want" > "$work/$label.want"
  if ! diff "$work/$label.want" "$work/$label.got" > "$work/$label.diff"; then
    sed "s/^/[$CELL $label want-vs-got] /" "$work/$label.diff"
    fail "$label: the result lines differ from the WANT set"; ok=0
  fi
  [ "$ok" = 1 ] && say "PASS $label ($(wc -l < "$work/$label.want" | tr -d ' ') exact lines)"
  return 0
}
# check_stop <label> <ERE of the STOP text>: the gate aborted the run before any result line.
check_stop() {
  local label=$1 want=$2 f="$work/$1.out" e="$work/$1.err" ok=1
  [ "$(cat "$work/$label.rc")" != 0 ] || { fail "$label: psql rc 0, want the ON_ERROR_STOP abort"; ok=0; }
  grep -qE "invalid input syntax for type integer: \"$want\"" "$e" || { fail "$label: stderr lacks the cast abort /$want/"; ok=0; }
  [ "$(count '^[A-Z0-9-]+\|' "$f")" = 0 ] || { fail "$label: a result line printed before the abort"; ok=0; }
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

# --- WANT sets (the real printed form: bool::text = true/false)
want_col() {
  local role col
  for role in devhealth_api devhealth_query_api; do
    for col in id principal_id revoked_at legacy_token_version created_at web_session_id; do echo "COL|$role|sessions|$col|true"; done
    for col in principal_id password_updated_at; do echo "COL|$role|users|$col|true"; done
    for col in principal_id role_key expires_at; do echo "COL|$role|platform_role_assignments|$col|true"; done
    for col in id kind disabled_at; do echo "COL|$role|principals|$col|true"; done
  done
  for col in principal_id name organization_id audiences disabled_at; do echo "COL|devhealth_api|workloads|$col|true"; done
}
# want_org <memberships S I U D> <org_invites S I U D> <organizations S I U D> <kept-column update> <other-column update>
want_org() {
  local -a m=("$1" "$2" "$3" "$4") i=("$5" "$6" "$7" "$8") o=("$9" "${10}" "${11}" "${12}"); local kept=${13} other=${14} t p k v col
  for t in memberships org_invites organizations; do
    k=0
    for p in SELECT INSERT UPDATE DELETE; do
      case $t in memberships) v=${m[$k]} ;; org_invites) v=${i[$k]} ;; organizations) v=${o[$k]} ;; esac
      echo "TBL|devhealth_api|$t|$p|$v"; k=$((k + 1))
    done
  done
  for col in name description settings tier managed_by is_active onboarding_integration_skipped_at updated_at; do
    echo "ORGCOL|devhealth_api|organizations|$col|update=$kept"
  done
  for col in id slug stripe_customer_id created_at; do echo "ORGCOL|devhealth_api|organizations|$col|update=$other"; done
}
CANCEL_WANT='CANCEL|devhealth_api|select=true|insert=true|update=false|delete=false|truncate=false|references=false|trigger=false'
ORGDEL_WANT='ORGDEL|devhealth_api|select=true|insert=true|update=false|delete=false|truncate=false|references=false|trigger=false'
FOOTERS_B='(1 row),(33 rows),(2 rows),(0 rows),(1 row),(1 row),(12 rows),(12 rows)'
want_b() {
  echo 'G0|0'
  want_col
  echo 'USAGE|devhealth_api|auth|true'
  echo 'USAGE|devhealth_query_api|auth|true'
  echo "$CANCEL_WANT"
  echo "$ORGDEL_WANT"
  want_org true false false false  true false false true  true false false true  true false
}
want_b > "$work/want-B"
# the stop of the FORM on a database without the 0170 table (shape A, mutant n3)
STOP_NO_0170='STOP-G roles=2 auth_tables=5 cancel_table=1 auth_columns=[0-9]+ orgdel_table=0'

check_shdep() {
  local label=$1 f="$work/$1.out" e="$work/$1.err" ok=1 footers line
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$e" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  footers=$(grep -E '^\([0-9]+ rows?\)$' "$f" | paste -sd, -)
  [ "$footers" = '(1 row),(6 rows),(1 row)' ] || { fail "$label: footers '$footers'"; ok=0; }
  [ "$(count '^SHDEP\|' "$f")" = 6 ] || { fail "$label: want 6 SHDEP rows"; ok=0; }
  for line in 'G0|0' 'SHDEP|devhealth_query_api|true|0' 'SHDEP|devhealth_domain|true|0' 'SHDEP|devhealth_queue|true|0' \
      'SHDEP|devhealth_coordinator|true|0' 'SHDEP|devhealth_keda_readonly|true|0' 'SHDEP|devhealth_migrator|true|0' 'SHDEP-OTHERDB-TOTAL|0'; do
    grep -qxF "$line" "$f" || { fail "$label: missing exact line '$line'"; ok=0; }
  done
  [ "$ok" = 1 ] && say "PASS $label"
  return 0
}
# cut <from-marker> <to-marker> <out>: statements cut from the same FORM bytes, in the FORM's own transaction form.
cut_form() {
  { echo 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;'; awk -v a="$1" -v b="$2" 'index($0, a) == 1 {p=1} index($0, b) == 1 {p=0} p' "$FORM"; echo 'ROLLBACK;'; } > "$3"
  grep -q '^SELECT ' "$3" || die "cut $1 is empty"
}

# --- 3. SHAPE A: the LIVE pre-roll state, by L's binaries (fresh install, then the KEDA login as live has it)
BL=$work/bin-L; BN=$work/bin-N
hook L A-pre-roles "${ROLES_ENV[@]}" API_DATABASE_ROLE=devhealth_api API_DATABASE_PASSWORD=ci-api \
  QUERY_API_DATABASE_ROLE=devhealth_query_api QUERY_API_DATABASE_PASSWORD=ci-query-api -- "$BL/dho" migrate roles
psql_adm devhealth -c "CREATE ROLE devhealth_auth LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'ci-auth'" \
  -c 'CREATE ROLE devhealth_auth_push_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS' \
  -c 'CREATE ROLE devhealth_auth_repo_identity_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
hook L A-w0-auth-migrate "${AUTH_MIGRATE_ENV[@]}" -- "$BL/auth-migrate"
hook L A-w0-migrate-postgres "${MIGRATE_ENV_L[@]}" -- "$BL/dho" migrate postgres upgrade
hook L A-w1-auth-grants "${AUTH_COMMON_ENV[@]}" -- "$BL/auth-migrate" grants
hook L A-w5-provision-roles "${ROLES_ENV[@]}" -- "$BL/dho" migrate roles
hook L A-w10-river-migrate "${RIVER_ENV_L[@]}" -- "$BL/dho" migrate river --apply-and-check
hook L A-w5-provision-roles-keda "${ROLES_ENV[@]}" "${KEDA_ENV[@]}" -- "$BL/dho" migrate roles
alembic_line shapeA
# A1: FORM-GRANT-60-1 on the pre-roll state = the stmt0 STOP (no 0170 table): W3 is a post-roll read.
run A-grant60 devhealth
check_stop A-grant60 "$STOP_NO_0170"
# A2: the pre-roll org lines (stmt6 + stmt7 cut from the same bytes): L grants the wide base, all true.
cut_form '-- stmt6 TBL' 'ROLLBACK;' "$work/org-cut.sql"
want_org true true true true  true true true true  true true true true  true true > "$work/want-A-org"
run A-org-cut devhealth "$work/org-cut.sql"
check_set A-org-cut "$work/want-A-org" '(12 rows),(12 rows)'
# A3: FORM-SHDEP-59-3 unchanged = its pre-roll read for 360.
run A-shdep devhealth "$SHDEP"
check_shdep A-shdep

# --- 4. SHAPE B: the roll, by N's binaries on top of A, N's render env
hook N B-w0-auth-migrate "${AUTH_MIGRATE_ENV[@]}" -- "$BN/auth-migrate"
hook N B-w0-migrate-postgres "${MIGRATE_ENV_N[@]}" -- "$BN/dho" migrate postgres upgrade
hook N B-w1-auth-grants "${AUTH_COMMON_ENV[@]}" -- "$BN/auth-migrate" grants
hook N B-w5-provision-roles "${ROLES_ENV[@]}" "${KEDA_ENV[@]}" -- "$BN/dho" migrate roles
hook N B-w10-river-migrate "${RIVER_ENV_N[@]}" -- "$BN/dho" migrate river --apply-and-check
alembic_line shapeB
before=$(acl_digest devhealth)
run B-grant60 devhealth
after=$(acl_digest devhealth)
check_set B-grant60 "$work/want-B" "$FOOTERS_B"
if [ "$before" = "$after" ]; then say "PASS B-grant60: read-only (auth/public ACL digest unchanged)"; else fail "B-grant60: ACL digest changed"; fi
run B-shdep devhealth "$SHDEP"
check_shdep B-shdep

# --- 5. mutants: copies of B, made after every hook; each changes ONE thing
for db in fg_n1 fg_n2 fg_n3 fg_n4; do psql_adm postgres -c "CREATE DATABASE $db TEMPLATE devhealth"; done
psql_adm fg_n1 -c 'GRANT INSERT ON public.memberships TO devhealth_api'
psql_adm fg_n2 -c 'REVOKE INSERT ON public.org_deletion_records FROM devhealth_api'
psql_adm fg_n3 -c 'DROP TABLE public.org_deletion_records'
psql_adm fg_n4 -c 'GRANT UPDATE (slug) ON public.organizations TO devhealth_api'
# n1: a narrowed table privilege still held -> its TBL row shows it
sed 's/^TBL|devhealth_api|memberships|INSERT|false$/TBL|devhealth_api|memberships|INSERT|true/' "$work/want-B" > "$work/want-n1"
run n1-memberships-insert fg_n1
check_set n1-memberships-insert "$work/want-n1" "$FOOTERS_B"
# n2: the 0170 INSERT missing -> insert=false
sed 's/^ORGDEL|devhealth_api|select=true|insert=true|/ORGDEL|devhealth_api|select=true|insert=false|/' "$work/want-B" > "$work/want-n2"
run n2-orgdel-no-insert fg_n2
check_set n2-orgdel-no-insert "$work/want-n2" "$FOOTERS_B"
# n3: the 0170 table missing -> the stmt0 STOP; n3b: stmt5 alone -> its own STOP
run n3-no-0170 fg_n3
check_stop n3-no-0170 "$STOP_NO_0170"
cut_form '-- stmt5 ORGDEL' '-- stmt6 TBL' "$work/stmt5.sql"
run n3b-no-0170-stmt5 fg_n3 "$work/stmt5.sql"
check_stop n3b-no-0170-stmt5 'STOP-G stmt5 orgdel_table=0 api_role=1'
# n4: a column UPDATE outside the 8 kept -> its ORGCOL row shows it
sed 's/^ORGCOL|devhealth_api|organizations|slug|update=false$/ORGCOL|devhealth_api|organizations|slug|update=true/' "$work/want-B" > "$work/want-n4"
run n4-org-slug-update fg_n4
check_set n4-org-slug-update "$work/want-n4" "$FOOTERS_B"
for m in n1 n2 n4; do if cmp -s "$work/want-B" "$work/want-$m"; then fail "$m: the mutant WANT equals the good WANT (sed did not apply)"; fi; done

docker rm -f pg >/dev/null
if [ "$status" = 0 ]; then say "RESULT PASS (A-grant60, A-org-cut, A-shdep, B-grant60, B-shdep, n1, n2, n3, n3b, n4)"; else say "RESULT FAIL"; fi
exit "$status"
