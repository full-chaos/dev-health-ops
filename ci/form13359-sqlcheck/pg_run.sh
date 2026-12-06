#!/usr/bin/env bash
# Throwaway (never merged): CHAOS-13359 PR-S grant read-back. Executes FORM-13359-3.pg.sql (a byte copy of the lane file,
# no literal swap: the role names are the chart's public defaults) in the pm venue's psql form on one PostgreSQL database
# that the REAL binaries migrate:
#   shape A = PRE: dho of this tree, then auth-migrate apply + grants of PIN_A (the A2 main merge commit, users-owned constant true);
#   shape B = POST: auth-migrate apply + grants of this tree (PR-S), with NO acknowledgement (a lost grant refuses).
# The Go cell TestTheFixedOwnedGrantSetDigest runs on the same server (scratch database) and gives V = its digest and
# rows (the pinned consts, or the got= values while the pin is a placeholder). WANT: RT line of A and of B = V; API,
# MIG and every GRP line of B = A. Mutants are copies of B. Every log line carries the cell name. Red on any miss.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CELL=form13359
PIN_A=1c4f25f0443009293e813f97ca7108cc7b1afa0a
PIN_S=40518cf1c20838ef6bfeca6ccc17f0a1b2734b06
FORM_SHA12=ebf4143c7c82
FORM="$here/FORM-13359-3.pg.sql"
work=$(mktemp -d)
status=0
say() { echo "[$CELL] $*"; }
fail() { echo "[$CELL] FAIL: $*"; status=1; }
die() { echo "[$CELL] FAIL: $*"; echo "[$CELL] RESULT FAIL"; exit 1; }

# --- 0. inputs
[ "$(sha256sum "$FORM" | cut -c1-12)" = "$FORM_SHA12" ] || die "FORM-13359-3 sha12 is not $FORM_SHA12"
say "FORM-13359-3.pg.sql sha256 $(sha256sum "$FORM" | cut -c1-64)"
git -C "$root" fetch -q --no-tags --depth=1 origin "$PIN_A" "$PIN_S"
changed=$(git -C "$root" diff --name-only "$PIN_S" HEAD)
printf '%s\n' "$changed" | sed "s/^/[$CELL] diff-vs-S /"
while IFS= read -r path; do
  case "$path" in
    "" | .github/workflows/form13359-sqlcheck.yml | ci/form13359-sqlcheck/*) ;;
    *) die "the tree differs from PIN_S outside the cell: $path" ;;
  esac
done <<< "$changed"
srcA="$work/src-A"
git -C "$root" worktree add -q --detach "$srcA" "$PIN_A"
say "A source = worktree at $(git -C "$srcA" rev-parse HEAD); B source = $(git -C "$root" rev-parse HEAD)"

# --- 1. binaries, built as the images build them
mkdir -p "$work/bin-A" "$work/bin-B"
(cd "$root" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$work/bin-B/dho" ./cmd/dho)
(cd "$root" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$work/bin-B/auth-migrate" ./cmd/auth-migrate)
(cd "$srcA" && CGO_ENABLED=0 GOFLAGS=-mod=readonly go build -buildvcs=false -trimpath -o "$work/bin-A/auth-migrate" ./cmd/auth-migrate)
say "built dho (B), auth-migrate (A, B)"

# --- 2. PostgreSQL, the logins (chart default names), the database
: "${PG_IMAGE:?PG_IMAGE is required}"
docker run -d --name pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=ci -p 127.0.0.1:55432:5432 "$PG_IMAGE" >/dev/null
for _ in $(seq 1 90); do
  docker exec pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
  sleep 1
done
docker exec pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 || die "PostgreSQL did not come up"
psql_adm() { local db=$1; shift; docker exec -i pg psql -X -q -v ON_ERROR_STOP=1 -U postgres -d "$db" "$@"; }
say "server_version $(psql_adm postgres -Atc 'SHOW server_version')"
for role in devhealth_auth devhealth_api devhealth_query_api devhealth_domain devhealth_auth_migrator; do
  psql_adm postgres -c "CREATE ROLE $role LOGIN PASSWORD 'ci-only-not-a-credential'"
done
psql_adm postgres -c 'CREATE DATABASE devhealth'
DSN='postgres://postgres:ci@127.0.0.1:55432/devhealth?sslmode=disable'
MIGRATE_ENV=(MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth DEV_HEALTH_ALLOW_CELERY_RIVER_CUTOVER=1 RIVER_DATABASE_SCHEMA=river)
# The switch set the Go cell uses (users owned, platform roles owned, SSO providers owned, organization writes off),
# with the chart's reader lists.
AUTH_ENV=(AUTH_MIGRATION_DATABASE_URI="$DSN" AUTH_DATABASE_SCHEMA=auth AUTH_RUNTIME_DATABASE_ROLE=devhealth_auth
  AUTH_SESSION_READER_ROLES=devhealth_api,devhealth_query_api AUTH_WORKLOAD_READER_ROLES=devhealth_api
  AUTH_PROJECTION_READER_ROLES=devhealth_domain AUTH_USERS_OWNED=true AUTH_PLATFORM_ROLES_OWNED=true AUTH_SSO_PROVIDERS_OWNED=true)

hook() {
  local label=$1 rc=0; shift
  (cd "$root" && env -i PATH="$PATH" HOME="$HOME" "$@") > "$work/hook-$label.log" 2>&1 || rc=$?
  sed "s/^/[$CELL hook $label] /" "$work/hook-$label.log"
  echo "[$CELL hook $label] rc=$rc"
  [ "$rc" = 0 ] || die "hook $label exited $rc"
  if grep -qE 'would narrow|narrowed with operator acknowledgement|narrowing deferred' "$work/hook-$label.log"; then
    fail "hook $label: a narrowing line (the PR-S roll must narrow nothing)"
  fi
}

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
  local label=$1 db=$2 form=${3:-$FORM} rc=0
  if [ "$db" != devhealth ]; then rename_db devhealth fg_base; rename_db "$db" devhealth; fi
  docker exec -i pg sh -c "$VENUE_PSQL" < "$form" > "$work/$label.out" 2> "$work/$label.err" || rc=$?
  if [ "$db" != devhealth ]; then rename_db devhealth "$db"; rename_db fg_base devhealth; fi
  echo "$rc" > "$work/$label.rc"
  sed "s/^/[$CELL $label out] /" "$work/$label.out"
  sed "s/^/[$CELL $label err] /" "$work/$label.err"
  echo "[$CELL $label] rc=$rc"
}
lines() { grep -E '^(G0|RT|API|MIG|GRP)\|' "$work/$1.out" || true; }
# check_ok <label>: rc 0, no stderr, G0|0, one RT, API and MIG line each, at least one GRP line.
check_ok() {
  local label=$1 ok=1
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$work/$label.err" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  [ "$(lines "$label" | grep -cx 'G0|0')" = 1 ] || { fail "$label: no G0|0"; ok=0; }
  for tag in RT API MIG; do [ "$(lines "$label" | grep -c "^$tag|")" = 1 ] || { fail "$label: want one $tag line"; ok=0; }; done
  [ "$(lines "$label" | grep -c '^GRP|')" -gt 0 ] || { fail "$label: no GRP line"; ok=0; }
  [ "$ok" = 1 ] && say "PASS $label (shape)"
  return 0
}
check_stop() {
  local label=$1 want=$2 ok=1
  [ "$(cat "$work/$label.rc")" != 0 ] || { fail "$label: psql rc 0, want the ON_ERROR_STOP abort"; ok=0; }
  grep -qF "invalid input syntax for type integer: \"$want" "$work/$label.err" || { fail "$label: stderr lacks the cast abort '$want'"; ok=0; }
  [ "$(lines "$label" | wc -l)" = 0 ] || { fail "$label: a result line printed before the abort"; ok=0; }
  [ "$ok" = 1 ] && say "PASS $label: $want"
  return 0
}

# --- 3. the Go cell's value V on the same server (its own scratch database and role)
gorc=0
(cd "$root" && DEV_HEALTH_TEST_POSTGRES_DSN='postgres://postgres:ci@127.0.0.1:55432/postgres?sslmode=disable' \
  go test -tags integration -count=1 -run '^TestTheFixedOwnedGrantSetDigest$' -v ./internal/storage/postgres/authschema) \
  > "$work/gocell.log" 2>&1 || gorc=$?
grep -E -- '--- (PASS|FAIL): TestTheFixedOwnedGrantSetDigest|fixed owned grant set' "$work/gocell.log" | sed "s/^/[$CELL gocell] /" || true
if [ "$gorc" = 0 ]; then
  V_DIGEST=$(sed -nE 's/^[[:space:]]*fixedOwnedGrantSetDigest[[:space:]]*=[[:space:]]*"([0-9a-f]{16})".*/\1/p' "$root/internal/storage/postgres/authschema/fixed_grant_set_integration_test.go")
  V_ROWS=$(sed -nE 's/^[[:space:]]*fixedOwnedGrantSetRows[[:space:]]*=[[:space:]]*([0-9]+).*/\1/p' "$root/internal/storage/postgres/authschema/fixed_grant_set_integration_test.go")
  say "Go cell PASS: V = pinned digest $V_DIGEST rows $V_ROWS"
else
  got=$(sed -nE 's/.*the fixed owned grant set: digest ([0-9a-f]{16}) over ([0-9]+) grants, want.*/\1 \2/p' "$work/gocell.log" | head -n 1)
  [ -n "$got" ] || { sed "s/^/[$CELL gocell log] /" "$work/gocell.log" | tail -n 60; die "the Go cell failed without its got= line"; }
  V_DIGEST=${got% *}; V_ROWS=${got#* }
  say "Go cell FAIL (pin placeholder): V = got digest $V_DIGEST rows $V_ROWS"
fi
[ "$V_DIGEST" != 0000000000000000 ] && [ -n "$V_ROWS" ] && [ "$V_ROWS" -gt 0 ] || die "no usable V ($V_DIGEST, $V_ROWS)"
RT_WANT="RT|rows=$V_ROWS|digest=$V_DIGEST"

# --- 4. SHAPE A (PRE): ops chain, then the A2 auth-migrate
hook dho-migrate-postgres env "${MIGRATE_ENV[@]}" "$work/bin-B/dho" migrate postgres upgrade
hook A-apply env "${AUTH_ENV[@]}" "$work/bin-A/auth-migrate"
hook A-grants env "${AUTH_ENV[@]}" "$work/bin-A/auth-migrate" grants
run A-pre devhealth
check_ok A-pre
[ "$(lines A-pre | grep '^RT|')" = "$RT_WANT" ] || fail "A-pre: RT line '$(lines A-pre | grep '^RT|')' != Go '$RT_WANT'"

# --- 5. SHAPE B (POST): the PR-S auth-migrate, no acknowledgement
hook B-apply env "${AUTH_ENV[@]}" "$work/bin-B/auth-migrate"
hook B-grants env "${AUTH_ENV[@]}" "$work/bin-B/auth-migrate" grants
run B-post devhealth
check_ok B-post
[ "$(lines B-post | grep '^RT|')" = "$RT_WANT" ] || fail "B-post: RT line '$(lines B-post | grep '^RT|')' != Go '$RT_WANT'"
if ! diff <(lines A-pre) <(lines B-post) > "$work/A-B.diff"; then
  sed "s/^/[$CELL A-vs-B] /" "$work/A-B.diff"
  fail "the PR-S roll changed a grant line (RT, API, MIG or GRP)"
else
  say "PASS A == B: $(lines B-post | wc -l) lines equal"
fi

# --- 6. mutants: copies of B, each changes ONE thing
for db in fg_k1 fg_k2 fg_k3 fg_k5 fg_k6; do psql_adm postgres -c "CREATE DATABASE $db TEMPLATE devhealth"; done
psql_adm fg_k1 -c 'GRANT TRUNCATE ON TABLE auth.sessions TO devhealth_auth'
psql_adm fg_k2 -c 'CREATE TABLE public."BadName" (id int)' -c 'GRANT SELECT ON TABLE public."BadName" TO devhealth_auth'
psql_adm fg_k5 -c 'GRANT SELECT ON TABLE auth.sessions TO devhealth_auth_migrator WITH GRANT OPTION'
run k1-extra-runtime-grant fg_k1
check_ok k1-extra-runtime-grant
k1rt=$(lines k1-extra-runtime-grant | grep '^RT|' || true)
case "$k1rt" in
  "RT|rows=$((V_ROWS + 1))|digest="*) [ "$k1rt" != "$RT_WANT" ] && say "PASS k1: $k1rt" || fail "k1: RT equals the pin" ;;
  *) fail "k1: RT line '$k1rt', want rows=$((V_ROWS + 1)) and another digest" ;;
esac
run k2-bad-name fg_k2
check_stop k2-bad-name 'STOP-G stmt0 roles=3 badnames=1'
psql_adm postgres -c 'ALTER ROLE devhealth_auth_migrator RENAME TO devhealth_auth_migrator_k3'
run k3-role-missing fg_k3
psql_adm postgres -c 'ALTER ROLE devhealth_auth_migrator_k3 RENAME TO devhealth_auth_migrator'
check_stop k3-role-missing 'STOP-G stmt0 roles=2 badnames=0'
sed 's/268435456/1/g' "$FORM" > "$work/FORM-k4.pg.sql"
cmp -s "$FORM" "$work/FORM-k4.pg.sql" && fail "k4: the sed did not apply"
run k4-cost-gate devhealth "$work/FORM-k4.pg.sql"
check_stop k4-cost-gate 'STOP-COST-GATE stmt0 class='
run k5-migrator-grant fg_k5
check_ok k5-migrator-grant
[ "$(lines k5-migrator-grant | grep '^RT|')" = "$RT_WANT" ] || fail "k5: RT moved on a migrator grant"
[ "$(lines k5-migrator-grant | grep '^MIG|')" != "$(lines B-post | grep '^MIG|')" ] && say "PASS k5: MIG line moved" || fail "k5: MIG line did not move"

# --- 7. FORM-13359-PRE-1: the PRE-roll reader read (both canonical session readers hold the six platform role reads)
PRE="$here/FORM-13359-PRE-1.pg.sql"
[ "$(sha256sum "$PRE" | cut -c1-12)" = 4f539b194feb ] || die "FORM-13359-PRE-1 sha12 is not 4f539b194feb"
say "FORM-13359-PRE-1.pg.sql sha256 $(sha256sum "$PRE" | cut -c1-64)"
pre_lines() { grep -E '^(G0|READER)\|' "$work/$1.out" || true; }
check_pre() {
  local label=$1 want=$2 ok=1
  [ "$(cat "$work/$label.rc")" = 0 ] || { fail "$label: psql rc $(cat "$work/$label.rc")"; ok=0; }
  [ ! -s "$work/$label.err" ] || { fail "$label: psql wrote to stderr"; ok=0; }
  if ! diff <(printf '%s\n' "$want") <(pre_lines "$label") > "$work/$label.diff"; then
    sed "s/^/[$CELL $label want-vs-got] /" "$work/$label.diff"; fail "$label: the READER lines differ from the WANT"; ok=0
  fi
  [ "$ok" = 1 ] && say "PASS $label"
  return 0
}
run pre-B devhealth "$PRE"
check_pre pre-B "$(printf '%s\n' 'G0|0' 'READER|devhealth_api|platform_reads=6/6' 'READER|devhealth_query_api|platform_reads=6/6')"
psql_adm fg_k6 -c 'REVOKE SELECT (kind) ON auth.principals FROM devhealth_query_api'
run k6-pre-revoked-column fg_k6 "$PRE"
check_pre k6-pre-revoked-column "$(printf '%s\n' 'G0|0' 'READER|devhealth_api|platform_reads=6/6' 'READER|devhealth_query_api|platform_reads=5/6')"

docker rm -f pg >/dev/null
if [ "$status" = 0 ]; then say "RESULT PASS (gocell, A-pre, B-post, A==B, k1, k2, k3, k4, k5, pre-B, k6)"; else say "RESULT FAIL"; fi
exit "$status"
