#!/usr/bin/env bash
# Test of the phase helper of scripts/drill-auth-pitr.sh. No docker, no database: the driver binary is a fake. The
# canary below is a test value, not a credential. A phase called with NO extra arguments used to run a bare
# `export`, which prints every exported variable of the invoking shell (API keys included) into the drill log.
set -euo pipefail
cd "$(dirname "$0")"
script="$PWD/drill-auth-pitr.sh"

root="$(mktemp -d)"
trap 'rm -rf "$root"' EXIT
chmod 700 "$root"

fn="$(awk '/^drill\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
[[ -n "$fn" ]] || { echo "drill-auth-pitr_test: the drill() helper was not found" >&2; exit 1; }

cat >"$root/capped.sh" <<'FAKE'
#!/usr/bin/env bash
# args: -t N -- <driver> ...; records what the driver would see
printf 'label=%s phase=%s\n' "${DRILL_LABEL:-}" "${DRILL_PHASE:-}" >>"$FAKE_SEEN"
FAKE
chmod 755 "$root/capped.sh"

run_phase() { # args to drill() after the port and the phase
  (
    set +e
    eval "$fn"
    # shellcheck disable=SC2034 # read by the evaluated drill() helper
    capped="$root/capped.sh"
    # shellcheck disable=SC2034 # read by the evaluated drill() helper
    DRILL_DIR="$root"
    # shellcheck disable=SC2034
    evidence="$root"
    # shellcheck disable=SC2034
    POSTGRES_PASSWORD=not-a-real-password
    # shellcheck disable=SC2030,SC2031 # each subshell sets its own copy on purpose
    export FAKE_SEEN="$root/seen" SECRET_CANARY="canary-value-do-not-print-0123456789"
    drill 55432 "$@" 2>&1
  )
}

fails=0
check() { # name, condition result
  if [[ "$2" == ok ]]; then echo "ok   $1"; else echo "FAIL $1"; fails=$((fails + 1)); fi
}

: >"$root/seen"
out="$(run_phase migrate)"
[[ "$out" != *canary-value-do-not-print* && "$out" != *"declare -x"* && "$out" != *"export "* ]] && r=ok || r=bad
check "a phase with no extra arguments prints no environment" "$r"
grep -q 'phase=migrate' "$root/seen" && r=ok || r=bad
check "the driver still ran with its phase" "$r"

: >"$root/seen"
out="$(run_phase snapshot DRILL_LABEL=A)"
[[ "$out" != *canary-value-do-not-print* && "$out" != *"declare -x"* ]] && r=ok || r=bad
check "a phase with arguments prints no environment" "$r"
grep -q 'label=A phase=snapshot' "$root/seen" && r=ok || r=bad
check "the extra argument reaches the driver" "$r"

# the password driver helper: no environment printed, its phase and extra argument reach the driver
pw_fn="$(awk '/^drill_password\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
[[ -n "$pw_fn" ]] || { echo "drill-auth-pitr_test: the drill_password() helper was not found" >&2; exit 1; }
cat >"$root/capped.sh" <<'FAKE'
#!/usr/bin/env bash
printf 'phase=%s expect=%s\n' "${DRILL_PASSWORD_PHASE:-}" "${DRILL_EXPECT:-}" >>"$FAKE_SEEN"
FAKE
chmod 755 "$root/capped.sh"
: >"$root/seen"
out="$(
  set +e
  eval "$pw_fn"
  # shellcheck disable=SC2034 # read by the evaluated drill_password() helper
  capped="$root/capped.sh"
  # shellcheck disable=SC2034
  DRILL_DIR="$root"
  # shellcheck disable=SC2034
  evidence="$root"
  # shellcheck disable=SC2034
  POSTGRES_PASSWORD=not-a-real-password
  # shellcheck disable=SC2030,SC2031 # each subshell sets its own copy on purpose
  export FAKE_SEEN="$root/seen" SECRET_CANARY="canary-value-do-not-print-0123456789"
  drill_password 55432 attempt DRILL_EXPECT=T 2>&1
)"
[[ "$out" != *canary-value-do-not-print* && "$out" != *"declare -x"* ]] && r=ok || r=bad
check "the password phase prints no environment" "$r"
grep -q 'phase=attempt expect=T' "$root/seen" && r=ok || r=bad
check "the password phase and its argument reach the driver" "$r"

# the evidence summary never holds a drill secret (CHAOS-12281): every *secrets*.json stays out of the summary input, and a
# guard refuses a summary that holds a line of one (file names only, never the value)
sum_fn="$(awk '/^summary_files\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
write_fn="$(awk '/^write_summary\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
guard_fn="$(awk '/^guard_summary_no_secrets\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
[[ -n "$sum_fn" && -n "$write_fn" && -n "$guard_fn" ]] || { echo "drill-auth-pitr_test: the summary helpers were not found" >&2; exit 1; }
canary="canary-secret-value-0123456789abcdef"
ev="$root/ev"
mkdir -p "$ev"
printf '{"expect":"T","pass":true}\n' >"$ev/verify-T-exact.json"
printf '{"expect":"T","verdict":"PASS"}\n' >"$ev/post-T.json"
printf '{"expect":"T","revoked_access_accepted":0}\n' >"$ev/attempt-T-pitr.json"
printf '[{"name":"wl-revoked","value":"%s"}]\n' "$canary" >"$ev/attempt-secrets.json"
printf '{\n  "auth": {\n    "old": "%s-pretty"\n  }\n}\n' "$canary" >"$ev/drill-password-secrets.json"
run_summary() { # runs the evaluated helpers on the fixture; prints what the helper prints
  (
    set +e
    eval "$sum_fn"
    eval "$write_fn"
    eval "$guard_fn"
    # shellcheck disable=SC2034 # read by the evaluated helpers
    evidence="$ev"
    "$@" 2>&1
  )
}
out="$(run_summary write_summary)"
if [[ "$out" != *"$canary"* ]] && ! grep -qF "$canary" "$ev/summary.txt" && grep -q 'revoked_access_accepted' "$ev/summary.txt"; then r=ok; else r=bad; fi
check "the summary and its stdout hold no secret and still hold the attempt results" "$r"
out="$(run_summary guard_summary_no_secrets)" && rc=0 || rc=$?
[[ "$rc" -eq 0 && "$out" != *"$canary"* ]] && r=ok || r=bad
check "the guard passes a clean summary" "$r"
cp "$ev/summary.txt" "$root/summary.clean"
jq -c . "$ev/attempt-secrets.json" >>"$ev/summary.txt"
out="$(run_summary guard_summary_no_secrets)" && rc=0 || rc=$?
[[ "$rc" -ne 0 && "$out" == *attempt-secrets.json* && "$out" != *"$canary"* ]] && r=ok || r=bad
check "the guard refuses a planted compact copy of a secrets file, naming the file and no value" "$r"
cp "$root/summary.clean" "$ev/summary.txt"
printf '    "old": "%s-pretty"\n' "$canary" >>"$ev/summary.txt"
out="$(run_summary guard_summary_no_secrets)" && rc=0 || rc=$?
[[ "$rc" -ne 0 && "$out" == *drill-password-secrets.json* && "$out" != *"$canary"* ]] && r=ok || r=bad
check "the guard refuses a planted line of a pretty-printed secrets file, naming the file and no value" "$r"

# the stderr of a refusal, read alone, holds no secret value in either case
cp "$root/summary.clean" "$ev/summary.txt"
jq -c . "$ev/attempt-secrets.json" >>"$ev/summary.txt"
printf '    "old": "%s-pretty"\n' "$canary" >>"$ev/summary.txt"
(
  set +e
  eval "$guard_fn"
  # shellcheck disable=SC2034 # read by the evaluated helpers
  evidence="$ev"
  guard_summary_no_secrets 2>"$root/guard.err" >"$root/guard.out"
  echo "$?" >"$root/guard.rc"
)
if [[ "$(cat "$root/guard.rc")" -ne 0 ]] && grep -q 'secrets.json' "$root/guard.err" && ! grep -qF "$canary" "$root/guard.err" && ! grep -qF "$canary" "$root/guard.out"; then r=ok; else r=bad; fi
check "the guard stderr in a refusal holds no secret value" "$r"

# the filter reads the file name only: a parent directory named like a secrets file keeps the result files
evs="$root/auth-secrets/evidence"
mkdir -p "$evs"
cp "$ev/verify-T-exact.json" "$ev/post-T.json" "$ev/attempt-T-pitr.json" "$ev/attempt-secrets.json" "$evs/"
picked="$(
  set +e
  eval "$sum_fn"
  # shellcheck disable=SC2034 # read by the evaluated helpers
  evidence="$evs"
  summary_files | sed 's|.*/||' | sort | tr '\n' ' '
)"
if [[ "$picked" == "attempt-T-pitr.json post-T.json verify-T-exact.json " ]]; then r=ok; else r=bad; fi
check "a secrets-named parent directory keeps the 3 result files and drops the secrets file" "$r"

# no unguarded bare `export "$@"` anywhere in the script
if grep -nE '^[[:space:]]*export "\$@"' "$script" | grep -v 'if ((\$#))' >/dev/null; then
  grep -nE 'export "\$@"' "$script" | grep -vE 'if \(\(\$#\)\)' >/dev/null && r=bad || r=ok
else
  r=ok
fi
check "no export of \"\$@\" outside a non-empty guard" "$r"

# preflight (CHAOS-14915): a host without an executable capper, a writable Go cache root or /proc/loadavg stops loud (exit 2)
pre_fn="$(awk '/^preflight\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
[[ -n "$pre_fn" ]] || { echo "drill-auth-pitr_test: the preflight() helper was not found" >&2; exit 1; }
printf '0.10 0.10 0.10 1/100 1\n' >"$root/loadavg"
: >"$root/afile"
run_preflight() { # capped, cache root, loadavg file
  local o rc
  # shellcheck disable=SC2034 # read by the evaluated preflight() helper
  o="$( (eval "$pre_fn"; capped="$1"; cache_root="$2"; loadavg_file="$3"; preflight) 2>&1 )" && rc=0 || rc=$?
  printf '%s\nrc=%s\n' "$o" "$rc"
}
out="$(run_preflight "$root/capped.sh" "$root/cache" "$root/loadavg")"
[[ "$out" == *rc=0 && -d "$root/cache/go-mod" && -d "$root/cache/go-build" && -d "$root/cache/go-tmp" ]] && r=ok || r=bad
check "preflight passes and makes the three Go cache directories" "$r"
out="$(run_preflight "$root/no-such-capper.sh" "$root/cache" "$root/loadavg")"
[[ "$out" == *"is not executable"* && "$out" == *rc=2 ]] && r=ok || r=bad
check "preflight stops when the capper is not executable" "$r"
out="$(run_preflight "$root/capped.sh" "$root/afile/cache" "$root/loadavg")"
[[ "$out" == *"is not writable"* && "$out" == *rc=2 ]] && r=ok || r=bad
check "preflight stops when the Go cache root is not writable" "$r"
out="$(run_preflight "$root/capped.sh" "$root/cache" "$root/no-such-loadavg")"
[[ "$out" == *"is missing"* && "$out" == *rc=2 ]] && r=ok || r=bad
check "preflight stops when /proc/loadavg is missing" "$r"
# shellcheck disable=SC2016 # the literal text of the script
grep -q 'cache_root="${DRILL_GO_CACHE_ROOT:-/var/lib/oci-cache}"' "$script" && grep -q 'export GOMODCACHE="$cache_root/go-mod" GOCACHE="$cache_root/go-build" GOTMPDIR="$cache_root/go-tmp"' "$script" && r=ok || r=bad
check "the Go caches follow DRILL_GO_CACHE_ROOT and default to the oci root" "$r"

# the timeout wrapper a runner passes as DRILL_CAPPED: -t SECONDS -- CMD [ARGS...]
cap="$PWD/drill-capped-timeout.sh"
rc=0
bash "$cap" -t 1 -- sleep 5 >/dev/null 2>&1 || rc=$?
[[ "$rc" -eq 124 ]] && r=ok || r=bad
check "the wrapper ends a command at its time limit with 124" "$r"
rc=0
bash "$cap" -t 5 -- bash -c 'exit 7' >/dev/null 2>&1 || rc=$?
[[ "$rc" -eq 7 ]] && r=ok || r=bad
check "the wrapper passes the command's exit status" "$r"
r=ok
for bad_args in "-- true" "-t abc -- true" "-t 0 -- true" "-t 5 true" "-t 5 --" "-m 5 -t 5 -- true"; do
  rc=0
  # shellcheck disable=SC2086 # the words of one case
  bash "$cap" $bad_args >/dev/null 2>&1 || rc=$?
  [[ "$rc" -eq 2 ]] || r=bad
done
check "the wrapper refuses a call that is not -t SECONDS -- CMD (exit 2)" "$r"

# the CI verdict (ci/check_auth_pitr_drill.sh): PASS only on exit 0, the exact result line, the exact password line and the evidence
ci="$PWD/../ci/check_auth_pitr_drill.sh"
[[ -f "$ci" ]] || { echo "drill-auth-pitr_test: ci/check_auth_pitr_drill.sh was not found" >&2; exit 1; }
good_result='DRILL RESULT: PASS (b revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=1)'
good_pw='AUTH PASSWORD on the restored copy: old password accepted=0 of 1, new password accepted=0 of 1 (fenced must be 0 and 0; the unfenced baseline shows the gap)'
mkfix() { # name, result line, password line, attempts json
  mkdir -p "$root/v-$1"
  printf 'noise\n%s\n%s\n' "$2" "$3" >"$root/v-$1/console.txt"
  printf '%s\n' "$4" >"$root/v-$1/attempt-password-T-pitr.json"
}
good_json='{"attempts":[{"name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":1}'
verdict_of() { # name, rc
  local o rc=0
  # shellcheck disable=SC1090 # the CI script path is a variable
  o="$( (source "$ci"; drill_verdict "$2" "$root/v-$1/console.txt" "$root/v-$1") 2>&1 )" || rc=$?
  printf '%s|rc=%s\n' "$o" "$rc"
}
mkfix good "$good_result" "$good_pw" "$good_json"
[[ "$(verdict_of good 0)" == "PASS|rc=0" ]] && r=ok || r=bad
check "the verdict is PASS on exit 0, both exact lines and the evidence" "$r"
[[ "$(verdict_of good 1)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the drill exited non-zero" "$r"
mkfix r2 "${good_result/reset-required=1/reset-required=2}" "$good_pw" "$good_json"
[[ "$(verdict_of r2 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when r reset-required is not 1" "$r"
mkfix sub "x $good_result" "$good_pw" "$good_json"
[[ "$(verdict_of sub 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the result line is only part of a line" "$r"
mkfix pw2 "$good_result" "${good_pw/of 1, new/of 2, new}" "$good_json"
[[ "$(verdict_of pw2 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the password line says of 2" "$r"
mkfix four "$good_result" "$good_pw" '{"attempts":[1,2,3,4],"hash_null_rows":1}'
[[ "$(verdict_of four 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the evidence holds four attempts" "$r"
mkfix hash3 "$good_result" "$good_pw" '{"attempts":[1,2],"hash_null_rows":3}'
[[ "$(verdict_of hash3 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the evidence shows 3 hash rows" "$r"
# every FAIL reason prints the wanted value from its variable, so a wrong want is visible in the job log
want_of() { # variable name of the check script
  # shellcheck disable=SC1090
  (source "$ci"; printf '%s' "${!1:-unset}")
}
[[ "$(verdict_of r2 0)" == *"FAIL: the console has no exact line: $(want_of want_result)|"* ]] && r=ok || r=bad
check "the FAIL reason for the result line prints the wanted line from want_result" "$r"
[[ "$(verdict_of pw2 0)" == *"FAIL: the console has no exact line: $(want_of want_password)|"* ]] && r=ok || r=bad
check "the FAIL reason for the password line prints the wanted line from want_password" "$r"
mkfix hashreason "$good_result" "$good_pw" '{"attempts":[1,2],"hash_null_rows":3}'
[[ "$(verdict_of hashreason 0)" == *"attempts named $(want_of want_attempt_names) in order and hash_null_rows=$(want_of want_hash_null)|"* ]] && r=ok || r=bad
check "the FAIL reason for the evidence names the wanted attempt names and hash_null_rows from their variables" "$r"
sed "s/r reset-required=1)'/r reset-required=2)'/" "$ci" >"$root/ci-planted.sh"
# shellcheck disable=SC1090,SC1091
planted="$( (source "$root/ci-planted.sh"; drill_verdict 0 "$root/v-good/console.txt" "$root/v-good") 2>&1 )" || true
[[ "$planted" == "FAIL: the console has no exact line: "*"r reset-required=2)" ]] && r=ok || r=bad
check "a planted want of r reset-required=2 prints =2 in the FAIL reason" "$r"
! grep -nE 'FAIL: .*(reset-required=[0-9]|of [0-9]|[0-9] attempts|1 hash)' "$ci" >/dev/null && r=ok || r=bad
check "no FAIL reason of the check script hard-codes a wanted number" "$r"

mkfix nojson "$good_result" "$good_pw" "$good_json"
rm "$root/v-nojson/attempt-password-T-pitr.json"
[[ "$(verdict_of nojson 0)" == FAIL*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the password evidence file is missing" "$r"

# the whole CI script with a fake drill: exit status, VERDICT file, and no secrets file in the artifact directory
cat >"$root/fakedrill.sh" <<FAKE
#!/usr/bin/env bash
mkdir -p "\$DRILL_DIR/evidence"
printf '%s\n' '$good_json' >"\$DRILL_DIR/evidence/attempt-password-T-pitr.json"
printf '%s\n' '{"auth":{"old":"canary-not-a-credential"}}' >"\$DRILL_DIR/evidence/drill-password-secrets.json"
printf 'summary\n' >"\$DRILL_DIR/evidence/summary.txt"
if [ "\${FAKE_BAD_SECRETS:-}" = 1 ]; then printf '{not json\n' >"\$DRILL_DIR/evidence/drill-password-secrets.json"; fi
if [ "\${FAKE_UNREADABLE:-}" = 1 ]; then printf 'x\n' >"\$DRILL_DIR/evidence/unreadable.txt"; chmod 000 "\$DRILL_DIR/evidence/unreadable.txt"; fi
if [ -n "\${DRILL_LEAK_VALUES_FILE:-}" ]; then printf '%s\n' 'fake-pg-password-0123456789ab' >"\$DRILL_LEAK_VALUES_FILE"; fi
if [ "\${FAKE_UNREADABLE_VALUES:-}" = 1 ]; then chmod 000 "\$DRILL_LEAK_VALUES_FILE"; fi
if [ "\${FAKE_LEAK:-}" = 1 ]; then printf '%s\n' 'leaked fake-pg-password-0123456789ab'; fi
if [ "\${FAKE_EMPTY_SECRETS:-}" = 1 ]; then : >"\$DRILL_DIR/evidence/drill-password-secrets.json"; fi
if [ "\${FAKE_EMPTY_VALUES:-}" = 1 ]; then : >"\$DRILL_LEAK_VALUES_FILE"; fi
if [ "\${FAKE_SCANERR_DIR:-}" = 1 ]; then mkdir "\$(dirname "\$DRILL_LEAK_VALUES_FILE")/scan-err"; fi
if [ "\${FAKE_EVIDENCE_0300:-}" = 1 ]; then chmod 300 "\$DRILL_DIR/evidence"; fi
printf '%s\n%s\n' '$good_result' '$good_pw'
exit "\${FAKE_RC:-0}"
FAKE
chmod 755 "$root/fakedrill.sh"
rc=0
GITHUB_OUTPUT="$root/gh1" DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run1" DRILL_ARTIFACT_DIR="$root/art1" bash "$ci" >"$root/out1" 2>&1 || rc=$?
[[ "$rc" -eq 0 && "$(cat "$root/art1/VERDICT")" == PASS && -f "$root/art1/console.txt" && -f "$root/art1/evidence/summary.txt" && ! -e "$root/art1/evidence/drill-password-secrets.json" ]] && r=ok || r=bad
check "the CI script passes on a good run and keeps no secrets file" "$r"
[[ "$(grep -c . "$root/gh1" 2>/dev/null)" -eq 1 && "$(grep -cx 'scan_complete=true' "$root/gh1" 2>/dev/null)" -eq 1 ]] && r=ok || r=bad
check "a good run writes exactly one scan_complete line to GITHUB_OUTPUT" "$r"
rc=0
FAKE_RC=3 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run2" DRILL_ARTIFACT_DIR="$root/art2" bash "$ci" >/dev/null 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art2/VERDICT")" == FAIL* && -f "$root/art2/console.txt" ]] && r=ok || r=bad
check "the CI script fails the step and keeps the console when the drill is red" "$r"

# the leak scan of the artifact directory (CHAOS-14915): a clean directory passes; a planted secret value, DSN or JWT is caught,
# the file is named (never printed) and a principal id is not a secret
mkdir -p "$root/leak/evidence" "$root/leakev"
printf 'fake-pg-password-0123456789ab\n' >"$root/leak-extra"
printf '{"auth":{"email":"drill@example.test","principal_id":"11111111-2222-3333-4444-555555555555","old":"oldpass-0123456789abcd","new":"newpass-0123456789abcd"}}\n' >"$root/leakev/drill-password-secrets.json"
printf '{"credential":{"name":"cred-one","value":"workload-secret-0123456789"}}\n' >"$root/leakev/attempt-secrets.json"
printf 'DRILL RESULT: PASS\nprincipal 11111111-2222-3333-4444-555555555555 and drill@example.test\n' >"$root/leak/console.txt"
printf 'summary\n' >"$root/leak/evidence/summary.txt"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/leak-values" "$root/leak-extra" "$root/leakev")
[[ "$(stat -c '%a' "$root/leak-values" 2>/dev/null || stat -f '%Lp' "$root/leak-values")" == 600 ]] && r=ok || r=bad
check "the leak values file is mode 0600" "$r"
r=ok
for v in fake-pg-password-0123456789ab oldpass-0123456789abcd newpass-0123456789abcd workload-secret-0123456789; do
  grep -qxF -- "$v" "$root/leak-values" || r=bad
done
! grep -qE 'example.test|11111111-2222|cred-one' "$root/leak-values" || r=bad
check "the leak values hold the drill values and not the ids, e-mail or names" "$r"
leak_of() { # directory
  local o rc=0
  # shellcheck disable=SC1090
  o="$( (source "$ci"; leak_scan "$1" "$root/leak-values") 2>&1 )" || rc=$?
  printf '%s|rc=%s\n' "$o" "$rc"
}
[[ "$(leak_of "$root/leak")" == "|rc=0" ]] && r=ok || r=bad
check "a clean artifact directory passes the leak scan" "$r"
plant_case() { # name, line planted in evidence/x.txt, expected output
  printf 'ok line\n%s\n' "$2" >"$root/leak/evidence/x.txt"
  local got
  got="$(leak_of "$root/leak")"
  rm -f "$root/leak/evidence/x.txt"
  [[ "$got" == "evidence/x.txt|rc=1" ]] && r=ok || r=bad
  check "the leak scan catches $1, names the file and prints no line" "$r"
}
plant_case "a Postgres password value" "pg=fake-pg-password-0123456789ab"
plant_case "a drill password value" "x oldpass-0123456789abcd y"
plant_case "a workload secret value" "workload-secret-0123456789"
# the planted DSN and JWT are assembled at run time: the file holds no complete secret-shaped literal
dsn_pw="hunter""22"
plant_case "a DSN with a password" "postgres://postgres:$dsn_pw@127.0.0.1:55432/postgres?sslmode=disable"
jwt="ey""JhbGciOiJFZERTQSJ9.ey""JzdWIiOiJ4In0.c2ln"
plant_case "a JWT" "token $jwt"
# CHAOS-14970 controls (pass on main): a keyword DSN password, a URI query password and a JWT whose claims segment encodes leading spaces
plant_case "a keyword DSN password" "host=127.0.0.1 port=55432 user=postgres password=$dsn_pw dbname=postgres"
plant_case "a URI query password" "https://db.example.test/x?sslmode=disable&password=$dsn_pw"
# CHAOS-14970: the password keyword in any case, also with a prefix (PGPASSWORD)
plant_case "an upper-case keyword password" "PASSWORD=$dsn_pw"
plant_case "a PGPASSWORD environment line" "PGPASSWORD=$dsn_pw"
jwt_sp="ey""JhbGciOiJFZERTQSJ9.IC""B7InN1YiI6Inh9.c2ln"
plant_case "a JWT whose claims segment starts with encoded spaces" "token $jwt_sp"
# CHAOS-14970 red: a JWT whose claims segment is padded with literal spaces after the dot
jwt_lit="ey""JhbGciOiJFZERTQSJ9.   ey""JzdWIiOiJ4In0.c2ln"
plant_case "a JWT whose claims segment starts with spaces" "token $jwt_lit"
# CHAOS-14970 red: a string held directly in an array, and registered values shorter than 12 characters
mkdir -p "$root/leakev2" "$root/leak2"
printf '{"list":["array-held-value-0123456789","x",""],"empty":"","auth":{"email":"a@b","principal_id":"p1","old":"short-old","new":"n3w"},"cred":[{"name":"c1","value":"tiny","credential_id":"id1"}]}\n' >"$root/leakev2/attempt-secrets.json"
: >"$root/leak2-extra"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/leak2-values" "$root/leak2-extra" "$root/leakev2") >/dev/null 2>&1 || true
grep -qxF -- "array-held-value-0123456789" "$root/leak2-values" 2>/dev/null && r=ok || r=bad
check "leak_values collects a string held directly in an array of a secrets file" "$r"
r=ok
for v in short-old n3w tiny x; do
  grep -qxF -- "$v" "$root/leak2-values" 2>/dev/null || r=bad
done
check "leak_values collects registered values shorter than 12 characters, one character included" "$r"
r=ok
for v in a@b p1 c1 id1; do
  ! grep -qxF -- "$v" "$root/leak2-values" 2>/dev/null || r=bad
done
! grep -qx '' "$root/leak2-values" 2>/dev/null || r=bad
check "leak_values still leaves out the e-mail, ids and names and holds no empty line" "$r"
printf 'ok line\nthe value short-old is here\n' >"$root/leak/evidence/x.txt"
# shellcheck disable=SC1090
printf 'short-old\n' >"$root/leak2-one"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/leak" "$root/leak2-one") 2>&1 )" && rc=0 || rc=$?
rm -f "$root/leak/evidence/x.txt"
[[ "$o" == "evidence/x.txt" && "$rc" -eq 1 ]] && r=ok || r=bad
check "the leak scan catches a registered value shorter than 12 characters, names the file and prints no line" "$r"

# CHAOS-15254: a value holding a newline, JWT shapes with a short or odd-start segment, and keyword values that start with ; or &
mkdir -p "$root/leakev3" "$root/leakev4" "$root/leak3"
printf '{"value":"\\n","other":"keep-me-0123456789"}\n' >"$root/leakev3/attempt-secrets.json"
: >"$root/leak3-extra"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/leak3-values" "$root/leak3-extra" "$root/leakev3") >/dev/null 2>&1 || true
! grep -qx '' "$root/leak3-values" 2>/dev/null && grep -qxF -- keep-me-0123456789 "$root/leak3-values" 2>/dev/null && r=ok || r=bad
check "a value of only a newline leaves no empty line in the values file" "$r"
printf 'ordinary text\n' >"$root/leak3/a.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/leak3" "$root/leak3-values") 2>&1 )" && rc=0 || rc=$?
[[ -z "$o" && "$rc" -eq 0 ]] && r=ok || r=bad
check "a clean directory passes the leak scan when a value was only a newline" "$r"
printf '{"value":"ab\\nreal-secret-0123"}\n' >"$root/leakev4/attempt-secrets.json"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/leak4-values" "$root/leak3-extra" "$root/leakev4") >/dev/null 2>&1 || true
grep -qxF -- real-secret-0123 "$root/leak4-values" 2>/dev/null && ! grep -qxF -- ab "$root/leak4-values" 2>/dev/null && r=ok || r=bad
check "a value with a newline registers the fragment of 4 or more characters and drops the shorter one" "$r"
printf 'text about the topic\n' >"$root/leak3/a.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/leak3" "$root/leak4-values") 2>&1 )" && rc=0 || rc=$?
[[ -z "$o" && "$rc" -eq 0 ]] && r=ok || r=bad
check "a 2-character fragment of a multi-line value does not flag a clean file" "$r"
printf 'x real-secret-0123 y\n' >"$root/leak3/a.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/leak3" "$root/leak4-values") 2>&1 )" && rc=0 || rc=$?
[[ "$o" == "a.txt" && "$rc" -eq 1 ]] && r=ok || r=bad
check "a file holding the long fragment of a multi-line value is caught" "$r"
rm -f "$root/leak3/a.txt"
jwt_e30="ey""JhbGciOiJFZERTQSJ9.e30.c2ln"
plant_case "a JWT whose claims segment is e30" "token $jwt_e30"
hdr_sp="$(printf ' {"alg":"none"}' | base64 | tr '+/' '-_' | tr -d '=\n')"
plant_case "a JWT whose header starts with an encoded space" "token $hdr_sp.ey""JzdWIiOiJ4In0.c2ln"
control_case() { # name, line planted in evidence/x.txt
  printf 'ok line\n%s\n' "$2" >"$root/leak/evidence/x.txt"
  local got
  got="$(leak_of "$root/leak")"
  rm -f "$root/leak/evidence/x.txt"
  [[ "$got" == "|rc=0" ]] && r=ok || r=bad
  check "the leak scan does not flag $1" "$r"
}
control_case "a dotted identifier (Deployment.spec.template)" "Deployment.spec.template"
control_case "a.b.c" "a.b.c"
control_case "a JWT header start inside a word (framework.config.yaml)" "framework.config.yaml"
control_case "a JWT header start inside a token (aCns.abc.def)" "aCns.abc.def"
control_case "an upper-case word that starts like a header (IAM.role.name.)" "IAM.role.name."
control_case "an upper-case word that starts like a header (ICANN.org.example)" "ICANN.org.example"
control_case "a word that starts like a header (Cnf.abc.def)" "Cnf.abc.def"
# CHAOS-15357: JWT header starts derived from the encoding of whitespace + { + whitespace + "
hdr_case() { # name, JSON header text; the claims segment is the fixed synthetic one
  local h
  h="$(printf '%s' "$2" | base64 | tr '+/' '-_' | tr -d '=\n')"
  plant_case "$1" "token $h.ey""JzdWIiOiJ4In0.c2ln"
}
hdr_case "a JWT whose header is { then CR LF" $'{\r\n"alg":"none"}'
hdr_case "a JWT whose header is { then a tab" $'{\t"alg":"none"}'
hdr_case "a JWT whose header is { then two spaces" '{  "alg":"none"}'
hdr_case "a JWT whose header is { then a space and a LF" $'{ \n"alg":"none"}'
hdr_case "a JWT whose header is a space, { then a LF" $' {\n"alg":"none"}'
hdr_case "a JWT whose header is a tab, a space, then {" $'\t {"alg":"none"}'
hdr_case "a JWT whose header is a CR, a space, then {" $'\r {"alg":"none"}'
plant_case "a JWT after Bearer" "Authorization: Bearer $jwt"
plant_case "a JWT after a double quote" "{\"t\":\"$jwt\"}"
plant_case "a keyword value that starts with ;" "DB_PASSWORD=;$dsn_pw"
plant_case "a keyword value that starts with &" "DB_PASSWORD=&$dsn_pw"
control_case "a password keyword at the end of a line" "password="
# CHAOS-15254 review: a JWT after a JSON escape or a percent-encoded quote, a JWT at the start of a line, and a CRLF value
plant_case "a JWT after a JSON \\n escape" "{\"out\":\"line1\\n$jwt\"}"
plant_case "a JWT after a percent-encoded quote" "x=%22$jwt%22"
plant_case "a JWT at the start of a line" "$jwt"
mkdir -p "$root/leakev5"
printf '{"value":"crlf-secret-0123\\r\\nab"}\n' >"$root/leakev5/attempt-secrets.json"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/leak5-values" "$root/leak3-extra" "$root/leakev5") >/dev/null 2>&1 || true
printf 'x crlf-secret-0123 y\n' >"$root/leak3/a.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/leak3" "$root/leak5-values") 2>&1 )" && rc=0 || rc=$?
rm -f "$root/leak3/a.txt"
[[ "$o" == "a.txt" && "$rc" -eq 1 ]] && r=ok || r=bad
check "a file holding a CRLF value's fragment with LF line ends is caught" "$r"

# the whole CI script when the drill leaks a value into its console: red, the console is removed, the VERDICT names the file only
rc=0
FAKE_LEAK=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run3" DRILL_ARTIFACT_DIR="$root/art3" bash "$ci" >"$root/out3" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art3/VERDICT")" == FAIL*console.txt* && ! -e "$root/art3/console.txt" && -f "$root/art3/evidence/summary.txt" ]] && r=ok || r=bad
check "a value in the console fails the run and removes the console from the artifact" "$r"
! grep -rqF 'fake-pg-password-0123456789ab' "$root/art3" && r=ok || r=bad
check "the artifact directory of a leaking run holds no copy of the value" "$r"
! grep -qF 'fake-pg-password-0123456789ab' "$root/out3" && grep -qx 'FAIL: leak in console.txt' "$root/out3" && [[ "$(grep -c . "$root/out3")" -eq 1 ]] && r=ok || r=bad
check "a leaking run prints only FAIL: leak in <file> to the job log (stdout and stderr), never the value" "$r"
[[ ! -e "$root/art1/console.txt" ]] && r=bad || r=ok
check "a clean run still keeps its console (the leak scan does not remove clean files)" "$r"
grep -qxF "$good_result" "$root/out1" && grep -qx PASS "$root/out1" && r=ok || r=bad
check "a clean run prints its console and the VERDICT to the job log after the scan" "$r"
# shellcheck disable=SC2016 # the literal text of the script
grep -q 'DRILL_LEAK_VALUES_FILE' "$script" && grep -q 'POSTGRES_PASSWORD" "$DRILL_RUNTIME_PASSWORD" >"$DRILL_LEAK_VALUES_FILE"' "$script" && r=ok || r=bad
check "the drill writes its two passwords to the values file the CI script names" "$r"

# r2 findings (CHAOS-14915): the verdict fails closed, nothing reaches the upload directory before the scan, paths are absolute
# P1-b: DRILL_CAPPED and DRILL_GO_CACHE_ROOT are made absolute against the caller's directory before preflight
rp_fn="$(awk '/^resolve_paths\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$script")"
if [[ -n "$rp_fn" ]]; then
  got="$( (cd "$root" && eval "$rp_fn"; capped=./cap.sh; cache_root=rel/cache; resolve_paths; printf '%s|%s|%s' "$capped" "$cache_root" "$PWD") 2>&1 )"
  pwd_in="${got##*|}"
  [[ "$got" == "$pwd_in/./cap.sh|$pwd_in/rel/cache|$pwd_in" ]] && r=ok || r=bad
  got="$( (cd "$root" && eval "$rp_fn"; capped=/abs/cap.sh; cache_root=/abs/cache; resolve_paths; printf '%s|%s' "$capped" "$cache_root") 2>&1 )"
  [[ "$got" == "/abs/cap.sh|/abs/cache" && "$r" == ok ]] && r=ok || r=bad
else
  r=bad
fi
check "relative DRILL_CAPPED and DRILL_GO_CACHE_ROOT become absolute (resolve_paths) and absolute ones stay" "$r"
res_line="$(grep -n '^resolve_paths$' "$script" | head -1 | cut -d: -f1 || true)"
pre_line="$(grep -n '^preflight$' "$script" | head -1 | cut -d: -f1 || true)"
[[ -n "$res_line" && -n "$pre_line" && "$res_line" -lt "$pre_line" ]] && r=ok || r=bad
check "the drill script calls resolve_paths before preflight" "$r"

# P2-3: the verdict fails closed by name
mkfix strjson "$good_result" "$good_pw" '{"attempts":"ab","hash_null_rows":1}'
[[ "$(verdict_of strjson 0)" == FAIL*"attempts named "*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when attempts is a string" "$r"
mkfix dupname "$good_result" "$good_pw" '{"attempts":[{"name":"auth-old"},{"name":"auth-old"}],"hash_null_rows":1}'
[[ "$(verdict_of dupname 0)" == FAIL*"attempts named "*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the attempts are not named auth-old then auth-new" "$r"
mkfix swapname "$good_result" "$good_pw" '{"attempts":[{"name":"auth-new"},{"name":"auth-old"}],"hash_null_rows":1}'
[[ "$(verdict_of swapname 0)" == FAIL*"attempts named "*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the attempts are in the wrong order" "$r"
mkfix strhash "$good_result" "$good_pw" '{"attempts":[{"name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":"1"}'
[[ "$(verdict_of strhash 0)" == FAIL*"hash_null_rows="*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when hash_null_rows is a string" "$r"
mkfix twoobj "$good_result" "$good_pw" '{"attempts":[1,2],"hash_null_rows":3}'
printf '%s\n' "$good_json" >>"$root/v-twoobj/attempt-password-T-pitr.json"
[[ "$(verdict_of twoobj 0)" == FAIL*"must be one object"*rc=1 ]] && r=ok || r=bad
check "the verdict is FAIL when the evidence file holds two JSON objects" "$r"
mkfix dupres "$good_result" "$good_pw" "$good_json"
printf '%s\n' "$good_result" >>"$root/v-dupres/console.txt"
[[ "$(verdict_of dupres 0)" == FAIL*"other or repeated DRILL RESULT lines, want exactly this one: $(want_of want_result)|"* ]] && r=ok || r=bad
check "the verdict is FAIL when the wanted DRILL RESULT line appears twice" "$r"
mkfix otherres "$good_result" "$good_pw" "$good_json"
printf 'DRILL RESULT: FAIL (r reset-required=0)\n' >>"$root/v-otherres/console.txt"
[[ "$(verdict_of otherres 0)" == FAIL*"other or repeated DRILL RESULT lines, want exactly this one: $(want_of want_result)|"* ]] && r=ok || r=bad
check "the verdict is FAIL when another DRILL RESULT line follows the wanted one" "$r"
mkfix otherpw "$good_result" "$good_pw" "$good_json"
printf 'AUTH PASSWORD on the restored copy: old password accepted=1 of 1, new password accepted=0 of 1 (x)\n' >>"$root/v-otherpw/console.txt"
[[ "$(verdict_of otherpw 0)" == FAIL*"other or repeated AUTH PASSWORD lines, want exactly this one: $(want_of want_password)|"* ]] && r=ok || r=bad
check "the verdict is FAIL when another AUTH PASSWORD line follows the wanted one" "$r"

# P2-4: nothing reaches the upload directory before the scan; every failure writes a VERDICT FAIL; fresh directories only
rc=0
GITHUB_OUTPUT="$root/gh4" FAKE_LEAK=1 FAKE_UNREADABLE=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run4" DRILL_ARTIFACT_DIR="$root/art4" bash "$ci" >"$root/out4" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art4/VERDICT" 2>/dev/null)" == FAIL* ]] && r=ok || r=bad
check "a failed evidence copy ends in VERDICT FAIL and exit 1 (no early exit)" "$r"
! grep -rqF 'fake-pg-password-0123456789ab' "$root/art4" "$root/out4" 2>/dev/null && r=ok || r=bad
check "after a failed evidence copy no file of the upload directory and no job log line holds the registered value" "$r"
! grep -qs 'scan_complete=true' "$root/gh4" && r=ok || r=bad
check "a failed evidence copy writes no scan_complete marker" "$r"
mkdir -p "$root/art5"
printf 'old\n' >"$root/art5/old.txt"
rc=0
DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run5" DRILL_ARTIFACT_DIR="$root/art5" bash "$ci" >"$root/out5" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(cat "$root/art5/old.txt")" == old && ! -e "$root/art5/VERDICT" && ! -e "$root/run5" ]] && grep -q 'is not empty' "$root/out5" && r=ok || r=bad
check "a non-empty upload directory is refused (exit 1), untouched, and the drill does not run" "$r"
mkdir -p "$root/scan-err/evidence"
printf 'secret fake-pg-password-0123456789ab\n' >"$root/scan-err/evidence/x.txt"
chmod 000 "$root/scan-err/evidence/x.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/scan-err" "$root/leak-values") 2>&1 )" && rc=0 || rc=$?
[[ "$rc" -eq 2 && "$o" == *"FAIL: scanner error on evidence/x.txt"* ]] && r=ok || r=bad
check "a scanner error on an unreadable file is rc 2 and names the file (not a clean scan)" "$r"
chmod 600 "$root/scan-err/evidence/x.txt"

# P2-5: a keyword or URI password and a JWT whose claims start with spaces are caught
mkdir -p "$root/clean2/evidence"
printf 'noise\n%s\n%s\n' "$good_result" "$good_pw" >"$root/clean2/console.txt"
[[ "$(leak_of "$root/clean2")" == "|rc=0" ]] && r=ok || r=bad
check "a console with the two wanted drill lines passes the leak scan (no false positive)" "$r"
plant_case "a keyword DSN with a password" "host=localhost user=postgres pass""word='fixture-only' dbname=postgres"
plant_case "a URI with the password in the query string" "postgresql://localhost/postgres?user=postgres&pass""word=fixture-only"
jh="$(printf '{"alg":"none"}' | base64 | tr '+/' '-_' | tr -d '=\n')"
jc="$(printf '   {"sub":"x"}' | base64 | tr '+/' '-_' | tr -d '=\n')"
plant_case "a JWT whose claims start with spaces" "token $jh.$jc.c2ln"

# r3 findings (CHAOS-14915): a scan that did not finish publishes nothing but the VERDICT, and the upload follows a marker
mkdir -p "$root/fakebin"
real_mktemp="$(command -v mktemp)"
cat >"$root/fakebin/mktemp" <<FAKE
#!/usr/bin/env bash
for a in "\$@"; do [ "\$a" = -d ] && exec "$real_mktemp" "\$@"; done
echo "mktemp: failed to create file via template: planted failure" >&2
exit 1
FAKE
chmod 755 "$root/fakebin/mktemp"
only_verdict() { # directory: holds exactly the file VERDICT
  [[ "$(cd "$1" 2>/dev/null && find . -type f | sort | tr '\n' ' ')" == "./VERDICT " ]]
}
# (a) a failing mktemp inside the scan
rc=0
PATH="$root/fakebin:$PATH" GITHUB_OUTPUT="$root/gh6a" FAKE_LEAK=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run6a" DRILL_ARTIFACT_DIR="$root/art6a" bash "$ci" >"$root/out6a" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art6a/VERDICT" 2>/dev/null)" == FAIL* ]] && r=ok || r=bad
check "a failing mktemp inside the scan ends in VERDICT FAIL and exit 1" "$r"
only_verdict "$root/art6a" && r=ok || r=bad
check "a failing mktemp inside the scan publishes nothing but the VERDICT" "$r"
! grep -qs 'scan_complete=true' "$root/gh6a" && r=ok || r=bad
check "a failing mktemp inside the scan writes no scan_complete marker" "$r"
! grep -rqF 'fake-pg-password-0123456789ab' "$root/art6a" "$root/out6a" 2>/dev/null && r=ok || r=bad
check "a failing mktemp inside the scan leaves no registered value in the upload directory or the job log" "$r"
[[ "$(head -n1 "$root/art6a/VERDICT" 2>/dev/null)" == "FAIL: scanner error on the file list" ]] && r=ok || r=bad
check "a failing mktemp inside the scan puts exactly FAIL: scanner error on the file list first in the VERDICT" "$r"
# (b) an inventory that cannot be read: an unreadable values file, a malformed *secrets*.json
rc=0
GITHUB_OUTPUT="$root/gh6b" FAKE_LEAK=1 FAKE_UNREADABLE_VALUES=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run6b" DRILL_ARTIFACT_DIR="$root/art6b" bash "$ci" >"$root/out6b" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art6b/VERDICT" 2>/dev/null)" == FAIL* ]] && only_verdict "$root/art6b" && ! grep -qs 'scan_complete=true' "$root/gh6b" && r=ok || r=bad
check "an unreadable values file ends in VERDICT FAIL, nothing but the VERDICT published, no marker" "$r"
! grep -qF 'fake-pg-password-0123456789ab' "$root/out6b" && r=ok || r=bad
check "an unreadable values file leaves no registered value in the job log" "$r"
rc=0
GITHUB_OUTPUT="$root/gh6c" FAKE_BAD_SECRETS=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run6c" DRILL_ARTIFACT_DIR="$root/art6c" bash "$ci" >"$root/out6c" 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(head -n1 "$root/art6c/VERDICT" 2>/dev/null)" == FAIL* ]] && only_verdict "$root/art6c" && ! grep -qs 'scan_complete=true' "$root/gh6c" && r=ok || r=bad
check "a malformed *secrets*.json ends in VERDICT FAIL, nothing but the VERDICT published, no marker" "$r"
mkdir -p "$root/inv/ev"
printf 'x-0123456789abcdef\n' >"$root/inv/extra"
chmod 000 "$root/inv/extra"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/inv/vals" "$root/inv/extra" "$root/inv/ev") >/dev/null 2>&1 && r=bad || r=ok
check "leak_values fails on an unreadable values file" "$r"
chmod 600 "$root/inv/extra"
printf '{not json\n' >"$root/inv/ev/drill-password-secrets.json"
# shellcheck disable=SC1090
(source "$ci"; leak_values "$root/inv/vals" "$root/inv/extra" "$root/inv/ev") >/dev/null 2>&1 && r=bad || r=ok
check "leak_values fails on a malformed *secrets*.json" "$r"
# (c) a complete scan sets the marker; a leak is dropped and the cleared files are still published
rc=0
GITHUB_OUTPUT="$root/gh6d" DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run6d" DRILL_ARTIFACT_DIR="$root/art6d" bash "$ci" >/dev/null 2>&1 || rc=$?
[[ "$rc" -eq 0 && "$(cat "$root/gh6d" 2>/dev/null)" == "scan_complete=true" && -f "$root/art6d/console.txt" && -f "$root/art6d/evidence/summary.txt" ]] && r=ok || r=bad
check "a clean complete scan publishes the cleared files and writes the scan_complete marker" "$r"
rc=0
GITHUB_OUTPUT="$root/gh6e" FAKE_LEAK=1 DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run6e" DRILL_ARTIFACT_DIR="$root/art6e" bash "$ci" >/dev/null 2>&1 || rc=$?
[[ "$rc" -eq 1 && "$(cat "$root/gh6e" 2>/dev/null)" == "scan_complete=true" && ! -e "$root/art6e/console.txt" && -f "$root/art6e/evidence/summary.txt" && "$(head -n1 "$root/art6e/VERDICT")" == FAIL* ]] && r=ok || r=bad
check "a complete scan that found a leak drops that file, publishes the cleared files and writes the marker" "$r"

# CHAOS-14993: the scan fails closed on I/O bookkeeping, an empty inventory and a failed publication. Each case plants one failure
# and wants exit 1, a VERDICT naming the cause, no scan_complete marker and nothing published but the VERDICT.
mkdir -p "$root/fakebin2"
real_rm="$(command -v rm)"
real_cp="$(command -v cp)"
cat >"$root/fakebin2/rm" <<FAKE
#!/usr/bin/env bash
for a in "\$@"; do
  case "\$a" in -*) continue ;; esac
  if [ "\${FAKE_RM_FAIL_LIST:-}" = 1 ]; then case "\$a" in *.list.*) echo "rm: planted failure" >&2; exit 1 ;; esac; fi
  if [ "\${FAKE_RM_FAIL_OUTSIDE:-}" = 1 ]; then case "\$a" in "\$TMPDIR"/*) ;; *) echo "rm: planted failure" >&2; exit 1 ;; esac; fi
done
exec "$real_rm" "\$@"
FAKE
cat >"$root/fakebin2/cp" <<FAKE
#!/usr/bin/env bash
dest="\${*: -1}"
case "\$dest" in "\$TMPDIR"/*) exec "$real_cp" "\$@" ;; esac
if [ -n "\${FAKE_CP_FAIL_PUB:-}" ] && [ "\${dest##*/}" = "\$FAKE_CP_FAIL_PUB" ]; then echo "cp: planted failure" >&2; exit 1; fi
"$real_cp" "\$@" || exit \$?
if [ "\${FAKE_CP_VERDICT_DIR:-}" = 1 ] && [ "\${dest##*/}" = console.txt ]; then mkdir -p "\$(dirname "\$dest")/VERDICT"; fi
exit 0
FAKE
chmod 755 "$root/fakebin2/rm" "$root/fakebin2/cp"
fakepath="$root/fakebin2:$PATH"
# a read error at one record: bash imports this exported function in the CI script and it wins over the builtin read
# shellcheck disable=SC2016 # the function body is expanded by the child bash
read_fail_fn='() { builtin read "$@"; local __s=$? __n="${!#}"; if [[ $__s -eq 0 && -n "${FAKE_READ_FAIL_ON:-}" && "${!__n}" == $FAKE_READ_FAIL_ON ]]; then return 1; fi; return $__s; }'
run_ci() { # case name, then NAME=value env words; sets rc; out, gh, art, run and tmp live under $root/c-<case>
  local c="$root/c-$1"
  shift
  mkdir -p "$c/tmp"
  rc=0
  env TMPDIR="$c/tmp" GITHUB_OUTPUT="$c/gh" DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$c/run" DRILL_ARTIFACT_DIR="${ART:-$c/art}" "$@" bash "$ci" >"$c/out" 2>&1 || rc=$?
}
closed() { # case name, artifact dir: exit 1, no marker, only VERDICT, no registered value in the artifact or the job log
  local c="$root/c-$1"
  [[ "$rc" -eq 1 ]] && ! grep -qs 'scan_complete=true' "$c/gh" && only_verdict "$2" && ! grep -rqsF 'fake-pg-password-0123456789ab' "$2" "$c/out"
}
first() { head -n1 "$1/VERDICT" 2>/dev/null; }
# R1a: the scan diagnostics file cannot be opened (EIO): no scan ran, so it is no leak and no complete scan
run_ci r1a FAKE_SCANERR_DIR=1
closed r1a "$root/c-r1a/art" && [[ "$(first "$root/c-r1a/art")" == "FAIL: scanner error on the scan diagnostics file" ]] && r=ok || r=bad
check "R1a a scan diagnostics file that cannot be opened is a scanner error, no marker, VERDICT only" "$r"
# R1b: a read error on the enumerated list before the console record: the unscanned console is never replayed
run_ci r1b "BASH_FUNC_read%%=$read_fail_fn" "FAKE_READ_FAIL_ON=*/console.txt" FAKE_LEAK=1
closed r1b "$root/c-r1b/art" && [[ "$(first "$root/c-r1b/art")" == "FAIL: scanner error on the file list" ]] && r=ok || r=bad
check "R1b a read error on the file list before console.txt is a scanner error, the console is not printed, no marker" "$r"
# R1c: a read error on the cleared list stops publication: no partial artifact is authorized
run_ci r1c "BASH_FUNC_read%%=$read_fail_fn" "FAKE_READ_FAIL_ON=evidence/summary.txt"
closed r1c "$root/c-r1c/art" && [[ "$(first "$root/c-r1c/art")" == "FAIL: publishing: "* ]] && r=ok || r=bad
check "R1c a read error on the cleared list fails publishing, no marker, VERDICT only" "$r"
# R1c-rm: a failed removal of the file list after a clean walk is a scanner error
# shellcheck disable=SC1090,SC2030 # the fake PATH is for this subshell only
o="$( (export PATH="$fakepath" FAKE_RM_FAIL_LIST=1; source "$ci"; leak_scan "$root/leak" "$root/leak-values") 2>&1 )" && rc=0 || rc=$?
[[ "$rc" -eq 2 && "$o" == *"FAIL: scanner error on the file list"* ]] && r=ok || r=bad
check "R1c-rm a failed removal of the file list is rc 2, not a clean scan" "$r"
# R2a: a zero-byte *secrets*.json (jq reads 0 documents and exits 0) is an inventory error, also on a red drill
run_ci r2a FAKE_EMPTY_SECRETS=1 FAKE_RC=1
closed r2a "$root/c-r2a/art" && [[ "$(first "$root/c-r2a/art")" == "FAIL: scanner error: the secret inventory could not be collected" ]] && r=ok || r=bad
check "R2a a zero-byte secrets file is an inventory error, no marker, VERDICT only" "$r"
# R2b: a searchable but unreadable evidence directory (0300): the secrets files cannot be listed
run_ci r2b FAKE_EVIDENCE_0300=1
chmod 700 "$root/c-r2b/run/evidence"
closed r2b "$root/c-r2b/art" && [[ "$(first "$root/c-r2b/art")" == "FAIL: scanner error: the secret inventory could not be collected" ]] && r=ok || r=bad
check "R2b an unreadable evidence directory is an inventory error, no marker, VERDICT only" "$r"
# R2c: a values file that cannot be read is a scanner error, not an empty value list
mkdir -p "$root/r2c"
printf 'x fake-pg-password-0123456789ab\n' >"$root/r2c/x.txt"
# shellcheck disable=SC1090
o="$( (source "$ci"; leak_scan "$root/r2c" "$root/no-such-values") 2>&1 )" && rc=0 || rc=$?
[[ "$rc" -eq 2 && "$o" == *"FAIL: scanner error on the values file"* ]] && r=ok || r=bad
check "R2c a values file that cannot be read is rc 2, not a scan of the shapes only" "$r"
# R2d: a drill that exited 0 with no registered value has an incomplete inventory
run_ci r2d FAKE_EMPTY_VALUES=1
closed r2d "$root/c-r2d/art" && [[ "$(first "$root/c-r2d/art")" == "FAIL: scanner error: the secret inventory could not be collected" ]] && r=ok || r=bad
check "R2d a drill that exited 0 with an empty values file is an inventory error, no marker, VERDICT only" "$r"
# R3a: the artifact directory cannot be made (a read-only parent, as ENOSPC): the job log says FAIL, never PASS
mkdir -p "$root/c-r3a/ro"
chmod 500 "$root/c-r3a/ro"
ART="$root/c-r3a/ro/art" run_ci r3a
chmod 700 "$root/c-r3a/ro"
[[ "$rc" -eq 1 ]] && grep -q '^FAIL: publishing: ' "$root/c-r3a/out" && ! grep -qx PASS "$root/c-r3a/out" && ! grep -qs 'scan_complete=true' "$root/c-r3a/gh" && r=ok || r=bad
check "R3a an artifact directory that cannot be made prints FAIL: publishing, not PASS, no marker" "$r"
# R3b: VERDICT cannot be written after the copies: the job log says FAIL, the copies are not left behind
run_ci r3b PATH="$fakepath" FAKE_CP_VERDICT_DIR=1
closed r3b "$root/c-r3b/art" && grep -q '^FAIL: publishing: ' "$root/c-r3b/out" && ! grep -qx PASS "$root/c-r3b/out" && r=ok || r=bad
check "R3b a VERDICT write that fails after the copies prints FAIL: publishing, not PASS, VERDICT only" "$r"
# R3c: a copy that fails after a leak keeps the leak first and adds the publication failure
run_ci r3c PATH="$fakepath" FAKE_CP_FAIL_PUB=summary.txt FAKE_LEAK=1
closed r3c "$root/c-r3c/art" && [[ "$(first "$root/c-r3c/art")" == "FAIL: leak in console.txt" ]] && grep -q '^FAIL: publishing: ' "$root/c-r3c/art/VERDICT" && grep -qx 'FAIL: leak in console.txt' "$root/c-r3c/out" && grep -q '^FAIL: publishing: ' "$root/c-r3c/out" && r=ok || r=bad
check "R3c a copy failure after a leak reports the leak first and the publication failure after it" "$r"
# R3d: a cleanup that fails leaves no copied file in the upload directory and is reported
run_ci r3d PATH="$fakepath" FAKE_CP_FAIL_PUB=summary.txt FAKE_RM_FAIL_OUTSIDE=1
closed r3d "$root/c-r3d/art" && grep -qx 'FAIL: publishing: removing the private publication directory failed' "$root/c-r3d/out" && r=ok || r=bad
check "R3d a failed cleanup leaves only the VERDICT in the upload directory and is reported" "$r"
# R4a: a staging copy that failed (an unreadable evidence file) is no complete scan, even when the files that arrived are clean
run_ci r4a FAKE_UNREADABLE=1
closed r4a "$root/c-r4a/art" && [[ "$(first "$root/c-r4a/art")" == "FAIL: copying into the staging directory failed for: evidence/unreadable.txt" ]] && r=ok || r=bad
check "R4a a failed staging copy is no complete scan: no marker, VERDICT only, the copy failure first" "$r"

# CHAOS-14980 item 1: DRILL_ARTIFACT_DIR and DRILL_DIR must not overlap (equal, nested, or the same path by ".." or a symlink).
# The check refuses before the drill runs (no evidence directory made) and no secrets file ends up under the artifact directory.
overlap_refused() { # case name, artifact dir (the drill dir of run_ci is $root/c-<case>/run)
  local c="$root/c-$1"
  [[ "$rc" -ne 0 ]] && grep -q 'overlap' "$c/out" && [[ ! -e "$c/run/evidence" ]] && ! grep -qs 'scan_complete=true' "$c/gh" &&
    [[ -z "$(find "$2" -name '*secrets*' 2>/dev/null)" ]]
}
ART="$root/c-o1/run" run_ci o1
overlap_refused o1 "$root/c-o1/run" && r=ok || r=bad
check "O1 an artifact directory equal to the drill directory is refused as an overlap before the drill runs" "$r"
ART="$root/c-o2/run/art" run_ci o2
overlap_refused o2 "$root/c-o2/run" && r=ok || r=bad
check "O2 an artifact directory inside the drill directory is refused as an overlap before the drill runs" "$r"
mkdir -p "$root/c-o3/run"
ART="$root/c-o3/run/../run" run_ci o3
overlap_refused o3 "$root/c-o3/run" && r=ok || r=bad
check "O3 an artifact directory that resolves to the drill directory by .. is refused as an overlap" "$r"
mkdir -p "$root/c-o4/run"
ln -s "$root/c-o4/run" "$root/c-o4/link"
ART="$root/c-o4/link" run_ci o4
overlap_refused o4 "$root/c-o4/run" && r=ok || r=bad
check "O4 an artifact directory that is a symlink to the drill directory is refused as an overlap" "$r"
mkdir -p "$root/c-o5/run"
ART="$root/c-o5/run-art" run_ci o5
[[ "$rc" -eq 0 && "$(cat "$root/c-o5/run-art/VERDICT" 2>/dev/null)" == PASS ]] && r=ok || r=bad
check "O5 a sibling directory whose name starts with the drill directory name is no overlap" "$r"

# CHAOS-14980 review V1 / V3: resolve_dir follows a symlinked parent physically before "..", and squeezes repeated separators
rd_fn="$(awk '/^resolve_dir\(\) \{/{p=1} p{print} p&&/^\}/{exit}' "$ci")"
[[ -n "$rd_fn" ]] || { echo "drill-auth-pitr_test: the resolve_dir() helper was not found" >&2; exit 1; }
eval "$rd_fn"
rdt="$root/rd"
mkdir -p "$rdt/physical/child"
ln -s "$rdt/physical/child" "$rdt/alias"
want_v1="$(resolve_dir "$rdt/physical/run")/art"
got_v1="$(resolve_dir "$rdt/alias/../run/art")" || got_v1=""
[[ -n "$got_v1" && "$got_v1" == "$want_v1" ]] && r=ok || r=bad
check "V1 a missing path under a symlinked parent's .. resolves physically (inside the drill directory)" "$r"
want_v3="$(resolve_dir "$rdt")/drill-runs/today"
got_v3="$(resolve_dir "$rdt/drill-runs//today")" || got_v3=""
[[ -n "$got_v3" && "$got_v3" == "$want_v3" ]] && r=ok || r=bad
check "V3 repeated separators in a missing tail resolve like single ones" "$r"

# CHAOS-15258 V2 / V4: a dangling link or link loop in the missing tail, and a name ending in a newline, cannot be resolved
rdt2="$root/rd2"
mkdir -p "$rdt2/real"
tmpf="$rdt2/out"
resolve_dir "$rdt2/real/missing/deep" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -eq 0 && "$(cat "$tmpf")" == "$(resolve_dir "$rdt2/real")/missing/deep" ]] && r=ok || r=bad
check "CHAOS-15258 control: a plain missing tail under a real directory still resolves" "$r"
ln -s "$rdt2/real" "$rdt2/reallink"
resolve_dir "$rdt2/reallink/missing" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -eq 0 && "$(cat "$tmpf")" == "$(resolve_dir "$rdt2/real")/missing" ]] && r=ok || r=bad
check "CHAOS-15258 control: a symlinked existing ancestor still resolves physically" "$r"
ln -s "$rdt2/drill" "$rdt2/lnk"
resolve_dir "$rdt2/lnk/art" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -ne 0 ]] && r=ok || r=bad
check "CHAOS-15258 V2a a dangling symlink in the missing tail is not resolvable" "$r"
ln -s "$rdt2/loop" "$rdt2/loop"
resolve_dir "$rdt2/loop/x" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -ne 0 ]] && r=ok || r=bad
check "CHAOS-15258 V2b a symlink loop in the missing tail is not resolvable" "$r"
mkdir -p "$root/c-v2c"
ln -s "$root/c-v2c/drill" "$root/c-v2c/lnk"
ART="$root/c-v2c/lnk/art" run_ci v2c DRILL_DIR="$root/c-v2c/drill"
[[ "$rc" -ne 0 ]] && grep -q 'cannot resolve' "$root/c-v2c/out" && [[ ! -e "$root/c-v2c/drill/evidence" ]] && ! grep -qs 'scan_complete=true' "$root/c-v2c/gh" && r=ok || r=bad
check "CHAOS-15258 V2c an artifact directory under a link to a missing drill directory is refused as unresolvable" "$r"
nlp="$rdt2/x"$'\n'
resolve_dir "$nlp" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -ne 0 ]] && r=ok || r=bad
check "CHAOS-15258 V4a a missing name ending in a newline is not resolvable" "$r"
mkdir -p "$rdt2/nl"$'\n'
ln -s "$rdt2/nl"$'\n' "$rdt2/nlink"
resolve_dir "$rdt2/nlink/x" >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -ne 0 ]] && r=ok || r=bad
check "CHAOS-15258 V4b an existing ancestor whose physical name ends in a newline is not resolvable" "$r"
mkdir -p "$root/c-v4c"
ART="$root/c-v4c/x"$'\n' run_ci v4c DRILL_DIR="$root/c-v4c/x"
[[ "$rc" -ne 0 ]] && grep -q 'cannot resolve' "$root/c-v4c/out" && ! grep -q 'overlap' "$root/c-v4c/out" && ! grep -qs 'scan_complete=true' "$root/c-v4c/gh" && r=ok || r=bad
check "CHAOS-15258 V4c an artifact directory ending in a newline is refused as unresolvable, not as an overlap" "$r"
mkdir -p "$rdt2/realdir"
ln -s "$rdt2/realdir" "$rdt2/nlname"$'\n'
resolve_dir "$rdt2/nlname"$'\n' >"$tmpf" && rc=0 || rc=$?
[[ "$rc" -ne 0 ]] && r=ok || r=bad
check "CHAOS-15258 V4d an existing link whose name ends in a newline is not resolvable" "$r"
mkdir -p "$root/c-v4e/realart"
ln -s "$root/c-v4e/realart" "$root/c-v4e/art"$'\n'
ART="$root/c-v4e/art"$'\n' run_ci v4e
[[ "$rc" -ne 0 ]] && grep -q 'cannot resolve' "$root/c-v4e/out" && [[ ! -e "$root/c-v4e/run/evidence" ]] && ! grep -qs 'scan_complete=true' "$root/c-v4e/gh" && r=ok || r=bad
check "CHAOS-15258 V4e an artifact path through a link whose name ends in a newline is refused as unresolvable" "$r"

# CHAOS-14980 item 2: a repeated member of the attempt json (jq keeps the last value) is refused before the value checks
mkfix dupkey_attempts "$good_result" "$good_pw" '{"attempts":[{"name":"auth-new"},{"name":"auth-old"}],"attempts":[{"name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":1}'
[[ "$(verdict_of dupkey_attempts 0)" == FAIL*"must be one object"*rc=1 ]] && r=ok || r=bad
check "D1 the verdict is FAIL when attempts is repeated and the last value is the good one" "$r"
mkfix dupkey_hash "$good_result" "$good_pw" '{"attempts":[{"name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":0,"hash_null_rows":1}'
[[ "$(verdict_of dupkey_hash 0)" == FAIL*"must be one object"*rc=1 ]] && r=ok || r=bad
check "D2 the verdict is FAIL when hash_null_rows is repeated and the last value is the good one" "$r"
mkfix dupkey_name "$good_result" "$good_pw" '{"attempts":[{"name":"auth-x","name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":1}'
[[ "$(verdict_of dupkey_name 0)" == FAIL*"must be one object"*rc=1 ]] && r=ok || r=bad
check "D3 the verdict is FAIL when a name member inside an attempt is repeated" "$r"
mkfix dupkey_shape "$good_result" "$good_pw" '{"attempts":{"x":1},"attempts":[{"name":"auth-old"},{"name":"auth-new"}],"hash_null_rows":1}'
[[ "$(verdict_of dupkey_shape 0)" == FAIL*"must be one object"*rc=1 ]] && r=ok || r=bad
check "D4 the verdict is FAIL when a repeated member holds a different shape each time" "$r"

[[ "$fails" -eq 0 ]] || { echo "drill-auth-pitr_test: $fails failure(s)" >&2; exit 1; }
echo "drill-auth-pitr_test: ok"
