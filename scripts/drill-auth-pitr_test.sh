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
  (source "$ci"; printf '%s' "${!1}")
}
[[ "$(verdict_of r2 0)" == *"FAIL: the console has no exact line: $(want_of want_result)|"* ]] && r=ok || r=bad
check "the FAIL reason for the result line prints the wanted line from want_result" "$r"
[[ "$(verdict_of pw2 0)" == *"FAIL: the console has no exact line: $(want_of want_password)|"* ]] && r=ok || r=bad
check "the FAIL reason for the password line prints the wanted line from want_password" "$r"
mkfix hashreason "$good_result" "$good_pw" '{"attempts":[1,2],"hash_null_rows":3}'
[[ "$(verdict_of hashreason 0)" == *"attempts=$(want_of want_attempts) and hash_null_rows=$(want_of want_hash_null)|"* ]] && r=ok || r=bad
check "the FAIL reason for the evidence names the wanted attempts and hash_null_rows from their variables" "$r"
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
if [ -n "\${DRILL_LEAK_VALUES_FILE:-}" ]; then printf '%s\n' 'fake-pg-password-0123456789ab' >"\$DRILL_LEAK_VALUES_FILE"; fi
if [ "\${FAKE_LEAK:-}" = 1 ]; then printf '%s\n' 'leaked fake-pg-password-0123456789ab'; fi
printf '%s\n%s\n' '$good_result' '$good_pw'
exit "\${FAKE_RC:-0}"
FAKE
chmod 755 "$root/fakedrill.sh"
rc=0
DRILL_SCRIPT="$root/fakedrill.sh" DRILL_DIR="$root/run1" DRILL_ARTIFACT_DIR="$root/art1" bash "$ci" >"$root/out1" 2>&1 || rc=$?
[[ "$rc" -eq 0 && "$(cat "$root/art1/VERDICT")" == PASS && -f "$root/art1/console.txt" && -f "$root/art1/evidence/summary.txt" && ! -e "$root/art1/evidence/drill-password-secrets.json" ]] && r=ok || r=bad
check "the CI script passes on a good run and keeps no secrets file" "$r"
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

[[ "$fails" -eq 0 ]] || { echo "drill-auth-pitr_test: $fails failure(s)" >&2; exit 1; }
echo "drill-auth-pitr_test: ok"
