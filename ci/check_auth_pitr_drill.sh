#!/usr/bin/env bash
# ci/check_auth_pitr_drill.sh -- run the fenced auth PITR drill (scripts/drill-auth-pitr.sh) on a CI runner and decide a verdict.
#
# Needs DRILL_DIR (a new directory the drill fills) and DRILL_ARTIFACT_DIR (what the job uploads). Copies the console and the
# evidence result files into DRILL_ARTIFACT_DIR (never a *secrets* file) and writes VERDICT there: PASS, or FAIL with the
# reason. Exits 0 only on PASS, so a red drill is a red job. The drill console goes to a file only. The artifact directory is
# scanned for a drill secret value, a DSN with a password and a JWT: a file with a hit is removed and the run prints only
# "FAIL: leak in <file>" lines (the job log of a public repository must not carry a value); a clean console is then printed
# to the job log. DRILL_SCRIPT replaces the drill for the test of this script.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
want_result='DRILL RESULT: PASS (b revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=2)'
want_password='AUTH PASSWORD on the restored copy: old password accepted=0 of 1, new password accepted=0 of 1 (fenced must be 0 and 0; the unfenced baseline shows the gap)'
want_attempts=2
want_hash_null=1

# leak_shapes: a JWT, and a postgres DSN that carries a password.
leak_shapes='eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.|postgres(ql)?://[^[:space:]/@]+:[^[:space:]@]+@'

# leak_values writes the secret values to look for into a 0600 file (never echoed, never in argv): the values the drill
# wrote to its own file (the Postgres passwords) and the values of every *secrets*.json of the evidence directory, except
# the identifiers and names that are not secret.
leak_values() { # output file, the drill's own values file (may be missing), evidence directory
  local out="$1" extra="$2" evidence="$3" f
  : >"$out"
  chmod 600 "$out"
  if [[ -f "$extra" ]]; then grep -v '^$' -- "$extra" >>"$out" || true; fi
  for f in "$evidence"/*secrets*.json; do
    [[ -f "$f" ]] || continue
    jq -r '.. | objects | to_entries[] | select(.key | IN("email", "principal_id", "credential_id", "name") | not) | .value | strings | select(length >= 12)' "$f" >>"$out" 2>/dev/null || true
  done
}

# leak_scan prints the relative name of every file under a directory that holds a listed value or a secret shape, and returns
# 1 when there is one. It never prints a line of a file.
leak_scan() { # directory, values file
  local dir="$1" values="$2" f hit=0
  while IFS= read -r -d '' f; do
    if { [[ -s "$values" ]] && grep -qF -f "$values" -- "$f"; } || grep -qE -- "$leak_shapes" "$f"; then
      echo "${f#"$dir"/}"
      hit=1
    fi
  done < <(find "$dir" -type f -print0)
  return "$hit"
}

# drill_verdict prints PASS, or FAIL and the reason, and returns 0 only for PASS.
drill_verdict() { # drill exit status, console file, evidence directory
  local rc="$1" console="$2" evidence="$3"
  if [[ "$rc" != 0 ]]; then
    echo "FAIL: the drill exited $rc"
    return 1
  fi
  if ! grep -Fxq -- "$want_result" "$console"; then
    echo "FAIL: the console has no exact line: $want_result"
    return 1
  fi
  if ! grep -Fxq -- "$want_password" "$console"; then
    echo "FAIL: the console has no exact line: $want_password"
    return 1
  fi
  if ! jq -e --argjson attempts "$want_attempts" --argjson hash_null "$want_hash_null" '(.attempts | length) == $attempts and .hash_null_rows == $hash_null' "$evidence/attempt-password-T-pitr.json" >/dev/null 2>&1; then
    echo "FAIL: attempt-password-T-pitr.json does not show attempts=$want_attempts and hash_null_rows=$want_hash_null"
    return 1
  fi
  echo PASS
}

main() {
  : "${DRILL_DIR:?set DRILL_DIR to a new directory for the drill data and evidence}"
  : "${DRILL_ARTIFACT_DIR:?set DRILL_ARTIFACT_DIR to the directory the job uploads}"
  local drill_script="${DRILL_SCRIPT:-$here/../scripts/drill-auth-pitr.sh}" rc f verdict extra vals hits name
  mkdir -p "$DRILL_ARTIFACT_DIR/evidence"
  extra="$(mktemp)"
  vals="$(mktemp)"
  export DRILL_LEAK_VALUES_FILE="$extra"
  set +e
  bash "$drill_script" >"$DRILL_ARTIFACT_DIR/console.txt" 2>&1
  rc=$?
  set -e
  for f in "$DRILL_DIR"/evidence/*.txt "$DRILL_DIR"/evidence/*.json "$DRILL_DIR"/evidence/drill.log; do
    [[ -f "$f" ]] || continue
    case "${f##*/}" in
    *secrets*) continue ;;
    esac
    cp -- "$f" "$DRILL_ARTIFACT_DIR/evidence/"
  done
  if verdict="$(drill_verdict "$rc" "$DRILL_ARTIFACT_DIR/console.txt" "$DRILL_ARTIFACT_DIR/evidence")"; then
    rc=0
  else
    rc=1
  fi
  leak_values "$vals" "$extra" "$DRILL_DIR/evidence"
  if ! hits="$(leak_scan "$DRILL_ARTIFACT_DIR" "$vals")"; then
    while IFS= read -r name; do
      rm -f -- "$DRILL_ARTIFACT_DIR/$name"
    done <<<"$hits"
    verdict="$(while IFS= read -r name; do printf 'FAIL: leak in %s\n' "$name"; done <<<"$hits")"
    rc=1
  elif [[ -f "$DRILL_ARTIFACT_DIR/console.txt" ]]; then
    cat -- "$DRILL_ARTIFACT_DIR/console.txt"
  fi
  rm -f -- "$extra" "$vals"
  printf '%s\n' "$verdict" | tee "$DRILL_ARTIFACT_DIR/VERDICT"
  return "$rc"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main
fi
