#!/usr/bin/env bash
# ci/check_auth_pitr_drill.sh -- run the fenced auth PITR drill (scripts/drill-auth-pitr.sh) on a CI runner and decide a verdict.
#
# Needs DRILL_DIR (a new directory the drill fills) and DRILL_ARTIFACT_DIR (a fresh, empty directory the job uploads; a
# non-empty one is refused). The drill console goes to a private work directory, never to the job log and never to the upload
# directory. The console and the evidence result files (never a *secrets* file) are staged, the stage is scanned for a drill
# secret value, a DSN with a password, a keyword or query password and a JWT, and only the clean files and the VERDICT are
# copied into DRILL_ARTIFACT_DIR. A file with a hit, or one the scanner could not read, is dropped: the run prints only
# "FAIL: leak in <file>" or "FAIL: scanner error on <file>" lines (the job log of a public repository must not carry a value).
# A clean console is then printed to the job log. Exits 0 only on PASS, so a red drill is a red job; every path after the drill
# ends in a VERDICT. A scan that could not finish (a listing, a read or the secret inventory failed) publishes nothing but the
# VERDICT and sets no marker; a complete scan publishes only the files it cleared and, when GITHUB_OUTPUT is set, writes
# scan_complete=true there: the workflow uploads only then. DRILL_SCRIPT replaces the drill for the test of this script.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
want_result='DRILL RESULT: PASS (b revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=1)'
want_password='AUTH PASSWORD on the restored copy: old password accepted=0 of 1, new password accepted=0 of 1 (fenced must be 0 and 0; the unfenced baseline shows the gap)'
want_attempt_names='["auth-old","auth-new"]'
want_hash_null=1

# leak_shapes: a JWT (any claims segment), a postgres DSN that carries a password, and a password= keyword or query value.
leak_shapes='eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]{8,}\.|postgres(ql)?://[^[:space:]/@]+:[^[:space:]@]+@|(^|[^A-Za-z0-9_])password[[:space:]]*=[[:space:]]*[^[:space:]&;]'

# leak_values writes the secret values to look for into a 0600 file (never echoed, never in argv): the values the drill
# wrote to its own file (the Postgres passwords) and the values of every *secrets*.json of the evidence directory, except
# the identifiers and names that are not secret. Any failure to read or parse an input is a failure of the inventory (status 1):
# a scan that does not know every secret has not checked anything.
leak_values() { # output file, the drill's own values file (may be missing), evidence directory
  local out="$1" extra="$2" evidence="$3" f rc
  : >"$out" || return 1
  chmod 600 "$out" || return 1
  if [[ -e "$extra" ]]; then
    grep -v '^$' -- "$extra" >>"$out"
    rc=$?
    [[ "$rc" -le 1 ]] || return 1
  fi
  for f in "$evidence"/*secrets*.json; do
    [[ -e "$f" ]] || continue
    jq -r '.. | objects | to_entries[] | select(.key | IN("email", "principal_id", "credential_id", "name") | not) | .value | strings | select(length >= 12)' "$f" >>"$out" || return 1
  done
  return 0
}

# leak_scan prints the relative name of every file under a directory that holds a listed value or a secret shape, and
# returns 1 when there is one. A file or a listing the scanner could not read prints "FAIL: scanner error on <name>" on stderr
# and the status is 2 (an unreadable file is never a clean one). With a third argument it writes there, NUL-separated, the
# name of every file a COMPLETE scan found clean: only those files may be published. It never prints a line of a file.
leak_scan() { # directory, values file, optional file for the names cleared
  local dir="$1" values="$2" cleared="${3:-}" f rel hit=0 err=0 rc list found
  if [[ -n "$cleared" ]] && ! : >"$cleared"; then
    echo "FAIL: scanner error on the cleared list" >&2
    return 2
  fi
  if ! list="$(mktemp "/proc/drill-plant/list.XXXXXX")"; then
    echo "FAIL: scanner error on the file list" >&2
    return 2
  fi
  if ! find "$dir" -type f -print0 >"$list"; then
    echo "FAIL: scanner error on the file list" >&2
    rm -f -- "$list"
    return 2
  fi
  while IFS= read -r -d '' f; do
    rel="${f#"$dir"/}"
    found=0
    if [[ -s "$values" ]]; then
      grep -qF -f "$values" -- "$f" 2>/dev/null
      rc=$?
      if [[ "$rc" -eq 0 ]]; then found=1; elif [[ "$rc" -ne 1 ]]; then echo "FAIL: scanner error on $rel" >&2; err=1; continue; fi
    fi
    if [[ "$found" -eq 0 ]]; then
      grep -qE -- "$leak_shapes" "$f" 2>/dev/null
      rc=$?
      if [[ "$rc" -eq 0 ]]; then found=1; elif [[ "$rc" -ne 1 ]]; then echo "FAIL: scanner error on $rel" >&2; err=1; continue; fi
    fi
    if [[ "$found" -eq 1 ]]; then
      echo "$rel"
      hit=1
    elif [[ -n "$cleared" ]] && ! printf '%s\0' "$rel" >>"$cleared"; then
      echo "FAIL: scanner error on the cleared list" >&2
      err=1
    fi
  done <"$list"
  rm -f -- "$list"
  [[ "$err" -eq 0 ]] || return 2
  return "$hit"
}

# drill_verdict prints PASS, or FAIL and the reason, and returns 0 only for PASS. It fails closed: each wanted console line
# exactly once and no other line of its kind, the evidence file exactly one object with the ordered attempts and the count.
drill_verdict() { # drill exit status, console file, evidence directory
  local rc="$1" console="$2" evidence="$3" exact total
  if [[ "$rc" != 0 ]]; then
    echo "FAIL: the drill exited $rc"
    return 1
  fi
  exact="$(grep -Fxc -- "$want_result" "$console" 2>/dev/null)"
  total="$(grep -c '^DRILL RESULT:' "$console" 2>/dev/null)"
  if [[ "${exact:-0}" -eq 0 ]]; then
    echo "FAIL: the console has no exact line: $want_result"
    return 1
  fi
  if [[ "${exact:-0}" -ne 1 || "${total:-0}" -ne 1 ]]; then
    echo "FAIL: the console has other or repeated DRILL RESULT lines, want exactly this one: $want_result"
    return 1
  fi
  exact="$(grep -Fxc -- "$want_password" "$console" 2>/dev/null)"
  total="$(grep -c '^AUTH PASSWORD' "$console" 2>/dev/null)"
  if [[ "${exact:-0}" -eq 0 ]]; then
    echo "FAIL: the console has no exact line: $want_password"
    return 1
  fi
  if [[ "${exact:-0}" -ne 1 || "${total:-0}" -ne 1 ]]; then
    echo "FAIL: the console has other or repeated AUTH PASSWORD lines, want exactly this one: $want_password"
    return 1
  fi
  if ! jq -s -e --argjson names "$want_attempt_names" --argjson hash_null "$want_hash_null" '
    length == 1 and (.[0] | type) == "object"
    and (.[0].attempts | type) == "array" and (.[0].attempts | map(type)) == ["object", "object"]
    and (.[0].attempts | map(.name)) == $names
    and (.[0].hash_null_rows | type) == "number" and .[0].hash_null_rows == $hash_null' "$evidence/attempt-password-T-pitr.json" >/dev/null 2>&1; then
    echo "FAIL: attempt-password-T-pitr.json must be one object with attempts named $want_attempt_names in order and hash_null_rows=$want_hash_null"
    return 1
  fi
  echo PASS
}

main() {
  : "${DRILL_DIR:?set DRILL_DIR to a new directory for the drill data and evidence}"
  : "${DRILL_ARTIFACT_DIR:?set DRILL_ARTIFACT_DIR to a fresh directory the job uploads}"
  local drill_script="${DRILL_SCRIPT:-$here/../scripts/drill-auth-pitr.sh}"
  local rc work stage console extra vals scan_err cleared f name rel hits scan_rc verdict verdict_rc=0 copy_failed=""
  local scan_state=failed inventory_failed=0
  if [[ -e "$DRILL_ARTIFACT_DIR" && -n "$(ls -A "$DRILL_ARTIFACT_DIR" 2>/dev/null)" ]]; then
    echo "FAIL: $DRILL_ARTIFACT_DIR is not empty: the artifact directory is fresh for each run"
    return 1
  fi
  if ! work="$(mktemp -d)"; then
    echo "FAIL: cannot make a private work directory"
    return 1
  fi
  stage="$work/stage"
  console="$work/console.txt"
  extra="$work/leak-extra"
  vals="$work/leak-vals"
  scan_err="$work/scan-err"
  cleared="$work/cleared"
  mkdir -p "$stage/evidence"
  export DRILL_LEAK_VALUES_FILE="$extra"
  bash "$drill_script" >"$console" 2>&1
  rc=$?
  cp -- "$console" "$stage/console.txt" 2>/dev/null || copy_failed="$copy_failed console.txt"
  for f in "$DRILL_DIR"/evidence/*.txt "$DRILL_DIR"/evidence/*.json "$DRILL_DIR"/evidence/drill.log; do
    [[ -f "$f" ]] || continue
    case "${f##*/}" in
    *secrets*) continue ;;
    esac
    cp -- "$f" "$stage/evidence/" 2>/dev/null || copy_failed="$copy_failed evidence/${f##*/}"
  done
  if [[ -n "$copy_failed" ]]; then
    verdict="FAIL: copying into the staging directory failed for:$copy_failed"
    verdict_rc=1
  elif verdict="$(drill_verdict "$rc" "$stage/console.txt" "$stage/evidence")"; then
    :
  else
    verdict_rc=1
  fi
  # a drill that failed before it made its passwords has no values file; a drill that exited 0 must have one
  if [[ ! -e "$extra" ]]; then
    if [[ "$rc" -eq 0 ]]; then inventory_failed=1; else : >"$extra" || inventory_failed=1; fi
  fi
  if [[ "$inventory_failed" -eq 1 ]] || ! leak_values "$vals" "$extra" "$DRILL_DIR/evidence"; then
    verdict="FAIL: scanner error: the secret inventory could not be collected"
    verdict_rc=1
  else
    hits="$(leak_scan "$stage" "$vals" "$cleared" 2>"$scan_err")"
    scan_rc=$?
    if [[ "$scan_rc" -eq 0 ]]; then
      scan_state=complete
      if [[ -f "$stage/console.txt" ]]; then cat -- "$stage/console.txt"; fi
    elif [[ "$scan_rc" -eq 1 ]]; then
      scan_state=complete
      verdict="$(while IFS= read -r name; do [[ -n "$name" ]] && printf 'FAIL: leak in %s\n' "$name"; done <<<"$hits")"
      verdict_rc=1
    else
      verdict="$(grep '^FAIL: ' -- "$scan_err" 2>/dev/null)"
      [[ -n "$verdict" ]] || verdict="FAIL: scanner error (status $scan_rc)"
      verdict_rc=1
    fi
  fi
  # only the files a complete scan cleared, and the VERDICT, reach the upload directory
  if ! mkdir -p "$DRILL_ARTIFACT_DIR"; then
    scan_state=failed
  elif [[ "$scan_state" == complete ]]; then
    while IFS= read -r -d '' rel; do
      { mkdir -p "$DRILL_ARTIFACT_DIR/$(dirname -- "$rel")" && cp -- "$stage/$rel" "$DRILL_ARTIFACT_DIR/$rel"; } || scan_state=failed
    done <"$cleared"
  fi
  if [[ "$scan_state" == failed && -d "$DRILL_ARTIFACT_DIR" ]]; then
    rm -rf -- "${DRILL_ARTIFACT_DIR:?}"/* 2>/dev/null
    case "$verdict" in
    FAIL*) ;;
    *) verdict="FAIL: publishing the cleared files into the artifact directory failed" ;;
    esac
    verdict_rc=1
  fi
  printf '%s\n' "$verdict" >"$DRILL_ARTIFACT_DIR/VERDICT" 2>/dev/null || { scan_state=failed; verdict_rc=1; }
  printf '%s\n' "$verdict"
  if [[ "$scan_state" == complete && -n "${GITHUB_OUTPUT:-}" ]]; then
    printf 'scan_complete=true\n' >>"$GITHUB_OUTPUT" || verdict_rc=1
  fi
  rm -rf -- "$work"
  return "$verdict_rc"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main
fi
