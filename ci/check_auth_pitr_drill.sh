#!/usr/bin/env bash
# ci/check_auth_pitr_drill.sh -- run the fenced auth PITR drill (scripts/drill-auth-pitr.sh) on a CI runner and decide a verdict.
#
# Needs DRILL_DIR (a new directory the drill fills) and DRILL_ARTIFACT_DIR (a fresh, empty directory the job uploads; a
# non-empty one is refused). The two resolved physical paths (symlinks and ".." followed) must not overlap: equal or nested
# paths are refused before the drill runs. A path that cannot be resolved (a dangling link or loop, or a newline in the name) is refused too.
# The drill console goes to a private work directory, never to the job log and never to the upload
# directory. The console and the evidence result files (never a *secrets* file) are staged, the stage is scanned for a drill
# secret value, a DSN with a password, a keyword or query password and a JWT, and only the clean files and the VERDICT are
# copied into DRILL_ARTIFACT_DIR. A file with a hit, or one the scanner could not read, is dropped: the run prints only
# "FAIL: leak in <file>" or "FAIL: scanner error on <file>" lines (the job log of a public repository must not carry a value).
# A clean console is then printed to the job log. Exits 0 only on PASS, so a red drill is a red job; every path after the drill
# ends in a VERDICT. A scan that could not finish (a failed staging copy, a listing or a read not done to its end, the
# diagnostics file, or a secret inventory that is empty or incomplete) publishes nothing but the VERDICT and sets no marker;
# a complete scan publishes only the files it cleared. The publication (cleared files and VERDICT) is assembled in a private
# sibling of DRILL_ARTIFACT_DIR and
# committed by one rename; a failed write, copy, rename or cleanup adds a "FAIL: publishing: ..." line after any earlier FAIL and
# sets no marker. Only a complete scan with a committed publication writes scan_complete=true to GITHUB_OUTPUT (when set): the
# workflow uploads only then. DRILL_SCRIPT replaces the drill for the test of this script.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
want_result='DRILL RESULT: PASS (b revokes-after-T-back=0, c reissued-different=0, p passwords-after-T-back=0, r reset-required=1)'
want_password='AUTH PASSWORD on the restored copy: old password accepted=0 of 1, new password accepted=0 of 1 (fenced must be 0 and 0; the unfenced baseline shows the gap)'
want_attempt_names='["auth-old","auth-new"]'
want_hash_null=1

# leak_shapes: a JWT (at a token boundary: the start of a line, a character outside [A-Za-z0-9_-], a JSON escape \n \r \t \b \f or \uXXXX, or a percent-encoded byte; a header that starts with an encoded { or with 0 to 2 space, tab, LF or CR bytes before {, then 0 to 2 of them and a quote (the 3-character starts are enumerated from the base64 encoding of every such run), any claims segment of 3 or more characters, also one padded with spaces after the dot), a postgres DSN that carries a password, and a password= keyword or query value in any case and with any prefix (PGPASSWORD=, db_password=); any non-space first value character counts (fail closed), also ; and &.
leak_shapes='(^|[^A-Za-z0-9_-]|\\[nrtbf]|\\u[0-9A-Fa-f]{4}|%[0-9A-Fa-f]{2})(e(w[0ko]|y[AJ])|I(A[1lp]|CB|Hs)|C(Q[1lp]|g[1lp]|SB|iB|Xs|ns)|D(Q[1lp]|SB|Xs))[A-Za-z0-9_-]*\.[[:space:]]*[A-Za-z0-9_-]{3,}\.|postgres(ql)?://[^[:space:]/@]+:[^[:space:]@]+@|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd][[:space:]]*=[[:space:]]*[^[:space:]]'

# end_record closes every private NUL list: a reader that did not reach it stopped early (a read error looks like EOF to read).
# A path record always starts with its directory and "/", so this record is never a path.
end_record=':end'

# leak_jq (CHAOS-14970) lists every string of a *secrets*.json document at any depth, array elements included, except a string
# held under the key email, principal_id, credential_id or name (identifiers and names, not secrets). The rule is "every other
# non-empty string is a secret, at any length": the drill writes only drill-made secrets (attempt-secrets.json: value;
# drill-password-secrets.json: old, new) beside those four keys, so no short non-secret field exists to false-positive, and a
# future secret of any length or shape is covered without a list of its key. A key of the four that holds an object or an array
# is still searched (fail closed). The empty string is dropped: an empty line in the values file would match every file. A string holding a newline or a carriage return is split on them and only fragments of 4 or more characters are kept (a 1-3 character fragment would match almost every file).
# shellcheck disable=SC2016 # a jq program, not shell text
leak_jq='def vals: if type == "object" then to_entries[] | (.key | IN("email", "principal_id", "credential_id", "name")) as $skip | .value | if $skip and type == "string" then empty else vals end elif type == "array" then .[] | vals elif type == "string" then (if test("[\r\n]") then [splits("[\r\n]+")][] | select(length >= 4) else select(length > 0) end) else empty end;
  if length != 1 then error("want exactly one JSON document") else .[0] | vals end'

# leak_values writes the secret values to look for into a 0600 file (never echoed, never in argv): the values the drill
# wrote to its own file (the Postgres passwords) and the values of every *secrets*.json of the evidence directory, except
# the identifiers and names that are not secret. Any failure to read, list or parse an input is a failure of the inventory
# (status 1): a scan that does not know every secret has not checked anything. Each *secrets*.json must hold exactly one JSON
# document (a 0-byte file is an error). With a drill exit status of 0 as the fourth argument the inventory must also hold a value
# from the drill's values file and a value from drill-password-secrets.json.
leak_values() { # output file, the drill's own values file (may be missing), evidence directory, optional drill exit status
  local out="$1" extra="$2" evidence="$3" drill_rc="${4:-}" list="$1.files" f rc before after n_extra=0 n_pw=0 saw_end=0
  : >"$out" || return 1
  chmod 600 "$out" || return 1
  if [[ -e "$extra" ]]; then
    grep -v '^$' -- "$extra" >>"$out"
    rc=$?
    [[ "$rc" -le 1 ]] || return 1
    n_extra="$(grep -c . -- "$out")"
    [[ "$?" -le 1 ]] || return 1
  fi
  if [[ -d "$evidence" ]]; then
    find "$evidence" -maxdepth 1 -type f -name '*secrets*.json' -print0 >"$list" || return 1
    printf '%s\0' "$end_record" >>"$list" || return 1
    while IFS= read -r -d '' f; do
      if [[ "$f" == "$end_record" ]]; then
        saw_end=1
        break
      fi
      [[ "$f" == "$evidence"/* ]] || return 1
      before="$(wc -l <"$out")" || return 1
      jq -r -s "$leak_jq" "$f" >>"$out" || return 1
      after="$(wc -l <"$out")" || return 1
      if [[ "${f##*/}" == drill-password-secrets.json ]]; then n_pw=$((after - before)); fi
    done <"$list"
    rm -f -- "$list" || return 1
    [[ "$saw_end" -eq 1 ]] || return 1
  elif [[ "$drill_rc" == 0 ]]; then
    return 1
  fi
  if [[ "$drill_rc" == 0 ]] && ((n_extra < 1 || n_pw < 1)); then
    return 1
  fi
  return 0
}

# leak_scan prints the relative name of every file under a directory that holds a listed value or a secret shape, and
# returns 1 when there is one. A file, a listing or a values file the scanner could not read prints "FAIL: scanner error on
# <name>" on stderr and the status is 2 (an unreadable file is never a clean one; a listing not read to its end record is not a
# complete walk). With a third argument it writes there, NUL-separated, the name of every file a COMPLETE scan found clean and
# then the end record: only those files may be published. It never prints a line of a file.
leak_scan() { # directory, values file, optional file for the names cleared
  local dir="$1" values="$2" cleared="${3:-}" f rel hit=0 err=0 rc list found nvals saw_end=0
  if [[ -n "$cleared" ]] && ! : >"$cleared"; then
    echo "FAIL: scanner error on the cleared list" >&2
    return 2
  fi
  nvals="$(grep -c . -- "$values" 2>/dev/null)"
  if [[ "$?" -gt 1 ]]; then
    echo "FAIL: scanner error on the values file" >&2
    return 2
  fi
  if ! list="$(mktemp "$dir.list.XXXXXX")"; then
    echo "FAIL: scanner error on the file list" >&2
    return 2
  fi
  if ! find "$dir" -type f -print0 >"$list" || ! printf '%s\0' "$end_record" >>"$list"; then
    echo "FAIL: scanner error on the file list" >&2
    rm -f -- "$list"
    return 2
  fi
  while IFS= read -r -d '' f; do
    if [[ "$f" == "$end_record" ]]; then
      saw_end=1
      break
    fi
    [[ "$f" == "$dir"/* ]] || break
    rel="${f#"$dir"/}"
    found=0
    if [[ "$nvals" -gt 0 ]]; then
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
  if [[ "$saw_end" -ne 1 ]]; then
    echo "FAIL: scanner error on the file list" >&2
    err=1
  fi
  if ! rm -f -- "$list"; then
    echo "FAIL: scanner error on the file list" >&2
    err=1
  fi
  if [[ "$err" -eq 0 && -n "$cleared" ]] && ! printf '%s\0' "$end_record" >>"$cleared"; then
    echo "FAIL: scanner error on the cleared list" >&2
    err=1
  fi
  [[ "$err" -eq 0 ]] || return 2
  return "$hit"
}

# publish_cleared copies every name of a cleared list from the stage into a directory. Status 2: the list was not read to
# its end record; status 1: a copy failed.
publish_cleared() { # stage directory, cleared list, destination directory
  local stage="$1" cleared="$2" dest="$3" rel saw_end=0
  while IFS= read -r -d '' rel; do
    if [[ "$rel" == "$end_record" ]]; then
      saw_end=1
      break
    fi
    { mkdir -p -- "$dest/$(dirname -- "$rel")" && cp -- "$stage/$rel" "$dest/$rel"; } || return 1
  done <"$cleared"
  [[ "$saw_end" -eq 1 ]] || return 2
}

# resolve_dir prints the physical path of a directory that may not exist yet: the deepest existing ancestor is resolved
# (symlinks included, physically: cd -P) and the missing names are appended; repeated separators count as one. A missing
# name of "." or ".." cannot be resolved: status 1. Neither can a dangling link or a link loop in the missing tail, nor a
# path that holds a newline (the given path or the resolved one).
resolve_dir() { # path
  local p="$1" tail="" base
  [[ -n "$p" ]] || return 1
  [[ "$p" != *$'\n'* ]] || return 1
  while [[ "$p" == *//* ]]; do p="${p//\/\//\/}"; done
  while [[ "$p" == */ && "$p" != "/" ]]; do p="${p%/}"; done
  while [[ "$p" != "/" && ! -e "$p" ]]; do
    base="${p##*/}"
    case "$base" in "" | . | ..) return 1 ;; esac
    if [[ -L "$p" ]]; then return 1; fi
    tail="/$base$tail"
    if [[ "$p" == */* ]]; then p="${p%/*}"; else p="."; fi
    [[ -n "$p" ]] || p="/"
  done
  p="$(cd -P -- "$p" 2>/dev/null && pwd -P && printf x)" || return 1
  p="${p%x}"
  p="${p%$'\n'}"
  [[ "$p" == "/" ]] && p=""
  [[ "$p$tail" != *$'\n'* ]] || return 1
  printf '%s\n' "$p$tail"
}

# paths_overlap returns 0 when two resolved paths are equal or one holds the other.
paths_overlap() { # resolved path a, resolved path b
  [[ "$1" == "$2" || "$1" == "$2"/* || "$2" == "$1"/* ]]
}

# has_repeated_member returns 0 when a JSON file repeats an object member name at any depth (jq keeps the last value of a
# repeated key, so a value check alone reads only that one), or holds more than one document. It walks the jq event stream:
# once a value is complete, no later event may sit at or under its path.
has_repeated_member() { # JSON file
  ! jq -n -e --stream '
    def under($a; $b): $b[0:($a | length)] == $a;
    reduce inputs as $e ({done: [], dup: false};
      if (.dup) then .
      elif ($e | length) == 2 then (if any(.done[]; under(.; $e[0])) then .dup = true else .done += [$e[0]] end)
      else .done += [$e[0][:-1]] end)
    | .dup | not' "$1" >/dev/null 2>&1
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
  if has_repeated_member "$evidence/attempt-password-T-pitr.json" || ! jq -s -e --argjson names "$want_attempt_names" --argjson hash_null "$want_hash_null" '
    length == 1 and (.[0] | type) == "object"
    and (.[0].attempts | type) == "array" and (.[0].attempts | map(type)) == ["object", "object"]
    and (.[0].attempts | map(.name)) == $names
    and (.[0].hash_null_rows | type) == "number" and .[0].hash_null_rows == $hash_null' "$evidence/attempt-password-T-pitr.json" >/dev/null 2>&1; then
    echo "FAIL: attempt-password-T-pitr.json must be one object (no repeated member name) with attempts named $want_attempt_names in order and hash_null_rows=$want_hash_null"
    return 1
  fi
  echo PASS
}

main() {
  : "${DRILL_DIR:?set DRILL_DIR to a new directory for the drill data and evidence}"
  : "${DRILL_ARTIFACT_DIR:?set DRILL_ARTIFACT_DIR to a fresh directory the job uploads}"
  local drill_script="${DRILL_SCRIPT:-$here/../scripts/drill-auth-pitr.sh}"
  local rc work stage console extra vals scan_err cleared f name hits scan_rc verdict verdict_rc=0 copy_failed="" copy_line=""
  local scan_state=failed inventory_failed=0 pub="" pub_rc pub_fails="" committed=0 art="${DRILL_ARTIFACT_DIR%/}"
  if [[ -e "$DRILL_ARTIFACT_DIR" && -n "$(ls -A "$DRILL_ARTIFACT_DIR" 2>/dev/null)" ]]; then
    echo "FAIL: $DRILL_ARTIFACT_DIR is not empty: the artifact directory is fresh for each run"
    return 1
  fi
  local res_drill res_art
  if ! res_drill="$(resolve_dir "$DRILL_DIR")" || ! res_art="$(resolve_dir "$art")"; then
    echo "FAIL: cannot resolve DRILL_DIR or DRILL_ARTIFACT_DIR to a physical path"
    return 1
  fi
  if paths_overlap "$res_drill" "$res_art"; then
    echo "FAIL: DRILL_DIR and DRILL_ARTIFACT_DIR overlap: the artifact directory must be outside the drill directory and must not hold it"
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
    copy_line="FAIL: copying into the staging directory failed for:$copy_failed"
    verdict="$copy_line"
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
  if [[ "$inventory_failed" -eq 1 ]] || ! leak_values "$vals" "$extra" "$DRILL_DIR/evidence" "$rc"; then
    verdict="FAIL: scanner error: the secret inventory could not be collected"
    verdict_rc=1
  elif ! : >"$scan_err"; then
    # a failed redirect of the scan would return 1 without a scan: never read that as a leak
    verdict="FAIL: scanner error on the scan diagnostics file"
    verdict_rc=1
  else
    hits="$(leak_scan "$stage" "$vals" "$cleared" 2>"$scan_err")"
    scan_rc=$?
    if [[ "$scan_rc" -eq 0 ]]; then
      scan_state=complete
      if [[ -f "$stage/console.txt" ]]; then cat -- "$stage/console.txt"; fi
    elif [[ "$scan_rc" -eq 1 && -n "$hits" ]]; then
      scan_state=complete
      verdict="$(while IFS= read -r name; do [[ -n "$name" ]] && printf 'FAIL: leak in %s\n' "$name"; done <<<"$hits")"
      verdict_rc=1
    else
      verdict="$(grep '^FAIL: ' -- "$scan_err" 2>/dev/null)"
      [[ -n "$verdict" ]] || verdict="FAIL: scanner error (status $scan_rc)"
      verdict_rc=1
    fi
  fi
  # a stage that misses a file is no complete scan, however clean the files that arrived; the copy failure stays in the verdict
  if [[ -n "$copy_failed" ]]; then
    scan_state=failed
    [[ "$verdict" == "$copy_line" ]] || verdict="$verdict"$'\n'"$copy_line"
  fi
  # publication is assembled in a private sibling of the upload directory (same filesystem) and committed by one rename: the
  # upload directory holds the cleared files of a complete scan and the VERDICT, or the VERDICT alone, never a partial set
  if ! pub="$(mktemp -d "$art.pub.XXXXXX" 2>/dev/null)"; then
    pub=""
    pub_fails="FAIL: publishing: the private publication directory could not be made"
  elif [[ "$scan_state" == complete ]]; then
    publish_cleared "$stage" "$cleared" "$pub"
    pub_rc=$?
    if [[ "$pub_rc" -eq 2 ]]; then
      pub_fails="FAIL: publishing: the cleared list was not read to its end"
    elif [[ "$pub_rc" -ne 0 ]]; then
      pub_fails="FAIL: publishing: copying the cleared files failed"
    fi
  fi
  if [[ -n "$pub" && -z "$pub_fails" ]]; then
    if ! printf '%s\n' "$verdict" >"$pub/VERDICT" 2>/dev/null; then
      pub_fails="FAIL: publishing: writing VERDICT into the private publication directory failed"
    elif [[ -e "$art" ]] && ! rmdir -- "$art" 2>/dev/null; then
      pub_fails="FAIL: publishing: the empty upload directory could not be replaced"
    elif ! mv -- "$pub" "$art" 2>/dev/null; then
      pub_fails="FAIL: publishing: renaming the private publication directory into the upload directory failed"
    else
      committed=1
    fi
  fi
  if [[ "$committed" -ne 1 ]]; then
    scan_state=failed
    verdict_rc=1
    if [[ -n "$pub" ]] && ! rm -rf -- "$pub" 2>/dev/null; then
      pub_fails="$pub_fails"$'\n'"FAIL: publishing: removing the private publication directory failed"
    fi
    if [[ "$verdict" == FAIL* ]]; then verdict="$verdict"$'\n'"$pub_fails"; else verdict="$pub_fails"; fi
    # best effort: the job log carries the verdict either way, and no marker means no upload
    mkdir -p -- "$art" 2>/dev/null && printf '%s\n' "$verdict" >"$art/VERDICT" 2>/dev/null
  fi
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
