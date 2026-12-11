#!/usr/bin/env bash
# shard_weights_handoff.sh -- hand the shard-weights tables from the go-quality plan job to its legs (CHAOS-15209).
#
#   ci/shard_weights_handoff.sh pack BASE_SHA
#   ci/shard_weights_handoff.sh unpack OUT_DIR
#
# pack (plan job; needs GH_TOKEN, GITHUB_REPOSITORY): fetches the shard-weights artifact of the nearest main push at or before
# BASE_SHA (ci/shard_weights_fetch.sh; SHARD_WEIGHTS_FETCH names another program, tests only), bundles the three tables the
# readers use (v1/test-packages.tsv, v1/test-tests.tsv, v1/race-tests.tsv) as one gzip, and appends three step outputs to
# GITHUB_OUTPUT (stdout without it): table (base64, one line), sha256 (of the gzip bytes), receipt (the fetch line
# `shard-weights <sha> <run>`). A miss, an error, a missing table or a table over 90000 base64 characters (the limit of one
# environment value of a leg is 128 KiB) writes the three outputs empty, prints a ::warning:: and exits 0: the legs then plan
# from the committed tables. pack never fails the job.
#
# unpack (leg; reads DEV_HEALTH_SHARD_WEIGHTS_B64, _SHA256 and _RECEIPT): decodes the table into OUT_DIR/v1/, after the sha256 of
# the decoded bytes equals the digest, and prints `<receipt> <first 12 of the digest>`. A digest that differs, a table that does
# not decode or a bundle that holds another file exits 1 and leaves no OUT_DIR: the leg fails (an infra fault, not a weight gate).
set -euo pipefail

tables=(test-packages.tsv test-tests.tsv race-tests.tsv)
max_b64=90000

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -- "$1" | cut -d' ' -f1
  else
    shasum -a 256 -- "$1" | cut -d' ' -f1
  fi
}

pack_empty() {
  printf '::warning title=NO SHARD WEIGHTS HANDED TO THE LEGS::%s; the legs plan from the committed tables\n' "$1"
  printf 'table=\nsha256=\nreceipt=\n' >>"${GITHUB_OUTPUT:-/dev/stdout}"
  exit 0
}

pack() {
  [ "$#" -eq 1 ] && [ -n "$1" ] || { printf 'usage: shard_weights_handoff.sh pack BASE_SHA\n' >&2; exit 2; }
  local base="$1" fetch work receipt rc=0 name digest b64
  fetch="${SHARD_WEIGHTS_FETCH:-$(dirname -- "${BASH_SOURCE[0]}")/shard_weights_fetch.sh}"
  work="$(mktemp -d "${TMPDIR:-/tmp}/shard-weights-handoff.XXXXXX")" || pack_empty "no staging directory"
  # shellcheck disable=SC2064 # the directory is fixed now; the function ends before the trap fires
  trap "rm -rf '${work}'" EXIT
  receipt="$(bash "${fetch}" "${base}" "${work}/art" 2>"${work}/fetch.err")" || rc=$?
  if [ "${rc}" -ne 0 ]; then
    pack_empty "the shard-weights fetch exited ${rc}: $(head -n 1 "${work}/fetch.err" | tr -d '\r')"
  fi
  : >"${work}/bundle"
  for name in "${tables[@]}"; do
    [ -s "${work}/art/v1/${name}" ] || pack_empty "the artifact has no ${name}"
    printf '@@table %s\n' "${name}" >>"${work}/bundle"
    cat -- "${work}/art/v1/${name}" >>"${work}/bundle"
    if [ -n "$(tail -c 1 "${work}/art/v1/${name}")" ]; then printf '\n' >>"${work}/bundle"; fi
  done
  gzip -9n -c "${work}/bundle" >"${work}/bundle.gz"
  digest="$(sha256_of "${work}/bundle.gz")"
  b64="$(base64 <"${work}/bundle.gz" | tr -d '\n')"
  if [ "${#b64}" -gt "${max_b64}" ]; then
    pack_empty "the tables are too large to hand over (${#b64} base64 characters, limit ${max_b64})"
  fi
  printf 'table=%s\nsha256=%s\nreceipt=%s\n' "${b64}" "${digest}" "${receipt}" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

unpack() {
  [ "$#" -eq 1 ] && [ -n "$1" ] || { printf 'usage: shard_weights_handoff.sh unpack OUT_DIR\n' >&2; exit 2; }
  local out="$1" work digest line name="" file ok
  digest="${DEV_HEALTH_SHARD_WEIGHTS_SHA256:-}"
  [ -n "${DEV_HEALTH_SHARD_WEIGHTS_B64:-}" ] && [ -n "${digest}" ] || { printf 'shard_weights_handoff: the table and its digest are both required\n' >&2; exit 1; }
  work="$(mktemp -d "${TMPDIR:-/tmp}/shard-weights-handoff.XXXXXX")" || { printf 'shard_weights_handoff: no staging directory\n' >&2; exit 1; }
  # shellcheck disable=SC2064 # the directory is fixed now; the function ends before the trap fires
  trap "rm -rf '${work}'" EXIT
  printf '%s' "${DEV_HEALTH_SHARD_WEIGHTS_B64}" | base64 -d >"${work}/bundle.gz" 2>/dev/null || { printf 'shard_weights_handoff: the table does not decode (digest not checked)\n' >&2; exit 1; }
  if [ "$(sha256_of "${work}/bundle.gz")" != "${digest}" ]; then
    printf 'shard_weights_handoff: the digest of the decoded table differs from the plan job digest %s\n' "${digest}" >&2
    exit 1
  fi
  gzip -dc "${work}/bundle.gz" >"${work}/bundle" || { printf 'shard_weights_handoff: the table does not unzip\n' >&2; exit 1; }
  mkdir -p "${work}/v1"
  while IFS= read -r line || [ -n "${line}" ]; do
    case "${line}" in
      "@@table "*)
        name="${line#@@table }"
        ok=0
        for file in "${tables[@]}"; do [ "${file}" = "${name}" ] && ok=1; done
        [ "${ok}" -eq 1 ] || { printf 'shard_weights_handoff: the bundle holds the file %s, which is not a shard-weights table\n' "${name}" >&2; exit 1; }
        : >"${work}/v1/${name}"
        ;;
      *)
        [ -n "${name}" ] || { printf 'shard_weights_handoff: the bundle has a row before its first table\n' >&2; exit 1; }
        printf '%s\n' "${line}" >>"${work}/v1/${name}"
        ;;
    esac
  done <"${work}/bundle"
  for file in "${tables[@]}"; do
    [ -s "${work}/v1/${file}" ] || { printf 'shard_weights_handoff: the bundle has no %s\n' "${file}" >&2; exit 1; }
  done
  mkdir -p "${out}"
  cp -R "${work}/v1" "${out}/v1"
  printf '%s %s\n' "${DEV_HEALTH_SHARD_WEIGHTS_RECEIPT:-shard-weights}" "${digest:0:12}"
}

case "${1:-}" in
  pack) shift; pack "$@" ;;
  unpack) shift; unpack "$@" ;;
  *) printf 'usage: shard_weights_handoff.sh pack BASE_SHA | unpack OUT_DIR\n' >&2; exit 2 ;;
esac
