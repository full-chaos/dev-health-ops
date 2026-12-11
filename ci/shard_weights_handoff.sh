#!/usr/bin/env bash
# shard_weights_handoff.sh -- hand the shard-weights tables from the go-quality plan job to its legs (CHAOS-15209).
#
#   ci/shard_weights_handoff.sh pack BASE_SHA BUNDLE_DIR
#   ci/shard_weights_handoff.sh unpack OUT_DIR
#
# pack (plan job; needs GH_TOKEN, GITHUB_REPOSITORY): fetches the shard-weights artifact of the nearest main push at or before
# BASE_SHA (ci/shard_weights_fetch.sh; SHARD_WEIGHTS_FETCH names another program, tests only), bundles ONE table, v1/test-packages.tsv,
# as one gzip file BUNDLE_DIR/shard-weights.gz. The artifact's test rows (test-tests.tsv, race-tests.tsv) are not handed over: the part
# walls they predict were not validated (labelled run 48867620892: test-6-of-13 took 1010 s against 416 s on main; the sum of a
# part's rows is 0.01 to 89 times its measured wall, SPLIT-WALLS.md of CHAOS-15209), so the committed split rows stay in charge
# until S3c validates the test-row hand-off. The bundle file is uploaded by the plan job as the run artifact (the plan
# job uploads BUNDLE_DIR as the run artifact shard-weights-handoff), and appends two step outputs to GITHUB_OUTPUT (stdout
# without it): sha256 (of the gzip bytes) and receipt (the fetch line `shard-weights <sha> <run>`). A ::notice:: names the bundle
# size. A miss, an error or a missing table writes both outputs empty, writes no bundle, prints a ::warning:: and exits 0: the
# legs then plan from the committed tables. pack never fails the job. There is no size cap: the bundle is a file, not a job output.
#
# unpack (leg; reads DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR, _SHA256 and _RECEIPT): takes BUNDLE_DIR/shard-weights.gz, decodes it into
# OUT_DIR/v1/ after the sha256 of the file equals the digest, and prints `<receipt> <first 12 of the digest>`. No bundle (the
# download failed or the plan job found none) exits 3 and leaves no OUT_DIR: the caller plans from the committed tables. A digest
# that differs, a bundle that does not unzip or one that holds another file exits 1 and leaves no OUT_DIR: the leg fails (an infra
# fault, not a weight gate).
set -euo pipefail

tables=(test-packages.tsv)
bundle_name=shard-weights.gz

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -- "$1" | cut -d' ' -f1
  else
    shasum -a 256 -- "$1" | cut -d' ' -f1
  fi
}

pack_empty() {
  printf '::warning title=NO SHARD WEIGHTS HANDED TO THE LEGS::%s; the legs plan from the committed tables\n' "$1"
  printf 'sha256=\nreceipt=\n' >>"${GITHUB_OUTPUT:-/dev/stdout}"
  exit 0
}

pack() {
  [ "$#" -eq 2 ] && [ -n "$1" ] && [ -n "$2" ] || { printf 'usage: shard_weights_handoff.sh pack BASE_SHA BUNDLE_DIR\n' >&2; exit 2; }
  local base="$1" bundle_dir="$2" fetch work receipt rc=0 name digest size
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
  mkdir -p "${bundle_dir}" || pack_empty "no bundle directory ${bundle_dir}"
  gzip -9n -c "${work}/bundle" >"${bundle_dir}/${bundle_name}" || pack_empty "the bundle could not be written"
  digest="$(sha256_of "${bundle_dir}/${bundle_name}")"
  size="$(wc -c <"${bundle_dir}/${bundle_name}" | tr -d ' ')"
  printf '::notice title=SHARD WEIGHTS BUNDLE::%s bytes (sha256 %s)\n' "${size}" "${digest:0:12}"
  printf 'sha256=%s\nreceipt=%s\n' "${digest}" "${receipt}" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

unpack() {
  [ "$#" -eq 1 ] && [ -n "$1" ] || { printf 'usage: shard_weights_handoff.sh unpack OUT_DIR\n' >&2; exit 2; }
  local out="$1" work digest line name="" file ok bundle_dir bundle
  digest="${DEV_HEALTH_SHARD_WEIGHTS_SHA256:-}"
  bundle_dir="${DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR:-}"
  [ -n "${bundle_dir}" ] || { printf 'shard_weights_handoff: DEV_HEALTH_SHARD_WEIGHTS_BUNDLE_DIR is not set\n' >&2; exit 1; }
  bundle="${bundle_dir}/${bundle_name}"
  [ -r "${bundle}" ] || { printf 'shard_weights_handoff: no bundle %s\n' "${bundle}" >&2; exit 3; }
  [ -n "${digest}" ] || { printf 'shard_weights_handoff: the bundle needs its digest (DEV_HEALTH_SHARD_WEIGHTS_SHA256)\n' >&2; exit 1; }
  work="$(mktemp -d "${TMPDIR:-/tmp}/shard-weights-handoff.XXXXXX")" || { printf 'shard_weights_handoff: no staging directory\n' >&2; exit 1; }
  # shellcheck disable=SC2064 # the directory is fixed now; the function ends before the trap fires
  trap "rm -rf '${work}'" EXIT
  if [ "$(sha256_of "${bundle}")" != "${digest}" ]; then
    printf 'shard_weights_handoff: the digest of the bundle differs from the plan job digest %s\n' "${digest}" >&2
    exit 1
  fi
  gzip -dc "${bundle}" >"${work}/bundle" || { printf 'shard_weights_handoff: the table does not unzip\n' >&2; exit 1; }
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
  *) printf 'usage: shard_weights_handoff.sh pack BASE_SHA BUNDLE_DIR | unpack OUT_DIR\n' >&2; exit 2 ;;
esac
