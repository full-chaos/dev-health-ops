#!/usr/bin/env bash
# reach_store_fetch.sh -- fetch the plan-reads call-graph store of the nearest main push.
#
#   ci/reach_store_fetch.sh MERGE_BASE_SHA OUT_DIR
#
# CHAOS-15209. The go-quality plan-reads leg of a push to main uploads its store (the directory written by
# `cigate plan-reads --reach-store-out DIR`) as the artifact `reach-store`, only after the leg passed. actions/cache cannot
# keep it (the repo is over its cache cap), so a plan job reads the artifact of the nearest first-parent ancestor of its
# merge base that has one.
#
# Needs GH_TOKEN and GITHUB_REPOSITORY in the environment. GH_BIN overrides the `gh` binary (tests stub it).
# REACH_STORE_DEPTH (default 20) is how many first-parent ancestors are looked at, MERGE_BASE_SHA included.
#
# The ancestors are tried nearest first (the merge base itself first). For each one, the API lists the push runs of
# go-quality.yml on main with that exact head_sha, of every status (CHAOS-15343: a run that is red in another leg, or still
# running, has the store when its plan-reads leg passed; the artifact is the proof), so newer runs of other commits never
# push its run off a page; a run whose head_sha is not in the first-parent list is never used. A download that fails
# (artifact expired, or absent on that run: its plan-reads leg failed or has not uploaded yet) moves on to the next run,
# then to the next page of the same ancestor's runs (a full page of 100 has a next one), then to the next older ancestor.
# Call bound: at most 10 list calls per ancestor (1,000 runs of one commit), so at most 10 x REACH_STORE_DEPTH list calls
# in all.
#
# stdout, on success only: one line `reach-store <head_sha> <run_id>`, exit 0.
# A MISS is not a failure of the caller: one line `reach-store: miss (<reason>)` on stderr, exit 3. The caller recomputes.
# A staging directory that cannot be made, or a store that cannot be copied into OUT_DIR, is a miss too. A line break in
# a value of the miss line is written as \n or \r, so the line stays one line. A relative OUT_DIR or TMPDIR that starts
# with "-" is read as ./-..., never as an option.
# Exit 2: usage error or missing environment.
set -euo pipefail

if [ "$#" -ne 2 ] || [ -z "${1}" ] || [ -z "${2}" ]; then
  printf 'usage: reach_store_fetch.sh MERGE_BASE_SHA OUT_DIR\n' >&2
  exit 2
fi
merge_base="$1"
out_dir="$2"
if [ -z "${GH_TOKEN:-}" ]; then
  printf 'reach_store_fetch.sh: GH_TOKEN is not set\n' >&2
  exit 2
fi
if [ -z "${GITHUB_REPOSITORY:-}" ]; then
  printf 'reach_store_fetch.sh: GITHUB_REPOSITORY is not set\n' >&2
  exit 2
fi
gh_bin="${GH_BIN:-gh}"
# Only an unset variable takes the default: an empty one is refused below.
depth="${REACH_STORE_DEPTH-20}"
# A count of only zeros (0, 00, ...) asks for nothing at all.
positive() {
  case "$1" in
    "" | *[!0-9]*) return 1 ;;
    *[1-9]*) return 0 ;;
    *) return 1 ;;
  esac
}
if ! positive "${depth}"; then
  printf 'reach_store_fetch.sh: REACH_STORE_DEPTH must be a positive integer\n' >&2
  exit 2
fi
case "${out_dir}" in
  -*) out_dir="./${out_dir}" ;;
esac
tmp_base="${TMPDIR:-/tmp}"
case "${tmp_base}" in
  -*) tmp_base="./${tmp_base}" ;;
esac

miss() {
  local why="${1//$'\n'/\\n}"
  why="${why//$'\r'/\\r}"
  printf 'reach-store: miss (%s)\n' "${why}" >&2
  exit 3
}

ancestors="$(git rev-list --first-parent -n "${depth}" "${merge_base}" 2>/dev/null)" || miss "cannot list the first-parent ancestors of ${merge_base}"
[ -n "${ancestors}" ] || miss "no first-parent ancestors of ${merge_base}"

tried=0
max_pages=10
while IFS= read -r sha; do
  [ -n "${sha}" ] || continue
  page=1
  while :; do
    runs="$("${gh_bin}" api "repos/${GITHUB_REPOSITORY}/actions/workflows/go-quality.yml/runs?branch=main&event=push&head_sha=${sha}&per_page=100&page=${page}" \
      --jq '.workflow_runs[] | [.id, .head_sha] | @tsv' 2>/dev/null)" || miss "the run list of ${sha} could not be read"
    [ -n "${runs}" ] || break
    while IFS=$'\t' read -r run_id run_sha; do
      [ "${run_sha}" = "${sha}" ] || continue
      tried=$((tried + 1))
      # Each try downloads into its own directory, so a failed try leaves no partial files beside the next one. A cleanup
      # that fails changes neither the decision nor the output.
      tmp="$(mktemp -d "${tmp_base}/reach-store.XXXXXX" 2>/dev/null)" || miss "no staging directory under ${tmp_base}"
      if "${gh_bin}" run download "${run_id}" -R "${GITHUB_REPOSITORY}" -n reach-store -D "${tmp}" >/dev/null 2>&1; then
        if ! mkdir -p "${out_dir}" 2>/dev/null || ! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null; then
          rm -rf "${tmp}" 2>/dev/null || true
          miss "the store of run ${run_id} could not be copied into ${out_dir}"
        fi
        rm -rf "${tmp}" 2>/dev/null || true
        printf 'reach-store %s %s\n' "${sha}" "${run_id}"
        exit 0
      fi
      rm -rf "${tmp}" 2>/dev/null || true
    done <<<"${runs}"
    # A page of fewer than 100 runs is the last one.
    if [ "$(printf '%s\n' "${runs}" | wc -l)" -lt 100 ] || [ "${page}" -ge "${max_pages}" ]; then
      break
    fi
    page=$((page + 1))
  done
done <<<"${ancestors}"

if [ "${tried}" -eq 0 ]; then
  miss "no run of the first-parent ancestors"
fi
miss "the artifact of ${tried} candidate run(s) could not be downloaded"
