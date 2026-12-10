#!/usr/bin/env bash
# reach_store_fetch.sh -- fetch the plan-reads call-graph store of the nearest main push.
#
#   ci/reach_store_fetch.sh MERGE_BASE_SHA OUT_DIR
#
# CHAOS-15209. The go-quality plan-reads leg of every successful push to main uploads its store (the directory written by
# `cigate plan-reads --reach --reach-cache DIR`) as the artifact `reach-store`. actions/cache cannot keep it (the repo is
# over its cache cap), so a plan job reads the artifact of the nearest first-parent ancestor of its merge base that has one.
#
# Needs GH_TOKEN and GITHUB_REPOSITORY in the environment. GH_BIN overrides the `gh` binary (tests stub it).
# REACH_STORE_DEPTH (default 20) is how many first-parent ancestors are looked at, MERGE_BASE_SHA included.
#
# The ancestors are tried nearest first (the merge base itself first). For each one, one API call lists the successful push
# runs of go-quality.yml on main with that exact head_sha, so newer runs of other commits never push its run off a page; a
# run whose head_sha is not in the first-parent list is never used. A download that fails (artifact expired or absent on
# that run) moves on to the next run, then to the next older ancestor.
#
# stdout, on success only: one line `reach-store <head_sha> <run_id>`, exit 0.
# A MISS is not a failure of the caller: one line `reach-store: miss (<reason>)` on stderr, exit 3. The caller recomputes.
# A staging directory that cannot be made, or a store that cannot be copied into OUT_DIR, is a miss too.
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
depth="${REACH_STORE_DEPTH:-20}"
# A depth of only zeros (0, 00, ...) asks git for no commit at all.
case "${depth}" in
  "" | *[!0-9]*) depth_ok=false ;;
  *[1-9]*) depth_ok=true ;;
  *) depth_ok=false ;;
esac
if [ "${depth_ok}" != true ]; then
  printf 'reach_store_fetch.sh: REACH_STORE_DEPTH must be a positive integer\n' >&2
  exit 2
fi

miss() {
  printf 'reach-store: miss (%s)\n' "$1" >&2
  exit 3
}

ancestors="$(git rev-list --first-parent -n "${depth}" "${merge_base}" 2>/dev/null)" || miss "cannot list the first-parent ancestors of ${merge_base}"
[ -n "${ancestors}" ] || miss "no first-parent ancestors of ${merge_base}"

tried=0
while IFS= read -r sha; do
  [ -n "${sha}" ] || continue
  runs="$("${gh_bin}" api "repos/${GITHUB_REPOSITORY}/actions/workflows/go-quality.yml/runs?branch=main&event=push&status=success&head_sha=${sha}&per_page=100" \
    --jq '.workflow_runs[] | [.id, .head_sha] | @tsv' 2>/dev/null)" || miss "the run list of ${sha} could not be read"
  [ -n "${runs}" ] || continue
  while IFS=$'\t' read -r run_id run_sha; do
    [ "${run_sha}" = "${sha}" ] || continue
    tried=$((tried + 1))
    # Each try downloads into its own directory, so a failed try leaves no partial files beside the next one. A cleanup
    # that fails changes neither the decision nor the output.
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/reach-store.XXXXXX" 2>/dev/null)" || miss "no staging directory under ${TMPDIR:-/tmp}"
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
done <<<"${ancestors}"

if [ "${tried}" -eq 0 ]; then
  miss "no run of the first-parent ancestors"
fi
miss "the artifact of ${tried} candidate run(s) could not be downloaded"
