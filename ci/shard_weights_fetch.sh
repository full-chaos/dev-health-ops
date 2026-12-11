#!/usr/bin/env bash
# shard_weights_fetch.sh -- fetch the shard-weights artifact of the nearest main push.
#
#   ci/shard_weights_fetch.sh SHA OUT_DIR
#
# CHAOS-15209. The go-quality-weights job of a push to main uploads the shard weights it merged (shardplan weights-merge) as
# the artifact `shard-weights`. This copies into OUT_DIR the artifact of the nearest first-parent ancestor of SHA (SHA
# itself first) that has one. For each ancestor, one API call lists the push runs of go-quality.yml on main with that exact
# head_sha, of any status: the weights job uploads after the legs, also when a later job of its run is red or still
# running. A run whose head_sha is not that ancestor is never used. For each candidate run, one more API call lists its
# unexpired artifact named shard-weights: a run with none moves on to the next run, then to the next older ancestor; a run
# with one must download it, and a failed download of a listed artifact is an error, not a miss.
#
# Needs GH_TOKEN and GITHUB_REPOSITORY in the environment. GH_BIN overrides the `gh` binary (tests stub it).
# SHARD_WEIGHTS_DEPTH (default 20) is how many first-parent ancestors are looked at, SHA included: at most that many run
# list calls, plus one artifact list call per candidate run.
#
# stdout, on success only: one line `shard-weights <head_sha> <run_id>`, exit 0.
# A MISS (no run of an ancestor has the artifact): one line `shard-weights: miss (<reason>)` on stderr, exit 3. The caller
# may start a new table.
# An ERROR (the ancestors, a run list or a run's artifact list cannot be read, no staging directory, a listed artifact that
# fails to download, a copy into OUT_DIR that failed and may have left part of a table there): one line `shard-weights: error (<reason>)` on stderr, exit 4. The caller must not read
# OUT_DIR and must not write a table that restarts the history.
# A line break in a value of the miss or error line is written as \n or \r. A relative OUT_DIR or TMPDIR that starts with
# "-" is read as ./-...
# Exit 2: usage error or missing environment.
set -euo pipefail

if [ "$#" -ne 2 ] || [ -z "${1}" ] || [ -z "${2}" ]; then
  printf 'usage: shard_weights_fetch.sh SHA OUT_DIR\n' >&2
  exit 2
fi
start="$1"
out_dir="$2"
if [ -z "${GH_TOKEN:-}" ]; then
  printf 'shard_weights_fetch.sh: GH_TOKEN is not set\n' >&2
  exit 2
fi
if [ -z "${GITHUB_REPOSITORY:-}" ]; then
  printf 'shard_weights_fetch.sh: GITHUB_REPOSITORY is not set\n' >&2
  exit 2
fi
gh_bin="${GH_BIN:-gh}"
depth="${SHARD_WEIGHTS_DEPTH-20}"
case "${depth}" in
  *[!0-9]* | "") depth_ok=0 ;;
  *[1-9]*) depth_ok=1 ;;
  *) depth_ok=0 ;;
esac
if [ "${depth_ok}" -ne 1 ]; then
  printf 'shard_weights_fetch.sh: SHARD_WEIGHTS_DEPTH must be a positive integer\n' >&2
  exit 2
fi
case "${out_dir}" in
  -*) out_dir="./${out_dir}" ;;
esac
tmp_base="${TMPDIR:-/tmp}"
case "${tmp_base}" in
  -*) tmp_base="./${tmp_base}" ;;
esac

one_line() {
  local why="${1//$'\n'/\\n}"
  printf '%s' "${why//$'\r'/\\r}"
}

miss() {
  printf 'shard-weights: miss (%s)\n' "$(one_line "$1")" >&2
  exit 3
}

fail() {
  printf 'shard-weights: error (%s)\n' "$(one_line "$1")" >&2
  exit 4
}

ancestors="$(git rev-list --first-parent -n "${depth}" "${start}" 2>/dev/null)" || fail "cannot list the first-parent ancestors of ${start}"
[ -n "${ancestors}" ] || miss "no first-parent ancestors of ${start}"

tried=0
while IFS= read -r sha; do
  [ -n "${sha}" ] || continue
  runs="$("${gh_bin}" api "repos/${GITHUB_REPOSITORY}/actions/workflows/go-quality.yml/runs?branch=main&event=push&head_sha=${sha}&per_page=100" \
    --jq '.workflow_runs[] | [.id, .head_sha] | @tsv' 2>/dev/null)" || fail "the run list of ${sha} could not be read"
  [ -n "${runs}" ] || continue
  while IFS=$'\t' read -r run_id run_sha; do
    [ "${run_sha}" = "${sha}" ] || continue
    tried=$((tried + 1))
    listed="$("${gh_bin}" api "repos/${GITHUB_REPOSITORY}/actions/runs/${run_id}/artifacts?name=shard-weights" \
      --jq '.artifacts[] | select(.expired == false) | .id' 2>/dev/null)" || fail "the artifact list of run ${run_id} could not be read"
    [ -n "${listed}" ] || continue
    tmp="$(mktemp -d "${tmp_base}/shard-weights.XXXXXX" 2>/dev/null)" || fail "no staging directory under ${tmp_base}"
    if ! "${gh_bin}" run download "${run_id}" -R "${GITHUB_REPOSITORY}" -n shard-weights -D "${tmp}" >/dev/null 2>&1; then
      rm -rf "${tmp}" 2>/dev/null || true
      fail "the listed shard-weights artifact of run ${run_id} could not be downloaded"
    fi
    if ! mkdir -p "${out_dir}" 2>/dev/null || ! cp -R "${tmp}/." "${out_dir}/" 2>/dev/null; then
      rm -rf "${tmp}" 2>/dev/null || true
      fail "the weights of run ${run_id} could not be copied into ${out_dir}"
    fi
    rm -rf "${tmp}" 2>/dev/null || true
    printf 'shard-weights %s %s\n' "${sha}" "${run_id}"
    exit 0
  done <<<"${runs}"
done <<<"${ancestors}"

if [ "${tried}" -eq 0 ]; then
  miss "no run of the first-parent ancestors"
fi
miss "no shard-weights artifact on ${tried} candidate run(s)"
