#!/usr/bin/env bash
# Single source of truth for the shellcheck version AND the set of files linted.
#
# WHY THIS EXISTS (CHAOS-4915)
# ----------------------------
# Before this script, `ci/check_river_compat_static.sh` asserted only
# `command -v shellcheck` and then ran whatever version the runner happened to
# ship, while `lefthook.yml` linted no shell at all. Two consequences, both
# measured rather than assumed:
#
#   1. NONDETERMINISM. A runner-side shellcheck upgrade can red a build with no
#      diff to blame -- the worst debugging shape there is, because the first
#      thing everyone does is bisect a commit range that contains no cause.
#   2. NO LOCAL EQUIVALENT. Nothing checked shell before push, so the only way
#      to learn a script was unclean was to fail CI.
#
# THE DRIFT IS REAL, AND SHAPE-SPECIFIC. 0.11.0 stopped emitting SC2015 when the
# command immediately before `||` is a TEST command. Measured on both binaries:
#
#                                          0.9.0  0.10.0  0.11.0
#   [ A ] && echo x || echo y                no      no      no
#   [ A ] && { echo x; } || { echo y; }     yes     yes     yes
#   [ A ] && true || false                  yes     yes     yes
#   [ A ] && [ B ] || { C; }                YES     YES      no   <-- differs
#   [ A ] && [ B ] && [ C ] || { D; }       YES     YES      no   <-- differs
#   grep -q x f && [ B ] || { C; }          YES     YES      no   <-- differs
#   [ A ] && f || { f; }                    yes     yes     yes
#
# Every cell measured against a real binary of that version -- the 0.9.0 column
# was completed by lane-4441 and re-measured here. 0.9.0 and 0.10.0 agree
# everywhere; only 0.11.0 differs, and only where a TEST command precedes `||`.
#
# 0.9.0 matters because it is what the runner ACTUALLY ships: the step never
# printed a version, and the ubuntu-24.04 image manifest lists 0.9.0. The
# "0.10.0" in the first report of this was a reproduction binary, not the
# runner -- which is its own lesson about version claims nobody printed.
#
# So a script using `... && [ test ] || { ... }` -- the ordinary argument-count
# idiom -- is clean on 0.11.0 and fails on 0.9.0 and 0.10.0. That is exactly how an
# unpinned linter reds a build nobody changed.
#
# (An earlier revision of this comment claimed the drift was false. That was
# wrong: every shape probed had a group, `true`, or a function before `||` --
# never a test command, the one shape where the versions differ. A negative from
# a sample that excludes the case in question is not evidence about the case.)
#
# WHY 0.11.0: it is what every DEVELOPER host already runs, so nobody has to
# downgrade locally to match CI. (The runner is the exception and ships 0.9.0 --
# which is why the CI install step above exists. An earlier draft of this line
# said "every host", contradicting the runner version stated a few lines up;
# codex round 3 caught it.) And measured, not assumed: all 17 files below produce IDENTICAL
# results under 0.9.0 (today's runner) and 0.11.0 (this pin), so adopting the
# pin changes no verdict on anything it lints. It does ACCEPT upstream's narrowing on
# the shape above -- a deliberate upstream decision, since with a test before
# `||` the idiom really is the intended one. Team-lead ruled for this trade-off
# explicitly, and the two scripts that pass only because of it are excluded
# below rather than enrolled.
set -euo pipefail

SHELLCHECK_REQUIRED_VERSION="0.11.0"

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd -P)"
ROOT="$(cd -- "${SCRIPT_DIR}/.." >/dev/null 2>&1 && pwd -P)"

if ! command -v shellcheck >/dev/null 2>&1; then
  printf 'ERROR: shellcheck is required and not on PATH (pinned version %s)\n' \
    "${SHELLCHECK_REQUIRED_VERSION}" >&2
  printf '  install: https://github.com/koalaman/shellcheck/releases/tag/v%s\n' \
    "${SHELLCHECK_REQUIRED_VERSION}" >&2
  exit 2
fi

# IN BAND, always -- not only on mismatch. A pin that reports nothing when it
# agrees cannot be distinguished from a pin that never ran.
actual_version="$(shellcheck --version | awk '/^version:/ {print $2}')"
printf 'shellcheck: pinned=%s found=%s\n' "${SHELLCHECK_REQUIRED_VERSION}" "${actual_version}"

if [ "${actual_version}" != "${SHELLCHECK_REQUIRED_VERSION}" ]; then
  printf 'ERROR: shellcheck version mismatch -- pinned %s, found %s\n' \
    "${SHELLCHECK_REQUIRED_VERSION}" "${actual_version}" >&2
  printf '  A different version may enforce different rules, so a pass here would\n' >&2
  printf '  not mean what CI means by a pass. Refusing to lint rather than report\n' >&2
  printf '  a verdict from an unknown ruleset.\n' >&2
  printf '  install: https://github.com/koalaman/shellcheck/releases/tag/v%s\n' \
    "${SHELLCHECK_REQUIRED_VERSION}" >&2
  exit 2
fi

# Explicit list, not a glob. A glob would silently enrol every new .sh file and
# red the build on a commit that merely ADDED an unclean script.
#
# EXCLUDED, unclean under this pin (cleaning them is separate work):
#   ci/check_go_containers.sh, ci/local_validate.sh, ci/run_live_backend_e2e.sh,
#   ci/run_metrics_executed_proof.sh.
#
# ALSO EXCLUDED, and for a different reason worth stating -- these are clean
# under 0.11.0 but DIRTY under 0.9.0 and 0.10.0, i.e. they pass only because of the
# narrowing described above:
#   scripts/backup-standing.sh               (SC2015 under 0.9.0 AND 0.10.0)
# 0.9.0 is named first deliberately: it is the version the runner actually
# ships, so it is the one that makes these exclusions load-bearing today.
# Citing only 0.10.0 -- a reproduction binary nobody runs in CI -- would leave a
# future reader re-deriving the exclusion under 0.9.0 and finding it justified,
# but not for the reason given. That is the same confusion this rewrite fixed.
# Enrolling a file that passes only under the relaxed rule would quietly bank
# the relaxation as coverage. Every file below is clean under BOTH versions.
FILES=(
  # the set CI already linted before this change
  "${ROOT}/ci/check_go.sh"
  "${ROOT}/ci/check_river_compat_static.sh"
  # executed-vs-skipped verdict of the main venue runs.
  "${ROOT}/ci/last-venue-run.sh"
  # CHAOS-15209: fetches the plan-reads call-graph store artifact of the nearest main push.
  "${ROOT}/ci/reach_store_fetch.sh"
  # CHAOS-15338: the one pull request base of the plan steps, and the one parser of the fetch receipt.
  "${ROOT}/ci/pr_effective_base.sh"
  "${ROOT}/ci/reach_store_receipt.sh"
  # CHAOS-15209: fetches the shard-weights artifact of the nearest main push (go-quality-weights).
  "${ROOT}/ci/shard_weights_fetch.sh"
  # CHAOS-15209: packs and unpacks the shard-weights tables the plan job hands to the legs.
  "${ROOT}/ci/shard_weights_handoff.sh"
  # CHAOS-9597: opens/updates/closes the one issue for the main venue state.
  "${ROOT}/ci/venue-main-alert.sh"
  # this script itself, AND the self-test that enforces it -- lane-4441's read:
  # the script enforcing the lint was the one script the lint did not check,
  # which is the guard-file-is-not-guarded shape one level up.
  "${ROOT}/ci/shellcheck_pinned.sh"
  "${ROOT}/ci/check_shellcheck_pin.sh"
  "${ROOT}/ci/check_migration_matrix.sh"
  "${ROOT}/ci/check_migration_matrix_test.sh"
  "${ROOT}/ci/go_worker_fixture_test.sh"
  # CHAOS-4928 codex round 1, P1 fix: mirror-test-images.yml's `precheck`
  # sources this, and its own fixture suite is enrolled alongside it so
  # neither escapes the lint the way lane-4441 found this script itself once did.
  "${ROOT}/ci/mirror_precheck_lib.sh"
  "${ROOT}/ci/mirror_precheck_lib_test.sh"
  "${ROOT}/ci/verify_base_images.sh"
  "${ROOT}/ci/verify_base_images_test.sh"
  "${ROOT}/ci/verify_base_sources.sh"
  "${ROOT}/ci/verify_base_sources_test.sh"
  # CHAOS-11422: the entry point that lists and runs the dedicated shell suites.
  "${ROOT}/ci/run_shell_tests.sh"
  # CHAOS-11096: base-image pull retry/fallback helper and its fixture suite.
  "${ROOT}/ci/lib/pull_base_image.sh"
  "${ROOT}/ci/pull_base_image_test.sh"
  # CHAOS-11649: the shared bounded retry loop the pull helper uses, and its fixture suite.
  "${ROOT}/ci/lib/retry.sh"
  "${ROOT}/ci/retry_test.sh"
  # CHAOS-12372: the bounded retry of registry blob-fetch failures in image builds.
  "${ROOT}/ci/lib/registry_retry.sh"
  # the bounded ghcr.io login fallback for merge_group jobs, and its fixture suite.
  "${ROOT}/ci/lib/ghcr_login.sh"
  "${ROOT}/ci/ghcr_login_test.sh"
  # CHAOS-13426: the authenticated, retried, sha-checked pinned release download, and its fixture suite.
  "${ROOT}/ci/lib/fetch_pinned_release.sh"
  "${ROOT}/ci/fetch_pinned_release_test.sh"
  # the signing-key rotation rehearsal: its readers, its driver and their fixture suites.
  "${ROOT}/ci/lib/auth_rotation_probe.sh"
  "${ROOT}/ci/auth_rotation_probe_test.sh"
  "${ROOT}/ci/rehearse_auth_key_rotation.sh"
  "${ROOT}/ci/rehearse_auth_key_rotation_test.sh"
  "${ROOT}/ci/rehearse_auth_key_rotation_k3s.sh"
  "${ROOT}/ci/rehearse_auth_key_rotation_k3s_test.sh"
  # tracked scripts CI never linted, added because they are already clean
  # under the pin -- verified, not assumed
  "${ROOT}/ci/aggregate_gate_results.sh"
  # CHAOS-10160: the external auth corpus job and its set-env hook.
  "${ROOT}/ci/auth_corpus_external.sh"
  "${ROOT}/ci/auth_corpus_set_env.sh"
  # CHAOS-11670: the shared set (roots, tested package) both corpus scripts source.
  "${ROOT}/ci/auth_corpus_set.sh"
  # go-api's workload session issue credential, sourced by the corpus and the rotation rehearsal.
  "${ROOT}/ci/lib/auth_workload_session_issue.sh"
  # CHAOS-13039: the k3s form of it, sourced by the SSO flipback rehearsal.
  "${ROOT}/ci/lib/auth_workload_session_issue_k3s.sh"
  # CHAOS-11596: the merge queue relevance of the external auth corpus.
  "${ROOT}/ci/auth_corpus_queue_relevance.sh"
  # CHAOS-12702: the auth side of the web live e2e (auth-service as a bare process).
  "${ROOT}/ci/live_e2e_auth_stack.sh"
  "${ROOT}/ci/run_tests.sh"
  "${ROOT}/docker/init-extra-dbs.sh"
)

# Arguments override the canonical set (used by the red-first fixture test).
if [ "$#" -gt 0 ]; then
  FILES=("$@")
fi

shellcheck "${FILES[@]}"
