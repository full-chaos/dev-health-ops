#!/usr/bin/env bash
# pr_effective_base.sh -- print the one base a change set is planned against (CHAOS-15338).
#
#   ci/pr_effective_base.sh        (environment: BASE_SHA, GITHUB_EVENT_NAME and PR_HEAD_SHA, as ci/go_relevant_diff.sh)
#
# The changed list (ci/go_relevant_diff.sh), the planner build, the reach store lookup and --merge-base of both plan steps
# and of the plan-reads fetch step use this base. It is the base the range of ci/go_relevant_diff.sh starts at, by that
# script's own rule (its --print-base): the first parent of GitHub's test merge when the event base is behind it, else the
# event base (an ancestor of HEAD, so its own merge base with HEAD); with no BASE_SHA the previous commit. A sentinel or a
# non-ancestor base is refused (exit 1, nothing on stdout), as the diff refuses it.
set -euo pipefail

exec bash "$(dirname -- "${BASH_SOURCE[0]}")/go_relevant_diff.sh" --print-base
