#!/usr/bin/env bash
# scripts/drill-capped-timeout.sh -t SECONDS -- CMD [ARGS...] -- the DRILL_CAPPED of scripts/drill-auth-pitr.sh on a host
# without capped.sh (a hosted CI runner). It only bounds the run time: exit status is the command's, 124 on the time limit.
set -euo pipefail

usage() {
  echo "usage: drill-capped-timeout.sh -t SECONDS -- CMD [ARGS...]" >&2
  exit 2
}

[[ "${1:-}" == "-t" ]] || usage
secs="${2:-}"
[[ "$secs" =~ ^[1-9][0-9]*$ ]] || usage
[[ "${3:-}" == "--" ]] || usage
shift 3
(($#)) || usage
exec timeout --kill-after=10s "${secs}s" "$@"
