#!/usr/bin/env bash
# CHAOS-11459: one integration run per sample package with the harness timing on, then the share of
# test time spent on container start, close and schema. Run by .github/workflows/harness-timing-11459.yml.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
OUT="${HARNESS_TIMING_OUT:-${ROOT}/timing-out}"
mkdir -p "${OUT}"

PKGS=(
  ./internal/jobs/pagerduty
  ./internal/syncbudget
  ./internal/queryapi/busfactor
  ./internal/queryapi/hotspots
  ./internal/jobs/metrics/changefailure
)

summary="${OUT}/summary.tsv"
printf 'package\tengine\twall_s\ttest_s\tstart_s\tclose_s\tschema_s\tsetup_share\n' >"${summary}"

for pkg in "${PKGS[@]}"; do
  name="${pkg#./internal/}"; name="${name//\//_}"
  log="${OUT}/${name}.log"
  tmo="$(bash ci/check_go.sh job-timeout 8)"
  rc=0
  DEV_HEALTH_TEST_HARNESS_TIMING=1 go test -mod=readonly -trimpath -tags=integration -count=1 -timeout="${tmo}" -v "${pkg}" >"${log}" 2>&1 || rc=$?
  if [ "${rc}" -ne 0 ]; then
    echo "harness-timing: ${pkg} failed (rc ${rc}); log follows" >&2
    tail -n 60 "${log}" >&2
    exit "${rc}"
  fi
  awk -F'\t' -v pkg="${pkg}" '
    $1 == "containers: harness-timing" { ms[$2 SUBSEP $3] += $5; eng[$3] = 1 }
    /^--- (PASS|FAIL|SKIP): / { if (match($0, /\([0-9.]+s\)$/)) test += substr($0, RSTART + 1, RLENGTH - 3) }
    /^ok[ \t]/ { wall = $3; sub(/s$/, "", wall) }
    END {
      e = ""; for (k in eng) e = e (e == "" ? "" : "+") k
      for (k in ms) { split(k, p, SUBSEP); if (p[1] == "start") s2 += ms[k]; if (p[1] == "close") c2 += ms[k]; if (p[1] == "schema") h2 += ms[k] }
      share = test > 0 ? (s2 + c2 + h2) / 1000 / test : 0
      printf "%s\t%s\t%s\t%.1f\t%.1f\t%.1f\t%.1f\t%.2f\n", pkg, e, wall, test, s2 / 1000, c2 / 1000, h2 / 1000, share
    }' "${log}" >>"${summary}"
done

column -t -s "$(printf '\t')" "${summary}"
