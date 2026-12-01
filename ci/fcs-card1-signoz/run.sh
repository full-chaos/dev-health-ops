#!/usr/bin/env bash
# Throwaway: executes the SigNoz ClickHouse bodies of form.json (SIG-LIVE-3 CI text) on ClickHouse $CH_IMAGE (one-shard cluster 'cluster'):
# per body: the fixture arms (pass / fail / not_exercised / wrong_name / mutants), the cost-gate fire, the empty-day and PRE-TTL arms.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
: "${CH_IMAGE:?CH_IMAGE is required}"
sha12() { sha256sum "$1" | cut -c1-12; }
[ "$(sha12 "$here/form.json")" = 3a459f1509ea ] || { echo "FAIL: form.json sha12 $(sha12 "$here/form.json")"; exit 1; }
echo "PASS: form.json 3a459f1509ea"

# CI clock guard: earliest log window start (G5/G6) 2026-11-21T05:00:00Z + 14 d; log rows have 15 d TTL.
earliest_start_s=1795237200
now_s=$(date -u +%s)
if [ "$now_s" -gt $(( earliest_start_s + 14 * 86400 )) ]; then echo "FAIL: CI clock ${now_s} is past the earliest window start + 14 d"; exit 1; fi
work=$(mktemp -d)
status=0

docker run -d --name ch --ulimit nofile=262144:262144 -v "$here/cluster.xml:/etc/clickhouse-server/config.d/cluster.xml:ro" "$CH_IMAGE" >/dev/null
trap 'docker rm -f ch >/dev/null 2>&1 || true' EXIT
for _ in $(seq 1 90); do
  if docker exec ch clickhouse-client -q 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 2
done
ch() { docker exec ch clickhouse-client "$@"; }
echo "ClickHouse version(): $(ch -q 'SELECT version()')"
ch -q 'CREATE DATABASE signoz_traces'
ch -q 'CREATE DATABASE signoz_logs'
ch -q 'CREATE DATABASE signoz_metrics'
for ddl in ddl_traces_local.sql ddl_traces_distributed.sql ddl_logs.sql ddl_metrics.sql; do
  docker cp "$here/$ddl" "ch:/tmp/$ddl"
  ch --queries-file "/tmp/$ddl" || { echo "FAIL: DDL $ddl"; exit 1; }
done

extract() { # B out
  python3 -I - "$here/form.json" "$1" "$2" <<'PY'
import json, sys
path, b, out = sys.argv[1:4]
q = json.load(open(path))["bodies"][b]["body"]["compositeQuery"]["queries"]
assert len(q) == 1
open(out, "w").write(q[0]["spec"]["query"])
PY
}
mutate() { # src dst old new
  python3 -I - "$1" "$2" "$3" "$4" <<'PY'
import sys
src, dst, old, new = sys.argv[1:5]
t = open(src).read()
assert t.count(old) == 1, "pattern %r occurs %d times" % (old, t.count(old))
open(dst, "w").write(t.replace(old, new))
PY
}
flat() { tr '\n' '|' < "$1"; }

bodies=$(python3 -I "$here/fixture.py" bodies)
[ "$(python3 -I -c 'import json,sys; print(" ".join(json.load(open(sys.argv[1]))["bodies"].keys()))' "$here/form.json")" = "$bodies" ] || { echo "FAIL: form.json body list != fixture body list"; exit 1; }
for b in $bodies; do
  extract "$b" "$work/$b.sql"
  python3 -I "$here/fixture.py" checksql "$b" "$work/$b.sql" || { echo "FAIL: $b sql window check"; status=1; continue; }
  case "$b" in G0) cap='NOT BETWEEN 1 AND 1' ;; *) cap='NOT BETWEEN 1 AND 19000000' ;; esac
  mutate "$work/$b.sql" "$work/$b.fire.sql" "$cap" 'NOT BETWEEN 1 AND 0'
  for arm in $(python3 -I "$here/fixture.py" arms "$b"); do
    for t in signoz_traces.signoz_index_v3 signoz_logs.logs_v2 signoz_metrics.samples_v4 signoz_metrics.time_series_v4 signoz_metrics.time_series_v4_1day; do ch -q "TRUNCATE TABLE $t"; done
    python3 -I "$here/fixture.py" insert "$b" "$arm" > "$work/ins.sql"
    docker cp "$work/ins.sql" ch:/tmp/ins.sql
    ch --queries-file /tmp/ins.sql || { echo "FAIL: $b $arm insert"; status=1; continue; }
    python3 -I "$here/fixture.py" want "$b" "$arm" > "$work/want.tsv"
    sqlfile="$work/$b.sql"; [ "$arm" = fire ] && sqlfile="$work/$b.fire.sql"
    docker cp "$sqlfile" ch:/tmp/q.sql
    rc=0
    ch --query_id "fcs-sig3-${b}-${arm}-$(date +%s)-$RANDOM" --format TSV --queries-file /tmp/q.sql > "$work/out.tsv" 2> "$work/err.txt" || rc=$?
    if [ "$(head -c 6 "$work/want.tsv")" = "@ERROR" ]; then
      if [ "$rc" -ne 0 ] && grep -q 'STOP-COST-GATE' "$work/err.txt"; then echo "PASS: $b $arm"
      else echo "FAIL: $b $arm got=rc=${rc} out=$(flat "$work/out.tsv") err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=STOP-COST-GATE"; status=1; fi
    elif [ "$rc" -ne 0 ]; then
      echo "FAIL: $b $arm got=rc=${rc} err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=$(flat "$work/want.tsv")"; status=1
    elif diff -q "$work/want.tsv" "$work/out.tsv" >/dev/null; then echo "PASS: $b $arm"
    else echo "FAIL: $b $arm got=$(flat "$work/out.tsv") want=$(flat "$work/want.tsv")"; status=1; fi
  done
done
exit "$status"
