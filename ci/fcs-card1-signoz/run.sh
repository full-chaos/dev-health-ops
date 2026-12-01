#!/usr/bin/env bash
# Throwaway: executes the SigNoz ClickHouse bodies G1..G9 of form.json on ClickHouse $CH_IMAGE (one-shard cluster 'cluster'):
# per body: pass / fail / not_exercised / mutant arms, the cost-gate fire, and the PRE-TTL arm (all bodies except G3).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
: "${CH_IMAGE:?CH_IMAGE is required}"
sha12() { sha256sum "$1" | cut -c1-12; }
[ "$(sha12 "$here/form.json")" = 4a834dedcc16 ] || { echo "FAIL: form.json sha12 $(sha12 "$here/form.json")"; exit 1; }
echo "PASS: form.json 4a834dedcc16"

# CI clock guard: earliest window start (G5/G6) 2026-11-21T05:00:00Z + 14 d; rows have 15 d TTL.
earliest_start_s=1795237200
now_s=$(date -u +%s)
if [ "$now_s" -gt $(( earliest_start_s + 14 * 86400 )) ]; then echo "FAIL: CI clock ${now_s} is past the earliest window start + 14 d"; exit 1; fi
# G3 window: inside the last 10 days of the CI clock (start now-5d day floor, 3 d long).
g3s=$(( now_s / 86400 * 86400 - 5 * 86400 )); g3e=$(( g3s + 3 * 86400 ))
echo "G3 window [$(( g3s * 1000 )), $(( g3e * 1000 )))"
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

extract() { # G out
  python3 -I - "$here/form.json" "$1" "$2" "$g3s" "$g3e" <<'PY'
import json, sys
path, g, out, s, e = sys.argv[1:6]
q = json.load(open(path))["bodies"][g]["body"]["compositeQuery"]["queries"]
assert len(q) == 1
sql = q[0]["spec"]["query"]
if g == "G3":
    sql = sql.replace("${START_MS}", str(int(s) * 1000)).replace("${END_MS}", str(int(e) * 1000))
open(out, "w").write(sql)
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

for g in G1 G2 G3 G4 G5 G6 G7 G8 G9; do
  extract "$g" "$work/$g.sql"
  python3 -I "$here/fixture.py" checksql "$g" "$work/$g.sql" "$g3s" "$g3e" || { echo "FAIL: $g sql window check"; status=1; continue; }
  case "$g" in G1|G2|G3) cap='NOT BETWEEN 1 AND 9990000' ;; *) cap='NOT BETWEEN 1 AND 19000000' ;; esac
  mutate "$work/$g.sql" "$work/$g.fire.sql" "$cap" 'NOT BETWEEN 1 AND 0'
  for arm in $(python3 -I "$here/fixture.py" arms "$g"); do
    ch -q 'TRUNCATE TABLE signoz_traces.signoz_index_v3'
    ch -q 'TRUNCATE TABLE signoz_logs.logs_v2'
    ch -q 'TRUNCATE TABLE signoz_metrics.samples_v4'
    ch -q 'TRUNCATE TABLE signoz_metrics.time_series_v4'
    python3 -I "$here/fixture.py" insert "$g" "$arm" "$g3s" "$g3e" > "$work/ins.sql"
    docker cp "$work/ins.sql" ch:/tmp/ins.sql
    ch --queries-file /tmp/ins.sql || { echo "FAIL: $g $arm insert"; status=1; continue; }
    python3 -I "$here/fixture.py" want "$g" "$arm" "$g3s" "$g3e" > "$work/want.tsv"
    sqlfile="$work/$g.sql"; [ "$arm" = fire ] && sqlfile="$work/$g.fire.sql"
    docker cp "$sqlfile" ch:/tmp/q.sql
    rc=0
    ch --query_id "fcs-card1-${g}-${arm}-$(date +%s)-$RANDOM" --format TSV --queries-file /tmp/q.sql > "$work/out.tsv" 2> "$work/err.txt" || rc=$?
    if [ "$(head -c 6 "$work/want.tsv")" = "@ERROR" ]; then
      if [ "$rc" -ne 0 ] && grep -q 'STOP-COST-GATE' "$work/err.txt"; then echo "PASS: $g $arm"
      else echo "FAIL: $g $arm got=rc=${rc} out=$(flat "$work/out.tsv") err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=STOP-COST-GATE"; status=1; fi
    elif [ "$rc" -ne 0 ]; then
      echo "FAIL: $g $arm got=rc=${rc} err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=$(flat "$work/want.tsv")"; status=1
    elif diff -q "$work/want.tsv" "$work/out.tsv" >/dev/null; then echo "PASS: $g $arm"
    else echo "FAIL: $g $arm got=$(flat "$work/out.tsv") want=$(flat "$work/want.tsv")"; status=1; fi
  done
done
exit "$status"
