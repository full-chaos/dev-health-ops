#!/usr/bin/env bash
# Throwaway: executes the SigNoz bodies of form.json (SIG-LIVE-7 CI text, CARD-LIVE-5) on ClickHouse $CH_IMAGE (one-shard cluster 'cluster').
# Metric bodies M_1202 / M_1203: the WANT arms, a prune arm, a fire arm per gate cap (literal set to 0) and a data mutant per gate; each arm also
# checks the rows the body selected (system.query_log ProfileEvents['SelectedRows'] of its query_id, META rows for system-table reads).
# Log body L_REC: the WANT arms, the resource-column arms, the window-edge arm, the cost-gate fire and the PRE-TTL arm.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
: "${CH_IMAGE:?CH_IMAGE is required}"
sha12() { sha256sum "$1" | cut -c1-12; }
[ "$(sha12 "$here/form.json")" = 85c6824efc11 ] || { echo "FAIL: form.json sha12 $(sha12 "$here/form.json")"; exit 1; }
echo "PASS: form.json 85c6824efc11"

# CI clock guard: earliest fixture log row 2026-12-02T19:50:00Z (15 d TTL, ttl_only_drop_parts); metric rows from 2026-12-01T12:00:00Z (30 d TTL).
now_s=$(date -u +%s)
if [ "$now_s" -gt 1797292800 ]; then echo "FAIL: CI clock ${now_s} is past 2026-12-15T00:00:00Z"; exit 1; fi
work=$(mktemp -d)
status=0
META=10000

docker run -d --name ch --ulimit nofile=262144:262144 -v "$here/cluster.xml:/etc/clickhouse-server/config.d/cluster.xml:ro" "$CH_IMAGE" >/dev/null
trap 'docker rm -f ch >/dev/null 2>&1 || true' EXIT
for _ in $(seq 1 90); do
  if docker exec ch clickhouse-client -q 'SELECT 1' >/dev/null 2>&1; then break; fi
  sleep 2
done
ch() { docker exec ch clickhouse-client "$@"; }
echo "ClickHouse version(): $(ch -q 'SELECT version()')"
ch -q 'CREATE DATABASE signoz_metrics'
ch -q 'CREATE DATABASE signoz_logs'
for ddl in ddl_metrics.sql ddl_logs.sql; do
  docker cp "$here/$ddl" "ch:/tmp/$ddl"
  ch --queries-file "/tmp/$ddl" || { echo "FAIL: DDL $ddl"; exit 1; }
done
for t in samples_v4 time_series_v4 time_series_v4_1day; do ch -q "SYSTEM STOP MERGES signoz_metrics.$t"; done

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
  kind=$(python3 -I "$here/fixture.py" kind "$b")
  if [ "$kind" = metric ]; then
    mutate "$work/$b.sql" "$work/$b.fire_clu.sql" "NOT BETWEEN 1 AND 1 OR" "NOT BETWEEN 1 AND 0 OR"
    mutate "$work/$b.sql" "$work/$b.fire_ts.sql" "NOT BETWEEN 1 AND 500000," "NOT BETWEEN 1 AND 0,"
    mutate "$work/$b.sql" "$work/$b.fire_key.sql" "NOT BETWEEN 0 AND 64 OR" "NOT BETWEEN 0 AND 0 OR"
    mutate "$work/$b.sql" "$work/$b.fire_slack.sql" ") > 4500000," ") > 0,"
    mutate "$work/$b.sql" "$work/$b.fire_k.sql" ") > 3500000," ") > 0,"
    python3 -I "$here/fixture.py" bound "$b" > "$work/$b.bound.sql"
  else
    mutate "$work/$b.sql" "$work/$b.fire.sql" "NOT BETWEEN 1 AND 19000000" "NOT BETWEEN 1 AND 0"
  fi
  for arm in $(python3 -I "$here/fixture.py" arms "$b"); do
    for t in signoz_metrics.samples_v4 signoz_metrics.time_series_v4 signoz_metrics.time_series_v4_1day signoz_logs.logs_v2; do ch -q "TRUNCATE TABLE $t"; done
    python3 -I "$here/fixture.py" insert "$b" "$arm" > "$work/ins.sql"
    docker cp "$work/ins.sql" ch:/tmp/ins.sql
    ch --queries-file /tmp/ins.sql || { echo "FAIL: $b $arm insert"; status=1; continue; }
    python3 -I "$here/fixture.py" want "$b" "$arm" > "$work/want.tsv"
    sqlfile="$work/$b.sql"
    case "$arm" in fire*) sqlfile="$work/$b.$arm.sql" ;; esac
    tzopt=()
    [ "$arm" = tz ] && tzopt=(--session_timezone=Pacific/Kiritimati)
    docker cp "$sqlfile" ch:/tmp/q.sql
    rc=0
    qid="fcs-sig7-${b}-${arm}-$(date +%s)-$RANDOM"
    ch "${tzopt[@]}" --query_id "$qid" --format TSV --queries-file /tmp/q.sql > "$work/out.tsv" 2> "$work/err.txt" || rc=$?
    info=""
    if [ "$kind" = metric ]; then
      ch -q "SYSTEM FLUSH LOGS"
      qlog=$(ch -q "SELECT count(), toUInt64(ifNull(max(ProfileEvents['SelectedRows']), 0)) FROM system.query_log WHERE query_id = '$qid' AND type != 'QueryStart' FORMAT TSV")
      read -r qn sel <<< "$qlog"
      [ "$qn" -ge 1 ] || { echo "FAIL: $b $arm no query_log row"; status=1; continue; }
      docker cp "$work/$b.bound.sql" ch:/tmp/bound.sql
      bnd=$(ch --format TSV --queries-file /tmp/bound.sql) || { echo "FAIL: $b $arm bound query"; status=1; continue; }
      read -r t_rows e_keys k_rows sl_rows <<< "$bnd"
      lvl=$(python3 -I "$here/fixture.py" level "$b" "$arm")
      case "$lvl" in
        L1) lim=$META ;;
        L2) lim=$(( t_rows + META )) ;;
        L3) lim=$(( 2 * t_rows + k_rows + sl_rows + META )) ;;
        *) lim=$(( 4 * t_rows + 2 * (k_rows + sl_rows) + META )) ;;
      esac
      [ "$arm" = prune ] && [ $(( 4 * sel )) -gt 1000000 ] && lim=-1
      [ "$arm" = mut_k ] && [ "$sel" -lt 3500001 ] && lim=-1
      info=" selected_rows ${sel} <= ${lim} (${lvl} t=${t_rows} e=${e_keys} k=${k_rows} sl=${sl_rows})"
      if [ "$sel" -gt "$lim" ] || [ "$lim" -lt 0 ]; then echo "FAIL: $b $arm$info"; status=1; continue; fi
    fi
    if [ "$(head -c 6 "$work/want.tsv")" = "@ERROR" ]; then
      if [ "$rc" -ne 0 ] && grep -q 'STOP-COST-GATE' "$work/err.txt"; then echo "PASS: $b $arm$info"
      else echo "FAIL: $b $arm got=rc=${rc} out=$(flat "$work/out.tsv") err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=STOP-COST-GATE"; status=1; fi
    elif [ "$rc" -ne 0 ]; then
      echo "FAIL: $b $arm got=rc=${rc} err=$(head -c 300 "$work/err.txt" | tr '\n' ' ') want=$(flat "$work/want.tsv")"; status=1
    elif diff -q "$work/want.tsv" "$work/out.tsv" >/dev/null; then echo "PASS: $b $arm$info"
    else echo "FAIL: $b $arm got=$(flat "$work/out.tsv") want=$(flat "$work/want.tsv")"; status=1; fi
  done
done
exit "$status"
