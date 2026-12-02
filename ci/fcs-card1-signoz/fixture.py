#!/usr/bin/env python3
# Throwaway fixture for the fcs SigNoz CI cell (SIG-LIVE-6 metric bodies, FORM-LIVE-9). Synthetic values only. Stdlib only.
# Modes: bodies | arms B | insert B ARM | want B ARM | checksql B FILE | level B ARM | bound B
import calendar
import datetime
import json
import sys

ERR = "@ERROR STOP-COST-GATE"
DAY = 86400


def iso(s):
    return calendar.timegm(datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").timetuple())


END_S = iso("2026-12-01T00:00:00Z")
G1_S = iso("2026-11-22T09:00:00Z")
G2_S = iso("2026-11-24T09:00:00Z")
G3S_MS = iso("2026-12-01T10:00:00Z") * 1000
G3E_MS = G3S_MS + 132000
G4_S = iso("2026-11-22T02:00:00Z")
G5_S = iso("2026-11-21T05:00:00Z")
G7_S = iso("2026-11-28T05:00:00Z")
G1_DAYS = [iso("2026-11-22T00:00:00Z") + i * DAY for i in range(9)]
G2_DAYS = [iso("2026-11-24T00:00:00Z") + i * DAY for i in range(7)]
T0 = iso("2026-11-30T12:00:00Z")  # log / span row time inside every log window
DAY0 = "2026-11-30"
Q = "dev-health-query-api"
QPOD = "dev-health-ops-query-api-6c8d9f7b5-q2w4e"
BAD_CANCEL = "query-api: work_units: degraded to 503 Data unavailable: err=context canceled"
CLOSED = "write: use of closed network connection"
CANCEL = "analytics: query cancelled by the client"
STREAM = ["dev-health-go-stream-external", "dev-health-go-stream-ingest", "dev-health-go-stream-pagerduty"]
SPOD = {v: "dev-health-ops-go-stream-%s-7b9c8d6f5-k3m5n" % v.rsplit("-", 1)[1] for v in STREAM}
TRC = "sync_dispatch_backfill_wait_truncated_total"


def ymd(ts_s):
    return datetime.datetime.fromtimestamp(ts_s, datetime.timezone.utc).strftime("%Y-%m-%d")


def ymd8(ts_s):
    return ymd(ts_s).replace("-", "")


def num(v):
    return str(int(v)) if float(v) == int(v) else repr(float(v))


def lg(svc, body, ts_s, attrs=None, ns=None, pod=None, res="map"):
    # res: which resource column holds service.name / k8s.pod.name: map (resources_string), json (resource), both, none
    return ("log", {"svc": svc, "pod": pod, "body": body, "ns": ns if ns is not None else ts_s * 10**9, "attrs": attrs or {}, "res": res})


def sp(svc, name, ts_s, err=0):
    return ("span", {"svc": svc, "name": name, "ts": ts_s, "err": err})


def ser(metric, fp, labels, ms):
    return ("series", metric, fp, labels, ms)


def smp(metric, fp, ms, val):
    return ("sample", metric, fp, ms, val)


def mrow(metric, lbl, vals, last_ms):
    return "\t".join([metric, lbl, str(len(vals)), num(max(vals)), num(min(vals)), str(sum(1 for v in vals if v > 0)), ymd(last_ms // 1000)])


def lines(rows):
    return "".join(r + "\n" for r in rows)


def win(start_s, d0):
    return max(start_s, d0) * 1000, min(END_S, d0 + DAY) * 1000


def g1_day(d0):
    lo, hi = win(G1_S, d0)
    tot = "sync_dispatch_post_sync_redrive_total"
    skp = "sync_dispatch_post_sync_redrive_skipped_window"
    lab = '{"outcome":"rearmed"}'
    m = lo + (hi - lo) // 2
    prev, nxt = (d0 - DAY // 2) * 1000, (d0 + DAY + DAY // 2) * 1000
    out = [ser(tot, 101, lab, prev), smp(tot, 101, prev, 9), ser(tot, 101, lab, nxt), smp(tot, 101, nxt, 9), smp(tot, 101, lo - 1, 7)]
    base = [ser(tot, 101, lab, m), ser(skp, 102, "{}", m), smp(tot, 101, m, 0), smp(tot, 101, m + 60000, 2), smp(skp, 102, m, 0)] + out
    want = lines([mrow(skp, "{}", [0], m), mrow(tot, lab, [0, 2], m + 60000)])
    ne = [ser(tot, 101, lab, m), ser(skp, 102, "{}", m), smp(tot, 101, m, 0), smp(skp, 102, m, 0)] + out
    ne_want = lines([mrow(skp, "{}", [0], m), mrow(tot, lab, [0], m)])
    nos = [ser(skp, 102, "{}", m), smp(skp, 102, m, 0)] + out
    nos_want = lines([mrow(skp, "{}", [0], m)])
    return {"pass": (base, want), "not_exercised": (ne, ne_want), "no_series": (nos, nos_want), "empty_day": (out[:4], ERR)}


def g2_day(d0):
    lo, hi = win(G2_S, d0)
    rev = "dev_health_testops_report_slots_revived_total"
    ret = "dev_health_provider_report_retraction_limited_total"
    lcap = '{"provider":"github","reason":"legacy_ids_capped"}'
    loth = '{"provider":"github","reason":"other"}'
    lsuite = '{"provider":"github","reason":"suite_rows_only"}'
    m = lo + (hi - lo) // 2
    prev = (d0 - DAY // 2) * 1000
    out = [ser(ret, 204, loth, prev), smp(ret, 204, prev, 3), smp(ret, 202, lo - 1, 4)]
    base = [ser(rev, 201, "{}", m), ser(ret, 202, lcap, m), ser(ret, 203, lsuite, m), smp(rev, 201, m, 1), smp(ret, 202, m, 2), smp(ret, 203, m, 5)] + out
    want = lines([mrow(ret, lcap, [2], m), mrow(rev, "{}", [1], m)])
    fail = base + [ser(ret, 204, loth, m), smp(ret, 204, m, 1)]
    fail_want = lines([mrow(ret, lcap, [2], m), mrow(ret, loth, [1], m), mrow(rev, "{}", [1], m)])
    ne = [ser(ret, 203, lsuite, m), smp(ret, 203, m, 5)] + out
    return {"pass": (base, want), "fail": (fail, fail_want), "zero_rows": (ne, ""), "empty_day": (out[:2], ERR)}


def g3a():
    s, e, d0 = G3S_MS, G3E_MS, END_S * 1000
    units = "sync_dispatch_backfill_wait_units"
    held = "sync_dispatch_backfill_wait_held_back_units"
    rok = "sync_dispatch_backfill_wait_read_ok"
    opn = "sync_dispatch_backfill_open_runs"
    lp = '{"provider":"github","cost_class":"medium","state":"planned"}'
    lh = '{"provider":"github","cost_class":"medium"}'
    dist = [ser(units, 302, '{"provider":"gitlab","cost_class":"medium","state":"planned"}', s), ser(units, 303, '{"provider":"github","cost_class":"heavy","state":"planned"}', s),
            smp(units, 302, s + 1000, 5), smp(units, 303, s + 1000, 5)]
    prevday = [ser(TRC, 307, "{}", d0 - 3600000), smp(TRC, 307, d0 - 1000, 3)]
    gauge = [ser(units, 301, lp, s), ser(held, 304, lh, s), ser(rok, 305, "{}", s), ser(opn, 306, "{}", s), ser(TRC, 307, "{}", s),
             smp(units, 301, s + 1000, 2), smp(units, 301, e, 8), smp(held, 304, s + 1000, 1), smp(rok, 305, s + 1000, 1),
             smp(opn, 306, s - 1, 9), smp(opn, 306, s + 1000, 1), smp(TRC, 307, d0 + 3600000, 4), smp(TRC, 307, s + 1000, 4)]
    base = gauge + dist + prevday
    last = s + 1000
    want = lines([mrow(opn, "{}", [1], last), mrow(held, lh, [1], last), mrow(rok, "{}", [1], last), mrow(TRC, "{}", [4, 4], last), mrow(units, lp, [2], last)])
    inc = base + [smp(TRC, 307, s + 2000, 6)]
    inc_want = lines([mrow(opn, "{}", [1], last), mrow(held, lh, [1], last), mrow(rok, "{}", [1], last), mrow(TRC, "{}", [4, 4, 6], s + 2000), mrow(units, lp, [2], last)])
    ne = [ser(units, 301, lp, s), smp(units, 301, s + 1000, 0)] + dist
    ne_want = lines([mrow(units, lp, [0], s + 1000)])
    return {"pass": (base, want), "trunc_increase": (inc, inc_want), "not_exercised": (ne, ne_want), "zero_rows": (dist, ""), "empty_day": (prevday, ERR)}


def g3b():
    t24, d1 = G3S_MS - DAY * 1000, END_S * 1000
    opn = "sync_dispatch_backfill_open_runs"
    other = [ser(opn, 306, "{}", t24 + 1000), smp(opn, 306, t24 + 2000, 1)]
    nextday = [ser(TRC, 307, "{}", d1 + 1000), smp(TRC, 307, d1 + 1000, 5)]
    base = [ser(TRC, 307, "{}", t24 + 1000), smp(TRC, 307, t24 - 1000, 0), smp(TRC, 307, t24 + 1000, 4), smp(TRC, 307, d1 - 1000, 4)] + other + nextday
    want = lines([mrow(TRC, "{}", [4, 4], d1 - 1000)])
    inc = base + [smp(TRC, 307, t24 + 5000, 6)]
    inc_want = lines([mrow(TRC, "{}", [4, 6, 4], d1 - 1000)])
    return {"pass": (base, want), "trunc_increase": (inc, inc_want), "zero_rows": (other + nextday, ""), "empty_day": (nextday, ERR)}



M_G1 = ["sync_dispatch_post_sync_redrive_total", "sync_dispatch_post_sync_redrive_skipped_window"]
M_G2 = ["dev_health_testops_report_slots_revived_total", "dev_health_provider_report_retraction_limited_total"]
M_G3A = ["sync_dispatch_backfill_wait_units", "sync_dispatch_backfill_wait_held_back_units", "sync_dispatch_backfill_wait_read_ok", "sync_dispatch_backfill_open_runs", TRC]
M_G3B = [TRC]
BULK = 1000000
L1 = ("fire_clu", "fire_ts", "tz", "empty_day", "mut_ts")
L2 = ("fire_key", "fire_slack", "mut_key", "mut_slack")
L3 = ("fire_k", "mut_k")


def raw(sql):
    return ("raw", sql)


def base_keys(rows, M, dk):
    return len({r[1] for r in rows if r[0] == "series" and r[1] in M and dk <= r[4] < dk + DAY * 1000})


def ts1(metric, env, fp, dk):
    return raw("INSERT INTO signoz_metrics.time_series_v4_1day (env, temporality, metric_name, fingerprint, unix_milli, labels) VALUES (%s, 'Unspecified', %s, %d, %d, '{}');" % (q(env), q(metric), fp, dk))


def gate_arms(arms, M, dk):
    base, want = arms["pass"]
    e0 = base_keys(base, M, dk)
    prune = raw("INSERT INTO signoz_metrics.samples_v4 (env, temporality, metric_name, fingerprint, unix_milli, value) SELECT 'default', ['Unspecified', 'Cumulative', 'Delta'][number %% 3 + 1], ['aa_bulk', 'mm_bulk', 'zz_bulk'][intDiv(number, 3) %% 3 + 1], number %% 5000, %d + number %% 86400000, 1 FROM numbers(%d);" % (dk, BULK))
    ts_bulk = raw("INSERT INTO signoz_metrics.time_series_v4_1day (env, temporality, metric_name, fingerprint, unix_milli, labels) SELECT 'default', 'Unspecified', 'zz_bulk', number, %d, '{}' FROM numbers(500001);" % dk)
    keys = lambda n: [ts1(M[0], "e%02d" % i, 900 + i, dk) for i in range(n)]
    slab = [raw("INSERT INTO signoz_metrics.samples_v4 (metric_name, fingerprint, unix_milli, value) SELECT 'zz_bulk', number %% 5000, %d + number %% 86400000, 1 FROM numbers(950000);" % dk) for _ in range(6)]
    kbulk = raw("INSERT INTO signoz_metrics.samples_v4 (metric_name, fingerprint, unix_milli, value) SELECT %s, 999, %d + number %% 86400000, 0 FROM numbers(3500001);" % (q(M[0]), dk))
    arms["prune"] = (base + [prune], want)
    for a in ("fire_clu", "fire_ts", "fire_key", "fire_slack", "fire_k", "tz"):
        arms[a] = (base, ERR)
    arms["mut_ts"] = (base + [ts_bulk], ERR)
    arms["mut_key"] = (base + keys(65), ERR)
    arms["mut_slack"] = (base + keys(64 - e0) + slab, ERR)
    arms["mut_k"] = (base + [ser(M[0], 999, "{}", dk), kbulk], ERR)
    return arms


def all_arms():
    a = {}
    for d0 in G1_DAYS:
        a["G1_" + ymd8(d0)[4:]] = gate_arms(g1_day(d0), M_G1, d0 * 1000)
    for d0 in G2_DAYS:
        a["G2_" + ymd8(d0)[4:]] = gate_arms(g2_day(d0), M_G2, d0 * 1000)
    a["G3a"] = gate_arms(g3a(), M_G3A, END_S * 1000)
    base, want = a["G3a"]["pass"]
    prev = raw("INSERT INTO signoz_metrics.samples_v4 (env, temporality, metric_name, fingerprint, unix_milli, value) SELECT 'default', 'Unspecified', 'sync_dispatch_backfill_wait_units', 301, %d + number %% 86400000, 7 FROM numbers(%d);" % ((END_S - DAY) * 1000, BULK))
    a["G3a"]["prev_bulk"] = (base + [prev], want)
    a["G3a"]["prev_bulk_r8"] = (base + [prev], want)
    a["G3b"] = gate_arms(g3b(), M_G3B, (END_S - DAY) * 1000)
    return a


def body_day(b):
    if b.startswith("G1_") or b.startswith("G2_"):
        days = G1_DAYS if b.startswith("G1_") else G2_DAYS
        return [d for d in days if ymd8(d)[4:] == b[3:]][0] * 1000, (M_G1 if b.startswith("G1_") else M_G2)
    return {"G3a": (END_S * 1000, M_G3A), "G3b": ((END_S - DAY) * 1000, M_G3B)}[b]


def bound_sql(b):
    dk, M = body_day(b)
    D = ymd8(dk // 1000)
    mlist = ", ".join(q(m) for m in M)
    keyset = "SELECT env, temporality, metric_name FROM signoz_metrics.time_series_v4_1day WHERE metric_name IN (%s) AND unix_milli >= %d AND unix_milli < %d" % (mlist, dk, dk + DAY * 1000)
    parts = "FROM system.parts WHERE active AND database = 'signoz_metrics' AND table = '%s' AND partition_id = '" + D + "'"
    return ("WITH (SELECT count() FROM (SELECT DISTINCT env, temporality, metric_name FROM signoz_metrics.time_series_v4_1day WHERE metric_name IN (%s) AND unix_milli >= %d AND unix_milli < %d)) AS e"
            " SELECT ifNull((SELECT sum(rows) %s), 0) AS t, e,"
            " (SELECT count() FROM signoz_metrics.samples_v4 WHERE (env, temporality, metric_name) IN (%s) AND unix_milli >= %d AND unix_milli < %d) AS k,"
            " ifNull((SELECT sum(least(rows, 16384 * e)) %s), 0) AS sl FORMAT TSV\n") % (mlist, dk, dk + DAY * 1000, parts % "time_series_v4_1day", keyset, dk, dk + DAY * 1000, parts % "samples_v4")


def level(arm):
    if arm.endswith("_r8"):
        return "R8"
    return "L1" if arm in L1 else "L2" if arm in L2 else "L3" if arm in L3 else "RUN"


def window_literals(b):
    if b.startswith("G1_") or b.startswith("G2_"):
        days, st = (G1_DAYS, G1_S) if b.startswith("G1_") else (G2_DAYS, G2_S)
        d0 = [d for d in days if ymd8(d)[4:] == b[3:]][0]
        lo, hi = win(st, d0)
        return [lo, hi, d0 * 1000, (d0 + DAY) * 1000]
    return {"G3a": [G3S_MS, G3E_MS, END_S * 1000], "G3b": [G3S_MS - DAY * 1000, END_S * 1000, (END_S - DAY) * 1000]}[b]


def q(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def inserts(rows):
    out = []
    for r in rows:
        k = r[0]
        if k == "raw":
            out.append(r[1])
        elif k == "series":
            out.append("INSERT INTO signoz_metrics.time_series_v4 (metric_name, fingerprint, unix_milli, labels) VALUES (%s, %d, %d, %s);" % (q(r[1]), r[2], r[4], q(r[3])))
        elif k == "sample":
            out.append("INSERT INTO signoz_metrics.samples_v4 (metric_name, fingerprint, unix_milli, value) VALUES (%s, %d, %d, %s);" % (q(r[1]), r[2], r[3], repr(float(r[4]))))
        else:
            raise SystemExit("bad row kind " + k)
    return "\n".join(out) + "\n"


def main():
    mode = sys.argv[1]
    arms = all_arms()
    if mode == "bodies":
        print(" ".join(arms.keys()))
        return
    b = sys.argv[2]
    if mode == "bound":
        sys.stdout.write(bound_sql(b))
        return
    if mode == "level":
        print(level(sys.argv[3]))
        return
    if mode == "checksql":
        sql = open(sys.argv[3]).read()
        for t in window_literals(b):
            assert str(t) in sql, "%s: window literal %d not in sql" % (b, t)
        return
    if mode == "arms":
        print(" ".join(arms[b].keys()))
    elif mode == "insert":
        sys.stdout.write(inserts(arms[b][sys.argv[3]][0]))
    elif mode == "want":
        w = arms[b][sys.argv[3]][1]
        sys.stdout.write(w + "\n" if w == ERR else w)
    else:
        raise SystemExit("bad mode")


main()
