#!/usr/bin/env python3
# Throwaway fixture for the fcs SigNoz CI cell (SIG-LIVE-3 re-read bodies). Synthetic values only. Stdlib only.
# Modes: bodies | arms B | insert B ARM | want B ARM | checksql B FILE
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
    return {"pass": (base, want), "not_exercised": (ne, ne_want), "no_series": (nos, nos_want), "fire": (base, ERR), "empty_day": (out[:4], ERR)}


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
    return {"pass": (base, want), "fail": (fail, fail_want), "zero_rows": (ne, ""), "fire": (base, ERR), "empty_day": (out[:2], ERR)}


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
    return {"pass": (base, want), "trunc_increase": (inc, inc_want), "not_exercised": (ne, ne_want), "zero_rows": (dist, ""),
            "fire": (base, ERR), "empty_day": (prevday, ERR)}


def g3b():
    t24, d1 = G3S_MS - DAY * 1000, END_S * 1000
    opn = "sync_dispatch_backfill_open_runs"
    other = [ser(opn, 306, "{}", t24 + 1000), smp(opn, 306, t24 + 2000, 1)]
    nextday = [ser(TRC, 307, "{}", d1 + 1000), smp(TRC, 307, d1 + 1000, 5)]
    base = [ser(TRC, 307, "{}", t24 + 1000), smp(TRC, 307, t24 - 1000, 0), smp(TRC, 307, t24 + 1000, 4), smp(TRC, 307, d1 - 1000, 4)] + other + nextday
    want = lines([mrow(TRC, "{}", [4, 4], d1 - 1000)])
    inc = base + [smp(TRC, 307, t24 + 5000, 6)]
    inc_want = lines([mrow(TRC, "{}", [4, 6, 4], d1 - 1000)])
    return {"pass": (base, want), "trunc_increase": (inc, inc_want), "zero_rows": (other + nextday, ""), "fire": (base, ERR), "empty_day": (nextday, ERR)}


def g0():
    a, b = iso("2026-11-22T06:00:00Z") * 1000, iso("2026-12-01T06:00:00Z") * 1000
    outside = [ser(TRC, 9, "{}", iso("2026-11-21T06:00:00Z") * 1000), smp(TRC, 9, iso("2026-12-02T06:00:00Z") * 1000, 1)]
    rows = [ser(TRC, 1, "{}", a), ser(TRC, 2, "{}", a + 3600000), ser(TRC, 1, "{}", b), smp(TRC, 1, a, 1), smp(TRC, 1, a + 1, 1), smp(TRC, 1, b, 1)] + outside
    want = lines(["samples_v4\t20261122\t2", "samples_v4\t20261201\t1", "time_series_v4\t20261122\t2", "time_series_v4\t20261201\t1",
                  "time_series_v4_1day\t20261122\t2", "time_series_v4_1day\t20261201\t1"])
    return {"pass": (rows, want), "fire": (rows, ERR)}


def logpre(rows, sd):
    return rows + [sd]


def lw(*v):
    return "\t".join(str(x) for x in v) + "\n"


def g4():
    L = lambda body, t, svc=Q, res="map", pod=QPOD: lg(svc, body, t, pod=pod, res=res)
    base = [L(CANCEL, T0 + i) for i in range(3)] + [L("query-api: request served", T0 + 3), L("query-api: cache warm", T0 + 4)]
    rs = lambda res, svc=Q: [L(r[1]["body"], r[1]["ns"] // 10**9, svc, res) for r in base]
    sd = L(CANCEL, G4_S - 600)
    ok = lw(5, 5, 0, 5, 0, 3, 0, 0, DAY0)
    arms = {"pass": (logpre(base, sd), ok),
            "fail": (logpre(base + [L(BAD_CANCEL, T0 + 5)], sd), lw(6, 6, 0, 6, 0, 3, 1, 0, DAY0)),
            "not_exercised": (logpre(base[3:], sd), lw(2, 2, 0, 2, 0, 0, 0, 0, DAY0)),
            "wrong_name": (logpre(rs("map", "query-api"), sd), lw(5, 0, 0, 5, 0, 3, 0, 0, DAY0)),
            "mut_svc": (logpre(base + [lg("other-svc", BAD_CANCEL, T0 + 5, pod="other-pod-1")], sd), ok),
            "mut_end": (logpre(base + [lg(Q, BAD_CANCEL, 0, ns=END_S * 10**9, pod=QPOD)], sd), ok),
            "json_only": (logpre(rs("json"), sd), lw(5, 0, 5, 0, 5, 3, 0, 0, DAY0)),
            "json_fail": (logpre(base + [L(BAD_CANCEL, T0 + 5, res="json")], sd), lw(6, 5, 1, 5, 1, 3, 1, 0, DAY0)),
            "json_wrong_name": (logpre(rs("json", "query-api"), sd), lw(5, 0, 0, 0, 5, 3, 0, 0, DAY0)),
            "both_cols": (logpre(rs("both"), sd), lw(5, 5, 5, 5, 5, 3, 0, 0, DAY0)),
            "no_res": (logpre(rs("none"), sd), lw(0, 0, 0, 0, 0, 0, 0, 0, "1970-01-01")),
            "mut_svc_json": (logpre(base + [lg("other-svc", BAD_CANCEL, T0 + 5, pod="other-pod-1", res="json")], sd), ok),
            "fire": (logpre(base, sd), ERR), "pre_ttl": (base, ERR)}
    return arms


def g5():
    base = [sp(Q, "query-api.analytics", T0), sp(Q, "query-api.analytics", T0 + 1), sp(Q, "query-api.operatingReview", T0 + 2), sp(Q, "query-api.http", T0 + 3)]
    sd = sp(Q, "query-api.analytics", G5_S - 600, 1)
    return {"pass": (logpre(base, sd), "4\t3\t0\t2\t1\t0\t0\t%s\n" % DAY0),
            "fail": (logpre(base + [sp(Q, "query-api.analytics", T0 + 4, 1)], sd), "5\t4\t1\t3\t1\t0\t0\t%s\n" % DAY0),
            "not_exercised": (logpre(base[3:], sd), "1\t0\t0\t0\t0\t0\t0\t%s\n" % DAY0),
            "wrong_name": (logpre([sp("query-api", r[1]["name"], r[1]["ts"]) for r in base[:3]], sd), "0\t0\t0\t0\t0\t0\t3\t%s\n" % DAY0),
            "mut_other": (logpre(base + [sp("other-svc", "other.op", T0 + 5, 1)], sd), "4\t3\t0\t2\t1\t0\t0\t%s\n" % DAY0),
            "fire": (logpre(base, sd), ERR), "pre_ttl": (base, ERR)}


def g6():
    L = lambda body, t, svc=Q, res="map": lg(svc, body, t, pod=QPOD, res=res)
    base = [L("query-api: request served %d" % i, T0 + i) for i in range(4)]
    rs = lambda res, svc=Q: [L(r[1]["body"], r[1]["ns"] // 10**9, svc, res) for r in base]
    sd = L("query-api: home resolver error unwrap chain: pre", G5_S - 600)
    bad = "query-api: home resolver error unwrap chain: x"
    return {"pass": (logpre(base, sd), lw(4, 4, 0, 4, 0, 0, DAY0)),
            "fail": (logpre(base + [L(bad, T0 + 5)], sd), lw(5, 5, 0, 5, 0, 1, DAY0)),
            "wrong_name": (logpre(rs("map", "query-api"), sd), lw(4, 0, 0, 4, 0, 0, DAY0)),
            "json_only": (logpre(rs("json"), sd), lw(4, 0, 4, 0, 4, 0, DAY0)),
            "json_fail": (logpre(base + [L(bad, T0 + 5, res="json")], sd), lw(5, 4, 1, 4, 1, 1, DAY0)),
            "json_wrong_name": (logpre(rs("json", "query-api"), sd), lw(4, 0, 0, 0, 4, 0, DAY0)),
            "both_cols": (logpre(rs("both"), sd), lw(4, 4, 4, 4, 4, 0, DAY0)),
            "no_res": (logpre(rs("none"), sd), lw(0, 0, 0, 0, 0, 0, "1970-01-01")),
            "fire": (logpre(base, sd), ERR), "pre_ttl": (base, ERR)}


def g7():
    base = [lg(v, "stream: ok", T0 + i, pod=SPOD[v]) for i, v in enumerate(STREAM)]
    rs = lambda res: [lg(v, "stream: ok", T0 + i, pod=SPOD[v], res=res) for i, v in enumerate(STREAM)]
    sd = lg(STREAM[1], CLOSED, G7_S - 600, pod=SPOD[STREAM[1]])
    per = lambda *r: lines(["%s\t%s" % (v, "\t".join(str(x) for x in c)) for v, c in zip(STREAM, r)])
    m1, z = (1, 0, 1, 0, 0), (0, 0, 0, 0, 0)
    fail_want = per(m1, (2, 0, 2, 0, 1), m1)
    return {"pass": (logpre(base, sd), per(m1, m1, m1)),
            "fail": (logpre(base + [lg(STREAM[1], CLOSED, T0 + 10, pod=SPOD[STREAM[1]])], sd), fail_want),
            "fail_attr": (logpre(base + [lg(STREAM[1], "stream: ok", T0 + 10, attrs={"error": CLOSED}, pod=SPOD[STREAM[1]])], sd), fail_want),
            "not_exercised": (logpre(base[:2], sd), per(m1, m1, z)),
            "wrong_name": (logpre(base[:2] + [lg("dev-health-ops", "stream: ok", T0 + 2, pod=SPOD[STREAM[2]])], sd), per(m1, m1, (0, 0, 1, 0, 0))),
            "json_only": (logpre(rs("json"), sd), per(*[(0, 1, 0, 1, 0)] * 3)),
            "json_fail": (logpre(base + [lg(STREAM[1], CLOSED, T0 + 10, pod=SPOD[STREAM[1]], res="json")], sd), per(m1, (1, 1, 1, 1, 1), m1)),
            "json_wrong_name": (logpre(base[:2] + [lg("dev-health-ops", "stream: ok", T0 + 2, pod=SPOD[STREAM[2]], res="json")], sd), per(m1, m1, (0, 0, 0, 1, 0))),
            "both_cols": (logpre(rs("both"), sd), per(*[(1, 1, 1, 1, 0)] * 3)),
            "no_res": (logpre(rs("none"), sd), per(z, z, z)),
            "fire": (logpre(base, sd), ERR), "pre_ttl": (base, ERR)}


def all_arms():
    a = {"G0": g0()}
    for d0 in G1_DAYS:
        a["G1_" + ymd8(d0)[4:]] = g1_day(d0)
    for d0 in G2_DAYS:
        a["G2_" + ymd8(d0)[4:]] = g2_day(d0)
    a.update({"G3a": g3a(), "G3b": g3b(), "G4": g4(), "G5": g5(), "G6": g6(), "G7": g7()})
    return a


def window_literals(b):
    if b.startswith("G1_") or b.startswith("G2_"):
        days, st = (G1_DAYS, G1_S) if b.startswith("G1_") else (G2_DAYS, G2_S)
        d0 = [d for d in days if ymd8(d)[4:] == b[3:]][0]
        lo, hi = win(st, d0)
        return [lo, hi, d0 * 1000, (d0 + DAY) * 1000]
    return {"G0": [], "G3a": [G3S_MS, G3E_MS, END_S * 1000], "G3b": [G3S_MS - DAY * 1000, END_S * 1000, (END_S - DAY) * 1000],
            "G4": [G4_S * 10**9, END_S * 10**9], "G5": [G5_S * 1000, END_S * 1000], "G6": [G5_S * 10**9, END_S * 10**9],
            "G7": [G7_S * 10**9, END_S * 10**9]}[b]


def q(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def inserts(rows):
    out = []
    for r in rows:
        k = r[0]
        if k == "series":
            out.append("INSERT INTO signoz_metrics.time_series_v4 (metric_name, fingerprint, unix_milli, labels) VALUES (%s, %d, %d, %s);" % (q(r[1]), r[2], r[4], q(r[3])))
        elif k == "sample":
            out.append("INSERT INTO signoz_metrics.samples_v4 (metric_name, fingerprint, unix_milli, value) VALUES (%s, %d, %d, %s);" % (q(r[1]), r[2], r[3], repr(float(r[4]))))
        elif k == "log":
            d = r[1]
            sec = d["ns"] // 10**9
            attrs = "map(" + ", ".join("%s, %s" % (q(a), q(b)) for a, b in d["attrs"].items()) + ")"
            kv = {"service.name": d["svc"]}
            if d["pod"] is not None:
                kv["k8s.pod.name"] = d["pod"]
            in_map, in_json = d["res"] in ("map", "both"), d["res"] in ("json", "both")
            res = "map(" + ", ".join("%s, %s" % (q(a), q(b)) for a, b in kv.items()) + ")" if in_map else "map()"
            rjson = q(json.dumps(kv if in_json else {}))
            out.append("INSERT INTO signoz_logs.logs_v2 (ts_bucket_start, resource_fingerprint, timestamp, observed_timestamp, id, body, severity_text, attributes_string, resources_string, resource) VALUES (%d, %s, %d, %d, %s, %s, 'INFO', %s, %s, %s);" % (
                sec // 1800 * 1800, q("fp-" + d["svc"]), d["ns"], d["ns"], q("id-%d-%d" % (d["ns"], len(out))), q(d["body"]), attrs, res, rjson))
        elif k == "span":
            d = r[1]
            ts = datetime.datetime.fromtimestamp(d["ts"], datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + ".000000000"
            n = len(out)
            out.append("INSERT INTO signoz_traces.signoz_index_v3 (ts_bucket_start, resource_fingerprint, timestamp, trace_id, span_id, name, has_error, resources_string) VALUES (%d, %s, %s, '%032x', '%016x', %s, %d, map('service.name', %s));" % (
                d["ts"] // 1800 * 1800, q("fp-" + d["svc"]), q(ts), n + 1, n + 1, q(d["name"]), d["err"], q(d["svc"])))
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
