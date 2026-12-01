#!/usr/bin/env python3
# Throwaway fixture for the fcs-card1 SigNoz CI cell. Synthetic values only. Stdlib only.
# Modes: arms G | insert G ARM G3START_S G3END_S | want G ARM G3START_S G3END_S | checksql G FILE G3START_S G3END_S
import calendar
import datetime
import sys

ERR = "@ERROR STOP-COST-GATE"


def iso(s):
    return calendar.timegm(datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").timetuple())


END_S = iso("2026-12-01T00:00:00Z")
START_S = {
    "G1": iso("2026-11-22T09:00:00Z"),
    "G2": iso("2026-11-24T09:00:00Z"),
    "G4": iso("2026-11-22T02:00:00Z"),
    "G5": iso("2026-11-21T05:00:00Z"),
    "G6": iso("2026-11-21T05:00:00Z"),
    "G7": iso("2026-11-28T05:00:00Z"),
    "G8": iso("2026-11-26T08:00:00Z"),
    "G9": iso("2026-11-24T18:00:00Z"),
}
T0 = iso("2026-11-30T12:00:00Z")  # row time inside every window
DAY0 = "2026-11-30"
Q = "query-api"
BAD_CANCEL = "query-api: work_units: degraded to 503 Data unavailable: err=context canceled"
CLOSED = "write: use of closed network connection"
CANCEL = "analytics: query cancelled by the client"
ATTR8 = "excluded_non_report_artifact_prefix_source_name"
MSG8 = "github tests chunk excluded artifacts by name prefix"
STREAM = ["dev-health-go-stream-external", "dev-health-go-stream-ingest", "dev-health-go-stream-pagerduty"]


def ymd(ts_s):
    return datetime.datetime.fromtimestamp(ts_s, datetime.timezone.utc).strftime("%Y-%m-%d")


def num(v):
    return str(int(v)) if float(v) == int(v) else repr(float(v))


def lg(svc, body, ts_s, attrs=None, ns=None):
    return ("log", {"svc": svc, "body": body, "ns": ns if ns is not None else ts_s * 10**9, "attrs": attrs or {}})


def sp(svc, name, ts_s, err=0):
    return ("span", {"svc": svc, "name": name, "ts": ts_s, "err": err})


def ser(metric, fp, labels, ms):
    return ("series", metric, fp, labels, ms)


def smp(metric, fp, ms, val):
    return ("sample", metric, fp, ms, val)


def mrow(metric, lbl, vals, last_day):
    return "\t".join([metric, lbl, str(len(vals)), num(max(vals)), num(min(vals)), str(sum(1 for v in vals if v > 0)), last_day])


def build(pass_rows, sd, pass_want, variants, pre_ttl=True):
    arms = {"pass": (pass_rows + [sd], pass_want)}
    for name, (rows, want) in variants.items():
        arms[name] = (rows + [sd], want)
    arms["fire"] = (pass_rows + [sd], ERR)
    if pre_ttl:
        arms["pre_ttl"] = (pass_rows, ERR)
    return arms


def lines(rows):
    return "".join(r + "\n" for r in rows)


def g1():
    s = START_S["G1"] * 1000
    tot = "sync_dispatch_post_sync_redrive_total"
    skp = "sync_dispatch_post_sync_redrive_skipped_window"
    lab = '{"outcome":"rearmed"}'
    d1, d2 = T0 - 5 * 86400, T0 - 4 * 86400  # 2026-11-25, 2026-11-26 12:00
    base = [ser(tot, 101, lab, d1 * 1000), ser(skp, 102, "{}", d1 * 1000),
            smp(tot, 101, d1 * 1000, 0), smp(tot, 101, d2 * 1000, 2), smp(skp, 102, d1 * 1000, 0)]
    sd = smp(tot, 101, s - 1800000, 9)
    want = lines([mrow(skp, "{}", [0], ymd(d1)), mrow(tot, lab, [0, 2], ymd(d2))])
    ne = [ser(tot, 101, lab, d1 * 1000), ser(skp, 102, "{}", d1 * 1000), smp(tot, 101, d1 * 1000, 0), smp(skp, 102, d1 * 1000, 0)]
    ne_want = lines([mrow(skp, "{}", [0], ymd(d1)), mrow(tot, lab, [0], ymd(d1))])
    return build(base, sd, want, {"not_exercised": (ne, ne_want), "mut_start": (base + [smp(tot, 101, s - 1, 7)], want)})


def g2():
    s = START_S["G2"] * 1000
    rev = "dev_health_testops_report_slots_revived_total"
    ret = "dev_health_provider_report_retraction_limited_total"
    lcap = '{"provider":"github","reason":"legacy_ids_capped"}'
    loth = '{"provider":"github","reason":"other"}'
    lsuite = '{"provider":"github","reason":"suite_rows_only"}'
    d = (T0 - 4 * 86400) * 1000
    ds = ymd(d // 1000)
    base = [ser(rev, 201, "{}", d), ser(ret, 202, lcap, d), ser(ret, 203, lsuite, d),
            smp(rev, 201, d, 1), smp(ret, 202, d, 2), smp(ret, 203, d, 5)]
    sd = smp(rev, 201, s - 1800000, 9)
    want = lines([mrow(ret, lcap, [2], ds), mrow(rev, "{}", [1], ds)])
    fail = base + [ser(ret, 204, loth, d), smp(ret, 204, d, 1)]
    fail_want = lines([mrow(ret, lcap, [2], ds), mrow(ret, loth, [1], ds), mrow(rev, "{}", [1], ds)])
    ne = [ser(ret, 203, lsuite, d), smp(ret, 203, d, 5)]
    return build(base, sd, want, {"fail": (fail, fail_want), "not_exercised": (ne, "")})


def g3(s_s, e_s):
    s, e = s_s * 1000, e_s * 1000
    d = s + 86400000
    ds = ymd(d // 1000)
    units = "sync_dispatch_backfill_wait_units"
    held = "sync_dispatch_backfill_wait_held_back_units"
    rok = "sync_dispatch_backfill_wait_read_ok"
    opn = "sync_dispatch_backfill_open_runs"
    trc = "sync_dispatch_backfill_wait_truncated_total"
    lp = '{"provider":"github","cost_class":"medium","state":"planned"}'
    lh = '{"provider":"github","cost_class":"medium"}'
    dist = [ser(units, 302, '{"provider":"gitlab","cost_class":"medium","state":"planned"}', d),
            ser(units, 303, '{"provider":"github","cost_class":"heavy","state":"planned"}', d),
            smp(units, 302, d, 5), smp(units, 303, d, 5)]
    # truncated_total: samples from start - 24 h; its series row is 24 h before start (inside the 25 h series window).
    t24 = s - 86400000
    trunc = [ser(trc, 307, "{}", t24 + 1000), smp(trc, 307, t24 - 1000, 0), smp(trc, 307, t24 + 1000, 4), smp(trc, 307, d, 4)]
    gauge = [ser(units, 301, lp, d), ser(held, 304, lh, d), ser(rok, 305, "{}", d), ser(opn, 306, "{}", d),
             smp(units, 301, d, 2), smp(units, 301, e, 8), smp(held, 304, d, 1), smp(rok, 305, d, 1),
             smp(opn, 306, s - 1, 9), smp(opn, 306, d, 1)]
    base = gauge + trunc + dist
    want = lines([mrow(opn, "{}", [1], ds), mrow(held, lh, [1], ds), mrow(rok, "{}", [1], ds),
                  mrow(trc, "{}", [4, 4], ds), mrow(units, lp, [2], ds)])
    inc = gauge + trunc + [smp(trc, 307, d + 60000, 6)] + dist
    inc_want = lines([mrow(opn, "{}", [1], ds), mrow(held, lh, [1], ds), mrow(rok, "{}", [1], ds),
                      mrow(trc, "{}", [4, 4, 6], ds), mrow(units, lp, [2], ds)])
    ne = [ser(units, 301, lp, d), smp(units, 301, d, 0)] + dist
    ne_want = lines([mrow(units, lp, [0], ds)])
    return {"pass": (base, want), "trunc_increase": (inc, inc_want), "not_exercised": (ne, ne_want),
            "zero_rows": (dist, ""), "fire": (base, ERR)}


def g4():
    s = START_S["G4"]
    base = [lg(Q, CANCEL, T0 + i) for i in range(3)] + [lg(Q, "query-api: request served", T0 + 3), lg(Q, "query-api: cache warm", T0 + 4)]
    sd = lg(Q, CANCEL, s - 600)
    want = "5\t3\t0\t0\t%s\n" % DAY0
    fail = base + [lg(Q, BAD_CANCEL, T0 + 5)]
    fail_want = "6\t3\t1\t0\t%s\n" % DAY0
    ne = [lg(Q, "query-api: request served", T0 + 3), lg(Q, "query-api: cache warm", T0 + 4)]
    ne_want = "2\t0\t0\t0\t%s\n" % DAY0
    return build(base, sd, want, {
        "fail": (fail, fail_want), "not_exercised": (ne, ne_want),
        "mut_svc": (base + [lg("other-svc", BAD_CANCEL, T0 + 5)], want),
        "mut_end": (base + [lg(Q, BAD_CANCEL, 0, ns=END_S * 10**9)], want)})


def g5():
    s = START_S["G5"]
    base = [sp(Q, "query-api.analytics", T0), sp(Q, "query-api.analytics", T0 + 1), sp(Q, "query-api.operatingReview", T0 + 2)]
    sd = sp(Q, "query-api.analytics", s - 600, 1)
    want = "3\t0\t2\t1\t0\t%s\n" % DAY0
    fail = base + [sp(Q, "query-api.analytics", T0 + 3, 1)]
    fail_want = "4\t1\t3\t1\t0\t%s\n" % DAY0
    # none counted: one span of another service keeps the cost-gate row count >= 1; empty max(timestamp) = epoch
    ne = [sp("other-svc", "query-api.analytics", T0)]
    ne_want = "0\t0\t0\t0\t0\t1970-01-01\n"
    return build(base, sd, want, {"fail": (fail, fail_want), "not_exercised": (ne, ne_want)})


def g6():
    s = START_S["G6"]
    base = [lg(Q, "query-api: request served %d" % i, T0 + i) for i in range(4)]
    sd = lg(Q, "query-api: home resolver error unwrap chain: pre", s - 600)
    want = "4\t0\t%s\n" % DAY0
    fail = base + [lg(Q, "query-api: home resolver error unwrap chain: x", T0 + 5)]
    fail_want = "5\t1\t%s\n" % DAY0
    return build(base, sd, want, {"fail": (fail, fail_want)})


def g7():
    s = START_S["G7"]
    base = [lg(v, "stream: ok", T0 + i) for i, v in enumerate(STREAM)]
    sd = lg(STREAM[1], CLOSED, s - 600)
    want = lines(["%s\t1\t0" % v for v in STREAM])
    fail = base + [lg(STREAM[1], CLOSED, T0 + 10)]
    fail_want = lines(["%s\t1\t0" % STREAM[0], "%s\t2\t1" % STREAM[1], "%s\t1\t0" % STREAM[2]])
    attr = base + [lg(STREAM[1], "stream: ok", T0 + 10, attrs={"error": CLOSED})]
    ne = base[:2]
    ne_want = lines(["%s\t1\t0" % STREAM[0], "%s\t1\t0" % STREAM[1], "%s\t0\t0" % STREAM[2]])
    return build(base, sd, want, {"fail": (fail, fail_want), "fail_attr": (attr, fail_want), "not_exercised": (ne, ne_want)})


def g8():
    s = START_S["G8"]
    svc = "tests-worker"
    cfg = lambda i: lg(svc, MSG8, T0 + i, attrs={ATTR8: "config"})
    base = [cfg(0), cfg(1), lg(svc, MSG8, T0 + 2)]
    sd = lg(svc, MSG8, s - 600, attrs={ATTR8: "code"})
    want = "2\t2\t0\t0\t2\t1\n"
    fail = base + [lg(svc, MSG8, T0 + 3, attrs={ATTR8: "code"})]
    fail_want = "3\t2\t1\t0\t3\t1\n"
    ne = [lg(svc, MSG8, T0), lg(svc, "other line", T0 + 1)]
    ne_want = "0\t0\t0\t0\t0\t0\n"
    return build(base, sd, want, {"fail": (fail, fail_want), "not_exercised": (ne, ne_want)})


def g9():
    s = START_S["G9"]
    svc = "dev-health-migrate"
    bi = lambda i, msg: lg(svc, '{"level":"INFO","msg":"build-index: %s","attempt":%d}' % (msg, i), T0 + i)
    res = lg(svc, '{"index":"ix_card_synthetic","action":"built","attempts":1,"valid":true}', T0 + 9)
    noise = [lg("other-svc", '{"valid":true}', T0 + 20)]
    base = [bi(0, "existing index"), bi(1, "existing index"), res] + noise
    sd = lg(svc, '{"level":"WARN","msg":"build-index: the build window ended; no further attempt"}', s - 600)
    want = "%s\t2\t0\t1\t%s\n" % (svc, DAY0)
    ended = lg(svc, '{"level":"WARN","msg":"build-index: the build window ended; no further attempt","attempts":2}', T0 + 5)
    fail = base + [ended]
    fail_want = "%s\t3\t1\t1\t%s\n" % (svc, DAY0)
    novalid = [bi(0, "existing index"), bi(1, "existing index")] + noise
    novalid_want = "%s\t2\t0\t0\t%s\n" % (svc, DAY0)
    return build(base, sd, want, {"fail": (fail, fail_want), "no_valid_line": (novalid, novalid_want), "not_exercised": (noise, ""),
                                  "mut_end": (base + [lg(svc, ended[1]["body"], 0, ns=END_S * 10**9)], want)})


def all_arms(g3s, g3e):
    return {"G1": g1(), "G2": g2(), "G3": g3(g3s, g3e), "G4": g4(), "G5": g5(), "G6": g6(), "G7": g7(), "G8": g8(), "G9": g9()}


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
            out.append("INSERT INTO signoz_logs.logs_v2 (ts_bucket_start, resource_fingerprint, timestamp, observed_timestamp, id, body, severity_text, attributes_string, resources_string) VALUES (%d, %s, %d, %d, %s, %s, 'INFO', %s, map('service.name', %s));" % (
                sec // 1800 * 1800, q("fp-" + d["svc"]), d["ns"], d["ns"], q("id-%d-%d" % (d["ns"], len(out))), q(d["body"]), attrs, q(d["svc"])))
        elif k == "span":
            d = r[1]
            ts = datetime.datetime.fromtimestamp(d["ts"], datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + ".000000000"
            n = len(out)
            out.append("INSERT INTO signoz_traces.signoz_index_v3 (ts_bucket_start, resource_fingerprint, timestamp, trace_id, span_id, name, has_error, resources_string) VALUES (%d, %s, %s, '%032x', '%016x', %s, %d, map('service.name', %s));" % (
                d["ts"] // 1800 * 1800, q("fp-" + d["svc"]), q(ts), n + 1, n + 1, q(d["name"]), d["err"], q(d["svc"])))
        else:
            raise SystemExit("bad row kind " + k)
    return "\n".join(out) + "\n"


def check_sql(g, path, g3s, g3e):
    sql = open(path).read()
    if g == "G3":
        s, e = g3s * 1000, g3e * 1000
        assert "${START_MS}" not in sql and "${END_MS}" not in sql, "unfilled token"
        assert str(s) in sql and str(e) in sql, "G3 window not in sql"
        return
    for t in (START_S[g], END_S):
        assert str(t * 1000) in sql or str(t * 10**9) in sql, "%s: window %d not in sql" % (g, t)


def main():
    mode, g = sys.argv[1], sys.argv[2]
    if mode == "checksql":
        check_sql(g, sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))
        return
    if mode == "arms":
        print(" ".join(all_arms(0, 0)[g].keys()))
        return
    arms = all_arms(int(sys.argv[-2]), int(sys.argv[-1]))
    if mode == "insert":
        sys.stdout.write(inserts(arms[g][sys.argv[3]][0]))
    elif mode == "want":
        w = arms[g][sys.argv[3]][1]
        sys.stdout.write(w + "\n" if w == ERR else w)
    else:
        raise SystemExit("bad mode")


main()
