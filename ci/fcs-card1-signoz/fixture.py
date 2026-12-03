#!/usr/bin/env python3
# Throwaway fixture for the fcs SigNoz CI cell (SIG-LIVE-7 CI text, CARD-LIVE-5). Synthetic values only. Stdlib only.
# Modes: bodies | arms B | insert B ARM | want B ARM | checksql B FILE | level B ARM | bound B | kind B
import calendar
import datetime
import json
import sys

ERR = "@ERROR STOP-COST-GATE"
DAY = 86400


def iso(s):
    return calendar.timegm(datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").timetuple())


M_LO = iso("2026-12-02T20:00:00Z")
M_HI = iso("2026-12-03T11:00:00Z")
D1 = iso("2026-12-02T00:00:00Z")
D2 = iso("2026-12-03T00:00:00Z")
T0 = iso("2026-12-03T02:00:00Z")
READS = "dev_health_provider_artifact_reads_total"
IDX = "worker_outbox_reconciler_river_job_args_index_ok"
M = [READS, IDX]
REC = "dev-health-go-reconciler"
RPOD = "dev-health-ops-go-reconciler-6c8d9f7b5-r4t6y"
WARN_U = "river job args index missing or invalid: strand surveys will scan"
WARN_A = "river job args index check unavailable"
BULK = 1000000
L1 = ("fire_clu", "fire_ts", "tz", "empty_day", "mut_ts")
L2 = ("fire_key", "fire_slack", "mut_key", "mut_slack")
L3 = ("fire_k", "mut_k")


def ymd(ts_s):
    return datetime.datetime.fromtimestamp(ts_s, datetime.timezone.utc).strftime("%Y-%m-%d")


def num(v):
    return str(int(v)) if float(v) == int(v) else repr(float(v))


def q(s):
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def lines(rows):
    return "".join(r + "\n" for r in rows)


def ser(metric, fp, labels, ms):
    return ("series", metric, fp, labels, ms)


def smp(metric, fp, ms, val):
    return ("sample", metric, fp, ms, val)


def raw(sql):
    return ("raw", sql)


def lg(svc, body, ts_s, pod=None, res="map"):
    return ("log", {"svc": svc, "pod": pod, "body": body, "ns": ts_s * 10**9, "res": res})


def mrow(metric, lbl, vals, last_ms):
    return "\t".join([metric, lbl, str(len(vals)), num(max(vals)), num(min(vals)), str(sum(1 for v in vals if v > 0)), ymd(last_ms // 1000)])


BODY_DAY = {"M_1202": (D1, M_LO, D1 + DAY), "M_1203": (D2, D2, M_HI)}


def m_day(b):
    d0, lo_s, hi_s = BODY_DAY[b]
    lo, hi = lo_s * 1000, hi_s * 1000
    lr = '{"dataset":"cicd","provider":"github"}'
    m = lo + (hi - lo) // 2
    prev, nxt = (d0 - DAY // 2) * 1000, (d0 + DAY + DAY // 2) * 1000
    out = [ser(READS, 401, lr, prev), smp(READS, 401, prev, 9), ser(READS, 401, lr, nxt), smp(READS, 401, nxt, 9), smp(READS, 401, lo - 1, 7), smp(IDX, 402, hi, 0)]
    reads = [ser(READS, 401, lr, m), smp(READS, 401, m, 3), smp(READS, 401, m + 60000, 5)]
    gauge = [ser(IDX, 402, "{}", m), smp(IDX, 402, m, 1), smp(IDX, 402, m + 60000, 1)]
    gzero = [ser(IDX, 402, "{}", m), smp(IDX, 402, m, 1), smp(IDX, 402, m + 60000, 0)]
    rrow = mrow(READS, lr, [3, 5], m + 60000)
    return {"pass": (reads + gauge + out, lines([rrow, mrow(IDX, "{}", [1, 1], m + 60000)])),
            "gauge_zero": (reads + gzero + out, lines([rrow, mrow(IDX, "{}", [1, 0], m + 60000)])),
            "reads_only": (reads + out, lines([rrow])),
            "gauge_only": (gauge + out, lines([mrow(IDX, "{}", [1, 1], m + 60000)])),
            "no_series": (out + [ser("zz_other_series", 403, "{}", m), smp("zz_other_series", 403, m, 1)], ""),
            "empty_day": (out[:4], ERR)}


def base_keys(rows, dk):
    return len({r[1] for r in rows if r[0] == "series" and r[1] in M and dk <= r[4] < dk + DAY * 1000})


def ts1(metric, env, fp, dk):
    return raw("INSERT INTO signoz_metrics.time_series_v4_1day (env, temporality, metric_name, fingerprint, unix_milli, labels) VALUES (%s, 'Unspecified', %s, %d, %d, '{}');" % (q(env), q(metric), fp, dk))


def gate_arms(arms, dk):
    base, want = arms["pass"]
    e0 = base_keys(base, dk)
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


def lw(*v):
    return "\t".join(str(x) for x in v) + "\n"


def l_rec():
    L = lambda body, t, svc=REC, pod=RPOD, res="map": lg(svc, body, t, pod=pod, res=res)
    base = [L("reconciler: step %d" % i, T0 + i) for i in range(3)]
    rs = lambda res, svc=REC, pod=RPOD: [L(r[1]["body"], r[1]["ns"] // 10**9, svc, pod, res) for r in base]
    sd = L("reconciler: before the window", M_LO - 600)
    day = ymd(T0)
    ok = lw(3, 3, 0, 3, 0, 0, day)
    return {"pass": (base + [sd], ok),
            "fail_unhealthy": (base + [sd, L(WARN_U, T0 + 5)], lw(4, 4, 0, 4, 0, 1, day)),
            "fail_unavailable": (base + [sd, L(WARN_A, T0 + 5)], lw(4, 4, 0, 4, 0, 1, day)),
            "json_only": (rs("json") + [sd], lw(3, 0, 3, 0, 3, 0, day)),
            "json_fail": (base + [sd, L(WARN_U, T0 + 5, res="json")], lw(4, 3, 1, 3, 1, 1, day)),
            "wrong_name": (rs("map", "go-reconciler") + [sd], lw(3, 0, 0, 3, 0, 0, day)),
            "outside": (base + [sd, L(WARN_U, M_LO - 1), L(WARN_U, M_HI)], ok),
            "other_svc": (base + [sd, L(WARN_U, T0 + 5, "dev-health-go-sync", "dev-health-ops-go-sync-5d7f8c9b6-x2v4n")], ok),
            "no_res": (rs("none") + [sd], lw(0, 0, 0, 0, 0, 0, "1970-01-01")),
            "fire": (base + [sd], ERR),
            "pre_ttl": (base, ERR)}


def all_arms():
    return {"M_1202": gate_arms(m_day("M_1202"), D1 * 1000),
            "M_1203": gate_arms(m_day("M_1203"), D2 * 1000),
            "L_REC": l_rec()}


def kind(b):
    return "log" if b.startswith("L_") else "metric"


def bound_sql(b):
    dk = BODY_DAY[b][0] * 1000
    D = datetime.datetime.fromtimestamp(dk // 1000, datetime.timezone.utc).strftime("%Y%m%d")
    mlist = ", ".join(q(m) for m in M)
    keyset = "SELECT env, temporality, metric_name FROM signoz_metrics.time_series_v4_1day WHERE metric_name IN (%s) AND unix_milli >= %d AND unix_milli < %d" % (mlist, dk, dk + DAY * 1000)
    parts = "FROM system.parts WHERE active AND database = 'signoz_metrics' AND table = '%s' AND partition_id = '" + D + "'"
    return ("WITH (SELECT count() FROM (SELECT DISTINCT env, temporality, metric_name FROM signoz_metrics.time_series_v4_1day WHERE metric_name IN (%s) AND unix_milli >= %d AND unix_milli < %d)) AS e"
            " SELECT ifNull((SELECT sum(rows) %s), 0) AS t, e,"
            " (SELECT count() FROM signoz_metrics.samples_v4 WHERE (env, temporality, metric_name) IN (%s) AND unix_milli >= %d AND unix_milli < %d) AS k,"
            " ifNull((SELECT sum(least(rows, 16384 * e)) %s), 0) AS sl FORMAT TSV\n") % (mlist, dk, dk + DAY * 1000, parts % "time_series_v4_1day", keyset, dk, dk + DAY * 1000, parts % "samples_v4")


def level(arm):
    return "L1" if arm in L1 else "L2" if arm in L2 else "L3" if arm in L3 else "RUN"


def window_literals(b):
    if b == "L_REC":
        return [M_LO - 1800, M_HI, M_LO * 10**9, M_HI * 10**9]
    d0, lo_s, hi_s = BODY_DAY[b]
    return [lo_s * 1000, hi_s * 1000, d0 * 1000, (d0 + DAY) * 1000]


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
        elif k == "log":
            d = r[1]
            sec = d["ns"] // 10**9
            kv = {"service.name": d["svc"]}
            if d["pod"] is not None:
                kv["k8s.pod.name"] = d["pod"]
            in_map, in_json = d["res"] in ("map", "both"), d["res"] in ("json", "both")
            res = "map(" + ", ".join("%s, %s" % (q(a), q(b)) for a, b in kv.items()) + ")" if in_map else "map()"
            rjson = q(json.dumps(kv if in_json else {}))
            out.append("INSERT INTO signoz_logs.logs_v2 (ts_bucket_start, resource_fingerprint, timestamp, observed_timestamp, id, body, severity_text, resources_string, resource) VALUES (%d, %s, %d, %d, %s, %s, 'WARN', %s, %s);" % (
                sec // 1800 * 1800, q("fp-" + d["svc"]), d["ns"], d["ns"], q("id-%d-%d" % (d["ns"], len(out))), q(d["body"]), res, rjson))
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
    if mode == "kind":
        print(kind(b))
    elif mode == "bound":
        sys.stdout.write(bound_sql(b))
    elif mode == "level":
        print(level(sys.argv[3]))
    elif mode == "checksql":
        sql = open(sys.argv[3]).read()
        for t in window_literals(b):
            assert str(t) in sql, "%s: window literal %d not in sql" % (b, t)
    elif mode == "arms":
        print(" ".join(arms[b].keys()))
    elif mode == "insert":
        sys.stdout.write(inserts(arms[b][sys.argv[3]][0]))
    elif mode == "want":
        w = arms[b][sys.argv[3]][1]
        sys.stdout.write(w + "\n" if w == ERR else w)
    else:
        raise SystemExit("bad mode")


main()
