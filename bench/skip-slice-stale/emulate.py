#!/usr/bin/env python3
"""emulate.py: on a master server, what the two sample-array copies in front of timeSeries*ToGrid cost per panel.

For each case of cases.tsv (label, table, PromQL, span s, step s; span <= 0 = an instant query at T_END + span), it runs
EXPLAIN on the real PromQL query, takes from the plan the inner table it reads, its PREWHERE, the *ToGrid call and the
timeSeriesSliceSortedArray bounds, and rebuilds the per-series aggregation over that inner table in three arms:
  master : *ToGrid(arrayFilter(not stale, timeSeriesSliceSortedArray(samples, lo, hi)))   (as master's plan; no
           arrayFilter for an instant selector, which keeps stale markers)
  sliced : *ToGrid(timeSeriesSliceSortedArray(samples, lo, hi))                          (the stale filter removed)
  raw    : *ToGrid(samples)                                                              (both copies removed)
next to the real query (e2e). master - raw is the most removing both copies can save (a branch that still scans for
stale markers saves a little less); sliced - raw is the slice's share, master - sliced the stale filter's.
Rounds are interleaved (cases and arms rotate per round), round 1 is discarded, and each difference is the median of
the per-round paired differences. HASH=1 checks that the three arms return the same grid per series.
Env: CH, PORT (19401), ROUNDS (11), MT (2), TAG (ss), CASES (cases.tsv)
"""
import os, re, subprocess, statistics, sys, hashlib

CH = os.environ.get("CH", "/root/nerve-workspace/tools/clickhouse/master/clickhouse")
PORT = os.environ.get("PORT", "19401")
ROUNDS = int(os.environ.get("ROUNDS", "11"))
MT = os.environ.get("MT", "2")
TAG = os.environ.get("TAG", "ss")
DIR = os.path.dirname(os.path.abspath(__file__))
CASES = os.environ.get("CASES", os.path.join(DIR, "cases.tsv"))
STALE = "9218868437227405314"


def q(sql, *extra):
    r = subprocess.run([CH, "client", "--port", PORT, *extra, "-q", sql], stdin=subprocess.DEVNULL,
                       capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"query failed: {sql[:300]}\n{r.stderr[:1500]}")
    return r.stdout


def window(table):
    with open(os.path.join(DIR, f"window-{table}.txt")) as f:
        return [int(x) for x in f.read().split()]


def build(label, table, expr, span, step):
    _, t_end = window(table)
    span, step = int(span), int(step)
    if span > 0:
        e2e = f"SELECT * FROM prometheusQueryRange('{table}', '{expr}', {t_end - span}, {t_end}, {step}) FORMAT Null"
    else:
        e2e = f"SELECT * FROM prometheusQuery('{table}', '{expr}', {t_end + span}) FORMAT Null"
    plan = q("EXPLAIN actions = 1, indexes = 1 " + e2e.replace(" FORMAT Null", "") + " FORMAT TSVRaw")
    inner = re.search(r"ReadFromMergeTree \((default\.(\.inner_id\.(?:samples|recentsamples)\.[0-9a-f-]+))\)", plan)
    prewhere = re.search(r"Prewhere filter column: (.+)", plan)
    grid = re.search(r"(timeSeries[A-Za-z]+ToGrid)\(([^)]*)\)", plan)
    sl = re.search(r"timeSeriesSliceSortedArray\(samples, ('[^']+'), ('[^']+')\)", plan)
    if not (inner and prewhere and grid and sl):
        sys.exit(f"{label}: plan not understood (inner={bool(inner)} prewhere={bool(prewhere)} grid={bool(grid)} slice={bool(sl)})")
    uuid = inner.group(2).split(".")[-1]
    metric = "g" if re.search(r"\bg\b", expr) else "m"
    ids = f"id IN (SELECT id FROM `.inner_id.tags.{uuid}` WHERE metric_name = '{metric}')"
    pw = re.sub(r"id IN __set\S*|id IN subquery\d+|id IN \(.*?\)(?= AND)", ids, prewhere.group(1).strip(), count=1)
    params = ", ".join(p.strip().strip("'") for p in grid.group(2).split(","))
    lo, hi = sl.group(1), sl.group(2)
    sliced = f"timeSeriesSliceSortedArray(samples, toDateTime64({lo}, 3), toDateTime64({hi}, 3))"
    has_filter = "arrayFilter" in plan
    arms = {"e2e": e2e}
    # A range shorter than a bucket also gets PREWHERE notEmpty(<sliced samples>) on master; the branch's raw mode drops it.
    pw_sliced = re.sub(r"timeSeriesSliceSortedArray\(samples, ('[^']+'), ('[^']+')\)",
                       r"timeSeriesSliceSortedArray(samples, toDateTime64(\1, 3), toDateTime64(\2, 3))", pw)
    pw_raw = re.sub(r"notEmpty\(CAST\(timeSeriesSliceSortedArray\(samples, '[^']+', '[^']+'\) AS "
                    r"Array\(Tuple\(DateTime64\(3\), Float64\)\)\)\) AND ", "", pw)
    def agg(arg):
        where = pw_raw if arg == "samples" else pw_sliced
        return f"SELECT id, {grid.group(1)}({params})({arg}) AS g FROM `{inner.group(2)}` PREWHERE {where} GROUP BY id"
    if has_filter:
        arms["master"] = agg(f"arrayFilter(s -> NOT (reinterpretAsUInt64(s.2) = {STALE}), {sliced})") + " FORMAT Null"
        arms["sliced"] = agg(sliced) + " FORMAT Null"
    else:
        arms["master"] = agg(sliced) + " FORMAT Null"
    arms["raw"] = agg("samples") + " FORMAT Null"
    if has_filter and os.environ.get("RAWFILTER") == "1":
        # Upper bound of the branch when a block holds a stale marker: the whole unsliced rows are filtered and copied.
        arms["rawfilter"] = agg("samples").replace("(samples) AS g", f"(arrayFilter(s -> NOT (reinterpretAsUInt64(s.2) = {STALE}), samples)) AS g") + " FORMAT Null"
    return {"label": label, "arms": arms, "has_filter": has_filter, "inner": inner.group(2).split(".")[2],
            "grid": grid.group(1), "pw": pw, "not_empty": pw_raw != pw}


def main():
    cases = [build(*line.rstrip("\n").split("\t")) for line in open(CASES) if line.strip()]
    if os.environ.get("HASH") == "1":
        for c in cases:
            hashes = {}
            for arm, sql in c["arms"].items():
                if arm == "e2e":
                    continue
                out = q(sql.replace(" FORMAT Null", "").replace("AS g FROM", "AS g0 FROM")
                        .replace("SELECT id, ", "SELECT id, arrayMap(x -> round(x, 9), g0) AS g, ", 1)
                        + " ORDER BY id FORMAT TSV", "--max_threads", MT)
                rows = out.count("\n")
                hashes[arm] = f"{hashlib.md5(out.encode()).hexdigest()[:12]} ({rows} rows)"
            same = len({h for h in hashes.values()}) == 1
            print(f"{c['label']:22} {c['inner']:14} {c['grid']:28} {'same' if same else 'DIFFERENT'} {hashes}")
        return
    for r in range(1, ROUNDS + 1):
        for k in range(len(cases)):
            c = cases[(r + k) % len(cases)]
            names = list(c["arms"])
            for j in range(len(names)):
                arm = names[(r + k + j) % len(names)]
                q(c["arms"][arm], "--max_threads", MT, "--use_query_condition_cache", "0",
                  "--log_comment", f"{TAG}|{c['label']}|{arm}|{r}")
    q("SYSTEM FLUSH LOGS")
    rows = q(f"""SELECT splitByChar('|', log_comment)[2], splitByChar('|', log_comment)[3], toInt32(splitByChar('|', log_comment)[4]),
               query_duration_ms, ProfileEvents['OSCPUVirtualTimeMicroseconds'], read_rows
             FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(log_comment, '{TAG}|')
               AND toInt32(splitByChar('|', log_comment)[4]) > 1 FORMAT TSV""")
    data = {}
    for line in rows.splitlines():
        label, arm, rnd, wall, cpu, rr = line.split("\t")
        data.setdefault(label, {}).setdefault(arm, {})[int(rnd)] = (int(wall), int(cpu) / 1000, int(rr))
    print(f"{'case':22} {'inner table':14} {'e2e wall':>8} {'e2e cpu':>8} | {'master':>7} {'raw':>7} {'saved cpu':>9} {'of e2e':>7}"
          f" | {'slice':>7} {'filter':>7} | {'saved wall':>10} {'of e2e':>7}  (ms, medians; saved = paired per round)")
    for c in cases:
        d = data[c["label"]]
        rounds = sorted(set.intersection(*(set(v) for v in d.values())))
        med = lambda arm, i: statistics.median(d[arm][r][i] for r in rounds)
        diff = lambda a, b, i: statistics.median(d[a][r][i] - d[b][r][i] for r in rounds)
        e_w, e_c = med("e2e", 0), med("e2e", 1)
        s_c, s_w = diff("master", "raw", 1), diff("master", "raw", 0)
        sl = diff("sliced", "raw", 1) if c["has_filter"] else s_c
        fi = diff("master", "sliced", 1) if c["has_filter"] else 0
        print(f"{c['label']:22} {c['inner']:14} {e_w:8.0f} {e_c:8.0f} | {med('master', 1):7.0f} {med('raw', 1):7.0f}"
              f" {s_c:9.1f} {100 * s_c / e_c:6.1f}% | {sl:7.1f} {fi:7.1f} | {s_w:10.1f} {100 * s_w / e_w:6.1f}%")
        if "rawfilter" in d:
            print(f"{'':22} rawfilter (stale marker in the block, upper bound): cpu {med('rawfilter', 1):.0f} ms, "
                  f"vs master {diff('rawfilter', 'master', 1):+.1f} ms ({100 * diff('rawfilter', 'master', 1) / e_c:+.1f}% of e2e), "
                  f"wall vs master {diff('rawfilter', 'master', 0):+.1f} ms")
    print(f"(runs per arm: {len(rounds)} after discarding round 1; max_threads={MT}; use_query_condition_cache=0; "
          f"cpu = OSCPUVirtualTimeMicroseconds; master/raw = the per-series aggregation over the inner table, cpu ms)")


if __name__ == "__main__":
    main()
