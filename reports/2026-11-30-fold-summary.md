# Fold each grid bucket of rate/increase/delta into a summary instead of buffering its samples
**Verdict:** worth doing, but not as a small fix now. On master, the same dashboard panels with a fixed-size bucket state (the `irate`/`idelta` twins) run 28–45% faster on five of six panels and need 1.7–6.8× less memory. At handoff #40's scale, only a fold removes the 7-day panels' 43 GB. Two things stand in the way: the fold changes the stored state format, and it is exact only when the samples reaching a bucket don't overlap in time. Duplicate copies and overlapping runs give different numbers on master's own functions, `delta` included. Three open upstream PRs are rewriting this same state this week. Report only; the issue stays open.
**Task:** 2026-11-26-handoff-fold-sorted-bucket-slices-into- (handoff #40) · **Build:** master 26.12.1.922, `4a6df05e3c26` (master at fetch: `6488e79ce147`) · **Date:** 2026-11-30
**A/B plan:** [ab-plans/fold-summary.md](../ab-plans/fold-summary.md)

## What happens (plain language)
For `rate`, `increase` and `delta`, ClickHouse keeps every raw sample of a series until the query's final pass. The samples sit in small per-bucket buffers (a bucket is a slice of the grid between window edges). The final pass reduces each bucket to six numbers (first and last sample, count, counter-reset total) and slides the window over those. The handoff proposes building those six numbers as the samples arrive, so memory grows with the number of grid buckets instead of the number of samples.

ClickHouse already does this for `max_over_time`, `irate`/`idelta` and the last/first/present functions. It deliberately does not do it for `count`/`sum`/`min_over_time`, `changes`, or `rate`/`increase`/`delta`. The reason is the rule for duplicate timestamps: two samples with the same timestamp count once, and the larger value wins. The default inner tables are plain MergeTree, so a retried remote-write batch is stored twice, and master collapses the copies at query time. A summary can apply that rule for "max" or "last", but not for a count or a reset total.

## Numbers
Dataset (`bench/fold-summary/gen.sh`): a default TimeSeries table (version 11), a counter `m` and a gauge `g` per series, labels job (10 values), instance (100) and pod (one per series), a 15 s scrape with per-series offsets, ending at the current hour, merged (`OPTIMIZE FINAL`). `ts` has 1,000 series × 24 h (11.5M samples); `ts7` has 200 series × 7 d (16.1M samples, 39 MB on disk). The queries go through `prometheusQueryRange` with `max_threads = 2` and `use_query_condition_cache = 0`. Each value is the median of 10 warm runs, interleaved (`run-2026-11-30.txt`). The right-hand columns run the same panel with the twin function, whose buckets already hold a fixed-size summary: the best case a fold can reach.

| Query (range @ step) | master: wall / CPU / peak | twin on master: wall / CPU / peak | change (wall, CPU, memory) |
|---|---|---|---|
| `sum by (instance) (rate(m[5m]))` (24 h @ 2 m) | 571.5 ms / 513 ms / 174.5 MiB | `irate`: 313.5 / 303 / 101.8 | −45%, −41%, 1.7× less |
| `sum by (job) (increase(m[1h]))` (24 h @ 10 m) | 272 / 256 / 106.1 | `idelta`: 186.5 / 175 / 20.2 | −31%, −32%, 5.3× less |
| `sum by (job) (delta(g[5m]))` (24 h @ 2 m) | 575 / 509 / 174.5 | `idelta`: 321 / 305 / 102.2 | −44%, −40%, 1.7× less |
| `rate(m[5m])` (1 h @ 15 s, alert shape) | 92 / 89 / 26.0 | `irate`: 88.5 / 83 / 29.9 | −4% (inside min–max), −7%, none |
| `sum by (instance) (rate(m[5m]))` (7 d @ 10 m) | 276 / 264 / 79.3 | `irate`: 197.5 / 193 / 20.8 | −28%, −27%, 3.8× less |
| `sum by (job) (increase(m[1h]))` (7 d @ 10 m) | 339.5 / 313 / 140.9 | `idelta`: 204 / 194 / 20.8 | −40%, −38%, 6.8× less |

Where master's extra CPU goes (`leaves.sh`, CPU profiler at 1 ms): the biggest item is the allocator returning memory pages (`madvise`). It takes 101 of 407 samples on the 24 h `rate` panel against 38 of 216 for `irate`, and 42 of 221 against 19 of 139 on the 7 d `increase` panel. Growing the per-bucket sample buffers adds 15 and 32 samples on those two panels. So most of the gap scales with how many samples are held, not with how they are held.

**Memory at the handoff's scale (model, checked against handoff #40's measurements).** Master holds about 16 B per sample plus about 50 B per bucket; the twin holds about 60 B per bucket (both fitted on the table above). For 112k series:

| panel | buckets × samples per bucket | master (model / #40 measured) | fold (model) | one flat sample buffer, upstream PR 135482 (model) |
|---|---|---|---|---|
| `rate[5m]` 7 d @ 10 m | 1,009 × 20 | 41.7 GB / 43.0 GB | 6.9 GB (6×) | 36.2 GB (1.15×) |
| `rate[5m]` 24 h @ 2 m | 1,442 × 4 | 18.4 GB / 22.9 GB | 9.9 GB (1.9–2.3×) | 10.3 GB (1.8–2.2×) |

The 24 h model undercounts by about 20%, likely because one series has partial states on several of the 16 threads. Takeaway: on short-step panels, PR 135482's flat buffer gets about as much memory back as a fold. On long-step panels (several samples per bucket, the 7-day dashboards), only a fold gets the memory down, and with it the 28 external-aggregation spills of #40's `D1_7d` (it would peak at about 6.9 GB instead of 43 GB).

## Why the fold is not exact on every input (`boundaries.sql`, master)
| case | master | folded | why |
|---|---|---|---|
| B1: gauge series that stops at t=150 in the window (0, 300], `delta`; one interior sample stored twice | 10.5 (same as stored once) | 9.9 (−5.7%) | the count of distinct timestamps sets the average sample spacing, which sets how far the result is extrapolated to the window edge; a summary that adds counts sees 11 samples instead of 10 |
| B2: counter arriving as two runs that overlap in time (two parts or two threads): (10, 10), (30, 5) and (20, 20), (40, 15); `increase` | 33.3 (one reset, of 20) | 45 (+35%) | each run's summary counts its own reset (10 and 20), and merging them can't see that in time order only one happened |
| B3: the same counter as two runs that don't overlap | 33.3 | 33.3 | merging summaries in time order is what the final pass already does |

So idea 1 of the handoff ("`delta` unconditionally") does not hold: `delta` also needs the count. `rate`, `increase` and `delta` all need the same guarantee: the runs of samples reaching one grid bucket don't overlap in time. A run that only touches the summary at its edge timestamp can still be merged exactly, if the summary also keeps the value next to each edge. The function itself sees an overlap only when the second run arrives, and by then the samples it would need are gone. So the guarantee has to come from outside the function:
- **from the planner:** the selected parts' time ranges are pairwise disjoint (in-order ingest leaves unmerged parts disjoint in time; late, out-of-order or retried batches don't), and it tells the function to fold or to buffer;
- **from the read:** each series' samples arrive in time order, as in an in-order aggregation (upstream PR 126221, draft, reads in the samples table's order). In that case the fold is exact by construction, and memory per series is already bounded.

Code: `AggregateFunctionTimeseriesExtrapolatedValue.h` (`Summary` with `merge`/`unmerge`; `Aggregator::add(const Samples &)` builds it in the final pass; `using Bucket = Samples`; `FORMAT_VERSION = 5`). `AggregateFunctionTimeseriesSamples.h` holds the sorted, deduplicated buffer (`timeseriesMaxValueForDuplicateTimestamp`). `AggregateFunctionTimeseriesMax.h` is the counterexample: its bucket is a summary, because the duplicate rule keeps the greatest value.

## Proposed fix
Report only. A fix needs:
1. A bucket that is either a summary (first/last sample, the values next to them, count, resets) or a raw buffer, with a `FORMAT_VERSION` bump. Ideally that bump is the same one as upstream PR 135482's 5 → 6, so stored states of these functions break once, not twice.
2. One of the two guarantees above, passed from the PromQL planner or the read to the function.
3. Stateless tests for B1–B3, for overlapping unmerged parts, and for `promql_exact_rate` (upstream PR 121102, open, changes the reset rule).
4. A perf test of the 7 d @ 10 m shape.

Effort: L. It touches the state format, the planner and the function. Expected effect: close to the twin column above on long-step panels (−28 to −40% CPU, 4–7× less memory here; 6× at #40's scale).

## Upstream overlap
- Upstream PR 135482 (open, `pr-performance`, opened 2026-11-29): one flat sorted sample buffer per state for every raw-sample `timeSeries*ToGrid` function. It bumps `FORMAT_VERSION` 5 → 6. It removes the per-bucket buffers and their allocations, which is the buffer-growth share above, and halves memory on short-step panels. It still keeps every sample, so the 7-day panels stay at about 36 GB.
- Upstream PR 122983 (draft, updated 2026-11-29): one sorted buffer for rate/increase/delta. Same direction as 135482, for these three functions.
- Upstream PR 124777 (open): a plain array instead of the bucket map for dense grids. It cuts the ~50 B per-bucket overhead and composes with a fold.
- Upstream PR 126221 (James's draft, 2026-10-18): in-order aggregation over the samples table, the route on which a fold is exact.
- Merged since the handoff's master: upstream PRs 134813, 134601 and 132095 (sorting and merging of sample runs, one scratch buffer).
- No open or merged PR folds bucket samples into a summary (searched by `AggregateFunctionTimeseriesExtrapolatedValue` and by the function names).

## How to reproduce
```bash
cd research/bench/fold-summary
DATA=/root/nerve-workspace/tools/clickhouse/data/fold-summary ../lc-uuid-id/ab/server.sh start m 19401
./gen.sh 19401 && SERIES=200 HOURS=168 TABLE=ts7 ./gen.sh 19401
ROUNDS=11 TAG=fs1 ./run.sh        # the table above; HASH=1 ./run.sh prints result hashes
TAG=fs1 ./leaves.sh               # top CPU leaf functions per case
cd /tmp && clickhouse local --enable_time_series_aggregate_functions 1 --queries-file <path>/boundaries.sql
DATA=/root/nerve-workspace/tools/clickhouse/data/fold-summary ../lc-uuid-id/ab/server.sh stop m
```
