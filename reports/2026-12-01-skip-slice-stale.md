# Skipping the slice and stale-marker copies in front of `timeSeries*ToGrid` (#41): review of `jtcunning/promql-skip-slice-and-stale-copies`
**Verdict:** Already covered by James's branch, and its approach is right: it returns identical grids, and on this machine the two copies it removes cost 8.6–11.4% of the wall time of 7-day panels. Before submission it needs a rebase over upstream PR 122051 (native histograms, merged 2026-11-30), which it no longer applies to. Its perf test also covers only the 7-day path without stale markers.
**Task:** 2026-11-26-handoff-skip-timeseriesslicesortedarray, https://github.com/JTCunning/ClickHouse/issues/41 · **Build:** lab on master 26.12.1.922 `4a6df05e3c26`; the branch is `330a2c03a381` on `1635d6a3685d`, checked against master `730a0a04be01` · **Date:** 2026-12-01

## What the branch changes (plain language)
Today a PromQL range query copies every storage bucket's sample array twice before the grid function reads it. The first copy cuts each array to the query's time range (`timeSeriesSliceSortedArray`). The second drops Prometheus stale markers (`arrayFilter` with a lambda). The branch makes three changes:
1. **Unsliced reads.** A selector that feeds a range function (`rate`, `increase`, `*_over_time`, …, also under `offset` and `@`) reads whole bucket rows through a new `timeSeriesSelector` mode, `raw_samples`, and skips the "row has samples in range" filter. Plain instant selectors (the `last_over_time` path) read whole rows too. Bare range vectors (`m[5m]`) and `timestamp()` still slice.
2. **A stale-marker filter that copies only when it has to.** A new internal function, `__timeSeriesRemoveStaleMarkers`, scans the values for the stale-marker bit pattern. When a block holds no stale marker, it returns the column as it is. When it finds one, it reserves the result once and copies the spans between markers.
3. **One allocation in the slice.** For direct callers, `timeSeriesSliceSortedArray` now returns the input when no row needs trimming. Otherwise it sizes its result once instead of growing it.

Tests: 05876 covers window boundaries at the s, ms and µs scales, stale markers next to ordinary NaN, `offset`/`@`, Float32 values and direct calls. The perf test `promql_range_bucketed_slice_stale.xml` uses 300 series × 7 d in 1 h buckets, with recent samples turned off.

## Numbers (emulated on master: the most that removing both copies can save)
Dataset (`bench/fold-summary/gen.sh`): a default TimeSeries table (version 11: recent samples in 15 min bucket rows, samples in 1 h rows). Each series has a counter `m` and a gauge `g`, scraped every 15 s at its own offset. `ts` holds 1,000 series × 24 h and `ts7` holds 200 series × 7 d.

For each panel I ran the real PromQL query (panel), then rebuilt its per-series grid aggregation over the inner table from master's `EXPLAIN` (same PREWHERE, grid and slice bounds) in three arms:
- as master runs it: slice, then the stale filter
- slice only
- neither copy, which is the branch on a block with no stale marker

There were 11 interleaved rounds; round 1 was discarded and each saving is the median of the per-round paired differences. Settings: `max_threads = 2`, query condition cache off. All arms return identical grids per series in all 9 cases (`HASH=1`). The saving is the panel's CPU and wall time minus those of the arm without the copies (`run-2026-12-01.txt`).

| Query | Range @ step | Table read | Panel wall | CPU saved | Wall saved |
|---|---|---|---:|---:|---:|
| `rate(m[5m])` | 1 h @ 15 s | recent (15 min) | 75 ms | 3.6 ms (3.3%) | 3.0 ms (4.0%) |
| `sum by (instance) (rate(m[5m]))` | 24 h @ 2 m | recent | 468 ms | 15.4 ms (1.8%) | 6.0 ms (1.3%) |
| `sum by (job) (delta(g[5m]))` | 24 h @ 2 m | recent | 476 ms | 27.1 ms (3.2%) | 24.0 ms (5.0%) |
| `sum by (job) (increase(m[1h]))` | 24 h @ 10 m | recent | 196 ms | 25.0 ms (7.5%) | 13.0 ms (6.6%) |
| `sum by (instance) (rate(m[5m]))` | 7 d @ 10 m | samples (1 h) | 189 ms | 37.0 ms (11.3%) | 21.5 ms (11.4%) |
| `sum by (job) (increase(m[1h]))` | 7 d @ 10 m | samples | 232 ms | 41.5 ms (10.1%) | 20.0 ms (8.6%) |
| `rate(m[5m])` (instant, alert-shaped) | now | recent | 24 ms | 1.5 ms (6.4%) | 1.5 ms (6.1%) |
| `m` (instant) | now | recent | 24 ms | 2.1 ms (9.2%) | 1.0 ms (4.2%) |
| `rate(m[5m])` (instant) | 5 d ago | samples | 54 ms | 10.8 ms (12.7%) | 13.0 ms (24.1%) |

- The 7-day panels agree with James's profile on 16 cores (12.3% of CPU there).
- On the 15-minute recent-samples buckets, which serve the 1 h–24 h panels and alerts, almost all of the cost is the stale-marker filter: 17–25 ms of CPU on the 24 h panels, against about 0 for the slice.
- The edge case is the last row: an instant query on 1 h buckets, where unsliced reads hand the grid function about 240 samples per row instead of about 20. It doesn't lose; it gains the most. Out-of-window samples are skipped in vectorized runs, which costs less than cutting and filtering the arrays.

**With stale markers in the data** (`stale-2026-12-01.txt`, `stale7-2026-12-01.txt`): I gave 1% of the series a stale marker in the buckets the query reads. A block with one marker loses the branch's no-copy path, and the branch then copies that block's spans. I can't time that copy without a build, but it lies between two arms: no copy (lower bound) and the master lambda filter over unsliced rows (upper bound).
- 7 d rate panel: the upper bound is 308 ms of CPU against master's 311 ms, and the lower bound is 270 ms. On data with churn, where most blocks hold a stale marker, the branch's 7-day saving therefore lands somewhere between about 1% and 12% of panel CPU.
- 24 h panel, instant now and instant 5 d ago: even the upper bound is no slower than master (−6.5, −1.5 and −13.4 ms of CPU). I found no case where the branch would be slower.

## Review
**Why the approach is sound.** Every range function in the PromQL-to-SQL converter maps to a `timeSeries*ToGrid` aggregate (`applyFunctionOverRange.cpp`; `absent_over_time` goes through `present_over_time`). Those aggregates bound each step's window `(t − window, t]` themselves, and they skip samples outside all windows in vectorized runs (`classifySample` and `scanSamplesInRange`, `AggregateFunctionTimeseriesBase.h`). That makes cutting the arrays first redundant, and the identical grids above agree.

**What it misses:**
1. **It no longer applies to master.** Upstream PR 122051 rewrote the selector's return modes: there are now `samples`, `histograms`, `samples_and_histograms` and `timestamp_and_value`, and it slices each array column in a loop. `git apply --check` on master `730a0a04be01` fails in `StorageTimeSeriesSelector.cpp`, `StorageTimeSeriesSelector.h`, `fromSelector.cpp` and `TableFunctionTimeSeriesSelector.cpp`; `timeSeriesSliceSortedArray.cpp` still applies, with offsets. PromQL reads only `samples` (`fromSelector.cpp:50-53` on master), so the unsliced mode needs only the float samples. A separate "don't slice" flag would avoid raw twins of the two new histogram modes, which a fifth `return_columns` value would invite.
2. **`raw_samples` is public but not documented.** It's a new accepted value of `timeSeriesSelector`'s `return_columns`, but `docs/reference/functions/table-functions/timeSeriesSelector.mdx` still lists only `'samples'` and `'timestamp_and_value'`. Either document it or give it an internal name, so the review bot has nothing to ask about.
3. **The perf test covers one path.** `promql_range_bucketed_slice_stale.xml` turns recent samples off, times only 7 d @ 10 m panels and has no stale markers. Three additions would close the gaps:
   - a default table (recent samples on, 15 min buckets) with a 24 h @ 2 m panel, where the stale filter is the whole cost. Recent samples expire relative to `now()`, so this fill needs `now()`-relative timestamps.
   - an instant `rate(m[5m])` on the 1 h samples table, where unsliced reads pass the most extra samples
   - a churn variant with stale markers in 1% of series, where the no-copy path doesn't apply
4. **The headline number assumes no stale markers.** The 12.3% holds for blocks without stale markers. With pod churn, the stale-filter half of the saving shrinks, as measured above.
5. **Minor:** `isConsumedByRangeFunction` treats any function parent as a grid aggregate. That holds for every range function today. A comment, or a check where the converter maps range functions, would protect against a future range function that reads `samples` some other way and would then see unsliced rows.

## Upstream overlap
- I found no open upstream PR on the same mechanism: an open-PR search for `timeSeriesSliceSortedArray`, `STALE_NAN_BITS` and `raw_samples` on 2026-12-01 returned only 121216 (bucketed samples with bounded native execution, last updated 2026-10-21), which doesn't do this.
- 122051 (merged 2026-11-30) is the rebase above.
- James hasn't opened an upstream PR from the branch yet.

## How to reproduce
```bash
cd research/bench/skip-slice-stale
DATA=/root/nerve-workspace/tools/clickhouse/data/skip-slice-stale ../lc-uuid-id/ab/server.sh start m 19401
(cd ../fold-summary && ./gen.sh 19401 && SERIES=200 HOURS=168 TABLE=ts7 ./gen.sh 19401 && mv window-ts.txt window-ts7.txt ../skip-slice-stale/)
HASH=1 ./emulate.py                         # identical grids per arm
ROUNDS=11 TAG=ss1 ./emulate.py              # the table above
# stale markers in 1% of series: the two INSERTs in stale-2026-12-01.txt's header, then
RAWFILTER=1 CASES=cases-stale.tsv ROUNDS=15 TAG=ss2 ./emulate.py
RAWFILTER=1 CASES=cases-stale7.tsv ROUNDS=15 TAG=ss3 ./emulate.py
DATA=/root/nerve-workspace/tools/clickhouse/data/skip-slice-stale ../lc-uuid-id/ab/server.sh stop m
```
