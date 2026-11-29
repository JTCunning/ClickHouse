# Adding the bucket rows of a series in one call in `timeSeries*ToGrid` (handoff #42)

**Verdict:** not worth a standalone change on this evidence. The per-row hand-off it removes is 0–0.2% of CPU on dashboard-shaped PromQL range queries (emulated end-to-end saving 0–1.5%, within noise). Most of the 7.25% measured at the per-row `add` line is the bucketing kernel and its appends into the per-bucket sample buffers, and batching keeps both. The cost sits in those buffers (handoff #40).
**Task:** 2026-11-26-handoff-batch-arrayofpairsargument-i, handoff https://github.com/JTCunning/ClickHouse/issues/42 · **Build:** 26.12.1.922, master `4a6df05e3c26` (its TimeSeries code is the same as master `9299de49191b`) · **Date:** 2026-11-29
**A/B plan:** [ab-plans/batch-pairs.md](../ab-plans/batch-pairs.md) (a re-read of the existing dashboard-query-profile capture; no build)

## What happens (plain language)

A version 11 TimeSeries table stores each series as many rows, one per time bucket: 15 minutes in the recent samples table (about 60 samples per row at a 15 s scrape) and 1 hour in the main samples table (240 samples). When a PromQL range query groups those rows by series, the grid function receives each row on its own: a virtual call, four column type checks and one call of the bucketing kernel per row. Master already adds a run of rows of one series in a single call in two cases: when each row holds one sample, and when the whole block belongs to one group. Rows that hold arrays aren't covered. The question is what that per-row hand-off costs in normal queries.

## Numbers

Dataset: 1,000 counter series `m` (plus 1,000 gauges `g`, not queried). Labels are job (10 values), instance and pod. One sample every 15 s, each series at its own offset inside the 15 s interval (as Prometheus spreads its targets), over 24 h ending at an hour boundary. The table is the default `CREATE TABLE ts ENGINE = TimeSeries` (version 11): 192,000 recent-sample rows and 48,000 main-table rows.

Setup: queries go through `prometheusQueryRange`, aligned as Grafana aligns them (start and end are multiples of the step), with `max_threads = 2` and the query condition cache off. Each query ran 10 warm times (round 1 dropped), with the CPU profiler at 1 ms. Stage shares come from 61–430 profiler samples per query, so each share is good to about ±2–3 points.

| Query | Range, step | CPU median | per-row hand-off | kernel's own work | buffer appends | finalize | read | emulated saving |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `rate(m[5m])` | 1 h, 15 s | 91 ms | 0% | 3.3% | 8.2% | 18.0% | 27.9% | 0.9 ms (1.0%) |
| `rate(m[5m])` | 24 h, 2 m | 569 ms | 0.2% | 3.7% | 19.5% | 41.6% | 16.3% | 2.6 ms (0.5%) |
| `sum by (job) (rate(m[5m]))` | 24 h, 2 m | 532 ms | 0% | 3.9% | 23.0% | 42.9% | 14.7% | same rows as above (~0.5%) |
| `rate(m[5m])` | 24 h, 10 m | 217 ms | 0% | 2.5% | 8.7% | 17.4% | 34.8% | 3.3 ms (1.5%) |
| `rate(m[10m15s])` (Grafana's `$__rate_interval` at a 10 m step) | 24 h, 10 m | 290 ms | 0% | 3.7% | 16.2% | 24.5% | 32.9% | −0.3 ms (0%) |
| `rate(m[5m])` with `time_series_prefer_recent_samples_table = 0` (1 h rows, what 7-day panels read) | 24 h, 10 m | 198 ms | 0% | 2.1% | 9.2% | 22.0% | 32.6% | 0.6 ms (0.3%) |

What the columns mean:

- **Per-row hand-off:** profiler samples under the per-row `add` but outside the kernel. This is all that batching removes directly.
- **Kernel's own work:** sample classification, range scans and the sortedness check, inlined into the kernel.
- **Buffer appends:** everything else under the kernel: appends into the per-bucket sample buffers, their allocations and copies.
- **Emulated saving:** the same rows of the same series fed to `timeSeriesRateToGrid … GROUP BY id` from in-memory tables twice, once as stored (bucket rows) and once concatenated into one row per series (what a batched add sees for a run). A control aggregate over the same rows is subtracted from each. The value is the median of 10 paired rounds, and its share of the PromQL query's CPU is in brackets. The per-round ranges are wide, so none of them is significant: 24 h at 2 m −38..+29 ms, 24 h at 10 m −3.4..+17.8 ms. That puts the cost at about 35 ns per storage row at most.

**Under memory pressure the picture changes; this is the only open question.** In two earlier passes the data was 4.4 times larger (4,402 series, about 0.8–1.4 GB in in-memory tables) and the host was near its 4 GiB. The same emulation then measured about 0.37 µs per row at 24 h with a 10 m step and a 5 m window: 127–149 ms, 30–33% of the grid aggregation's CPU (`bench/batch-pairs/emulate-2026-11-29-pressure-*.txt`). The extra profiler samples were in `madvise` and the allocator, and single queries jumped from 1.4 s to 5 s of CPU with 2.5 times the page faults.

The mechanism: a grid bucket that a storage-row boundary cuts in two gets its sample buffer reallocated once more when the second part arrives (`absl::InlinedVector` with one inline sample, doubling growth). That's cheap until the allocator is busy returning memory to the OS. Queries of 20–43 GB, as handoff #40's profile reports, may run in that regime, and that would explain a larger share on the 16-core capture than here. The A/B plan checks this on the capture itself.

## Why (cause)

- **The add path for array rows** (master `9299de49191b`, `src/AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesBase.h`):
  - The Aggregator calls `addBatch` or `addBatchWithNonNullPlaces` (`src/Interpreters/Aggregator.cpp:2327-2333`).
  - For array arguments, `addBatch` falls back to the generic per-row loop (lines 216-221).
  - That loop calls `add` per row, which calls `addBatchSinglePlace(row, row + 1)` (line 190).
  - From there, `addBatchSinglePlaceWithFlags` (lines 1294-1358) does the four `typeid_cast`s, the size check and `addMany`, then calls the kernel `addSamplesToBucketsImpl` (lines 1220-1241).
- **What the 7.25% at line 190 holds:** a profile attributed to the call line in `add` counts everything below it. Here that is the kernel's own work (2.1–3.9% of CPU) and the appends into the per-bucket buffers (8–23%). Batching removes only the call chain (0–0.2%).
- **The handoff's other ideas** (stepping to the next bucket without a division, skipping dead gaps by search when the step is longer than the window, and dropping the sortedness re-check) all speed up the kernel's own work. That work is 2.1–3.9% of these queries in total, so even making it free saves under 4%.

## Proposed fix

Report only. The batching itself would be about 15 lines in `addBatch`. Each run of rows with the same group would go through `addBatchSinglePlaceWithFlags`, as the single-group path already does, because the samples of consecutive rows are contiguous in the column. It is safe: the samples arrive in the same order, the `-If` flags are applied per row, and the array-size check still runs per row. But its gain on normal-use queries is far below the 5% that the CI performance comparison needs to call a change significant, so a PR would have no headline to show. Effort: S.

Two better places for the effort:

- **The per-bucket sample buffers (handoff #40).** Their appends are 8–23% of these queries and the finalize step over them is 17–43%. If #40 lands, rate, increase and delta stop buffering samples, the regrowth at row boundaries goes away with the buffers, and batching gains even less.
- **The memory-pressure case.** If the capture shows the per-row hand-off at 3% or more, batching is worth an A/B there (see the plan).

## Upstream overlap

- No open upstream PR batches the array path of `addBatch`. Searches on 2026-11-29: `AggregateFunctionTimeseriesBase addBatch`, `AggregateFunctionTimeseriesSamples`, `timeSeriesSliceSortedArray`. Nothing on James's fork branches either.
- Draft upstream PR 122983 (valerypetrov, "Keep the samples of timeSeriesRate/Increase/DeltaToGrid in one sorted buffer", updated 2026-11-29, +984/−54) rewrites the bucketing loop of `addSamplesToBucketsImpl` and targets the buffer appends. A batched `addBatch` would sit right next to its changes.
- Upstream PR 124777 (valerypetrov, dense buckets in a plain array, open) changes the bucket container.
- Merged 2026-11-26/27 (Vitaly Baranov): sample runs merged through one shared buffer, and the unsorted tail sorted by merging runs. These numbers ran on that code.
- The run grouping for rows of one sample came in with upstream commit f9a4e33a1fc2 (2026-08-16, "Bucket timeSeries*ToGrid samples in runs instead of one by one").

## How to reproduce

```bash
cd /root/nerve-workspace/research/bench/range-json-timestamps
DATA=/root/nerve-workspace/tools/clickhouse/data/batch-pairs ./server.sh start m 19401
cd ../batch-pairs
./gen.sh 19401                        # 1,000 m + 1,000 g series, 24 h, per-series scrape offsets; writes window.txt
TAG=bp3 ROUNDS=11 ./prof.sh           # the PromQL cases of cases.tsv: CPU medians and stage shares
./breakdown.sh "startsWith(log_comment, 'bp3:') AND toInt32(splitByChar(':', log_comment)[3]) > 1"
./emulate.sh setup && TAG=em5 ROUNDS=11 ./emulate.sh run    # the per-row cost by subtraction
cd ../range-json-timestamps && DATA=/root/nerve-workspace/tools/clickhouse/data/batch-pairs ./server.sh stop m
```

Outputs of this run: `bench/batch-pairs/promql-2026-11-29.txt`, `emulate-2026-11-29.txt` (no memory pressure) and `emulate-2026-11-29-pressure-{1,2}.txt` (the earlier, larger passes).
