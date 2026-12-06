# A/B plan: does the tags subquery's "no settings change" verdict hold at 16 threads?
**Experiment:** ../reports/2026-11-01-tags-read-parallelism.md · **Branch:** none yet: verifies a report conclusion (handoff #9) · **Task:** 2026-10-31-handoff-measure-and-raise-read-parallel
**Claim:** at 4, 8 and 16 threads, the current tags-subquery settings (merge join, read in order, `readImpl`'s concurrent-read thresholds) stay within 10% of the best alternative on every selector shape. The selector `{__name__=~"metric_1.*"}` (502,050 series) does not get faster than about 650 ms however many threads it gets, because the tags collector serializes the first insert of every series. Without the collector, the same read scales at least 3× from 1 to 16 threads.
**Evidence so far:** measured on 2 vCPU / 4 GiB only, so at `max_threads` 1 and 2. A check on 2026-11-10 (`bench/tags-read-parallelism/streams-2026-11-10.txt`) showed that the report's "2 streams at any `max_threads`" came from this host's free-memory cap (`max_threads_min_free_memory_per_thread`, 1 GiB per thread). Lift the cap and the two shapes without a metric name read with 8–16 streams per side. The concurrent-read thresholds do change those counts (`{job="job3"}`: tags side 16 streams with `readImpl`'s thresholds, 12 with the defaults; time ranges side 15 against 5). So the report's "idea 2: the thresholds don't change the stream count" is unproven, and what more streams buy has never been measured. `metric_0` reads one in-order stream per join side under every setting, as the report says.
- 2026-12-01 upstream watch (master `3897b0dce6e5`): two changes to the measured path landed after the 2026-11-08 binary of the streams check: upstream PR 127847 (merged 2026-11-12) joins the time ranges table with `ANY` in the selector, and upstream PR 129064 (merged 2026-11-11) adds the id-ranges index hint to the time ranges read. Upstream PR 122051 (native histograms, merged 2026-11-30) changed the selector's samples read, not the tags subquery. Before timing, re-run `streams.sh` and the smoke on the master of the run (`clickhouse-ab-kit-dryrun` §1): the join step and the stream counts above may differ. Open upstream PR 132565 would remove the tags store from the selector; if it lands first, re-check the shapes.
- 2026-12-06 dry run on A `9b43b39f3f15` and B = A with the plan's settings (`bench/tags-read-parallelism/smoke-2026-12-06.txt`): the kit failed at `derive.py` (master now generates `ANY LEFT JOIN`), fixed and re-run end to end; streams at 100k series are 2 per side (under the read thresholds); results identical; direction as claimed. `t5.py` added for an interleaved T5. The full run followed the same morning: see Results.

## Builds
- One build, current master. This experiment changes query settings only, so every variant runs on the same binary and the same server. Record the version and the git hash. The 2026-11-10 check ran on 26.11.1.1642, where TimeSeries tables also have an `.inner_id.recentsamples` table. The tags subquery doesn't read it.

## Machine
- 16 vCPU and at least 64 GiB RAM. The claim is about scaling to 16 threads, and 64 GiB keeps the 1 GiB-per-thread free-memory cap from binding. Still pass `max_threads_min_free_memory_per_thread=0` explicitly and confirm the stream counts with `streams.sh` before timing. Local NVMe. Warm runs only, since the claim is about CPU and locks, not I/O. Nothing else running. Note the CPU model.

## Data
The handoff #9 generator, scripted in `bench/tags-read-parallelism/load.sh`: the first SERIES/10 series are `metric_0`, the rest are spread over `metric_1` … `metric_199`; 6 labels; `job` has 10 values independent of the metric. Every inner table is merged to one part. The tags subquery reads only the tags and time ranges tables, so its cost depends on the series count, not on the samples per series.

| size | command | why |
|---|---|---|
| small | `SERIES=100000 SAMPLES=20 ./load.sh` | the 502-series and 100k-series shapes at low cost |
| report | `SERIES=1000000 SAMPLES=20 ./load.sh` | same data as the report's tables 1–3, so the numbers line up |
| handoff | `SERIES=1000000 SAMPLES=240 ./load.sh` | the handoff's real sample count, for the full selector's share (table 3) |
| large | `SERIES=5000000 SAMPLES=20 ./load.sh` | the collector's cost grows with matching series: the name regex then matches about 2.5M |

Run each size on a fresh server directory (`config.xml` in the bench directory; raise `max_server_memory_usage` and the profile's `max_memory_usage` to fit the machine). Then run `python3 gen.py && python3 derive.py` to extract `sub_<k>.sql` (current), `nojoin_<k>.sql` (no time ranges join) and `ids_<k>.sql` (id only, no collector) from the server's own log, so the SQL is what this build generates.

## Cases
Shapes: 0 `metric_1{job="job3"}` (502 series at the report size), 1 `metric_0` (100,000), 2 `{job="job3"}` (100,118), 3 `{__name__=~"metric_1.*"}` (502,050). Predictions are for the report size; the report's 2 vCPU medians come first.

| case | query | role | predicted |
|---|---|---|---|
| T1 settings sweep | `sweep.py` over `sub_<k>.sql`: merge join in order (current), merge join not in order, hash in order, hash not in order, parallel_hash | target | current within 10% of the best variant on every shape at 4, 8 and 16 threads. Not in order stays slower: +11–51% on 2 vCPU, predicted +10–50% |
| T2 named metric | shape 1, current | target | 148 ms (1 thread) → 120 ms (2) → **110–125 ms at 4–16 threads**: one in-order stream per side, so flat |
| T3 no metric name | shape 2, current | target | 488 → 377 ms → **260–380 ms at 16 threads**: the reads and the tags-side sort can use 15–16 streams; the merge join and the collector stay serial (~60% of the 1-thread time) |
| T4 collector serialization | shape 3, `sweep2.py`: current, no join, id only | target (mechanism) | current 1,116 → 1,142 ms → **650–1,150 ms at 16 threads**. No join: 667 ms at 1 thread, and **< 1.5× faster at 16 threads** (2 threads was slower: 716 ms). Id only: 399 ms at 1 thread, **≥ 3× faster at 16 threads** |
| T5 thresholds | shape 2 and 3, current, with `readImpl`'s thresholds (`merge_tree_min_bytes_for_concurrent_read=4194304, merge_tree_min_rows_for_concurrent_read=0`) against the defaults | target (idea 2) | stream counts as in `streams-2026-11-10.txt` (16/15 against 12/5 on shape 2); wall within 5%, since the 15→1 merge into a single-thread join consumes the extra streams |
| T6 full selector share | `full.py`, all 4 shapes, `max_threads` 1, 4, 16, on the handoff size (240 samples) and the report size | target (priority) | tags subquery share (T1 current ÷ full) at 16 threads: **20–50%** at 240 samples (48–73% at 20 samples, 1 thread). This decides whether the collector fix (handoff #3) comes first |
| T7 scale | T1 and T4 on the large size | edge | the collector's share grows with matching series: shape 3 current ≥ 60% collector at 16 threads |
| G1 | shape 0 (502 series), every variant | guard | 12 ms, unchanged at every thread count; parallel_hash stays slower (17 ms on 2 vCPU) |
| G2 | `tests/performance/promql_selector_pk_range.xml`: `sum(pkr_metric{dc=~".*"})`, `sum(rate(pkr_metric[30m]))` | guard | unchanged (no settings in this experiment reach it; it confirms the server is comparable to CI) |
| G3 | `tests/performance/promql_selector_id_range_row_cost.xml` (sets `max_threads = 4`) | guard | unchanged |
| G4 | `tests/performance/timeseries_id_to_group.xml` (`timeSeriesStoreTags` then `timeSeriesIdToGroup`) | guard | the collector's single-thread cost, for comparison with T4 |

## Method
- One server; variants interleaved per round (A B C D E A B …) as `sweep.py` does. Round 0 is the warm-up and is dropped. Rounds: N = 15 for shapes 1–3, N = 50 for shape 0.
- Every run sets `EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0"` so the stream count follows `max_threads` on any machine.
- Commands, in the data directory with `bench/tags-read-parallelism/` on the path:
  ```bash
  MT=16 ./streams.sh                                                  # stream counts first; save next to the timings
  EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0" python3 sweep.py 15 1,2,3 1,4,8,16 > ab/sweep.jsonl
  EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0" python3 sweep.py 50 0 1,4,16 >> ab/sweep.jsonl
  EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0" python3 sweep2.py 15 1,2,3 1,4,8,16 > ab/sweep2.jsonl
  EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0" python3 full.py 1,4,16 > ab/full.jsonl
  clickhouse client --param_run=<run id from the log_comment rNNN_ prefix> --queries-file sig.sql > ab/sig.txt
  ```
- T5: run `sweep2.py`'s current variant twice, once with `readImpl`'s thresholds and once with `EXTRA_SETTINGS` overriding them to the defaults (`merge_tree_min_bytes_for_concurrent_read=251658240, merge_tree_min_rows_for_concurrent_read=163840`, the later setting wins).
- G2–G4: `tests/performance/scripts/perf.py` with each XML against the server, 1 run.

## Metrics
- Wall time (median, min–max), CPU (`UserTimeMicroseconds + SystemTimeMicroseconds`), `memory_usage` and `peak_threads_usage` from `system.query_log`. All of these are already in the sweep output.
- Significance: `bench/tags-read-parallelism/sig.sql` gives each variant's median ratio to the current setting and a two-sided Mann-Whitney p-value. A variant counts as different only if the ratio is outside 0.95–1.05 and p < 0.005, the CI comparison's 5% floor at 99.5%.
- Collector lock wait (T4, T7): run shape 3 once more at 16 threads with `query_profiler_real_time_period_ns=1000000, log_comment='lockwait'` and count the samples taken inside the collector:
  ```sql
  SELECT count() AS samples, uniqExact(thread_id) AS threads, countIf(syms[1] ILIKE '%lock%' OR syms[1] ILIKE '%futex%' OR syms[1] ILIKE '%syscall%') AS in_lock_wait, topK(5)(syms[1]) AS top_frames
  FROM (SELECT thread_id, arrayMap(a -> demangle(addressToSymbol(a)), trace) AS syms FROM system.trace_log
        WHERE trace_type = 'Real' AND query_id = (SELECT query_id FROM system.query_log WHERE log_comment = 'lockwait' AND type = 'QueryFinish' ORDER BY event_time DESC LIMIT 1))
  WHERE arrayExists(s -> s LIKE '%TimeSeriesTagsCollector%', syms)
  SETTINGS allow_introspection_functions = 1
  ```
  Predicted: samples from about 16 threads, and most of them waiting on the lock (`in_lock_wait` > 50% of `samples`).

## Correctness
- `sweep.py` asserts that every variant returns the same `sum(sipHash64(x)), count()` as the first, and stops otherwise. Record the series count per shape and size.

## Pass / fail
- **Confirmed:** T1 has no variant significantly faster than the current one by more than 10% on any shape at any thread count; T4's id-only variant scales ≥ 3× while the no-join variant scales < 1.5×; the lock-wait query shows the collector waiting. The report's verdict stands at 16 threads; add the 16-thread table to the report.
- **Verdict flips for selectors without a metric name:** hash or parallel_hash is significantly faster than the current setting by more than 15% on both shapes 2 and 3 at 16 threads, with memory ≤ 1.5×. Then the candidate change is to use a hash join for the time ranges join only when the selector has no exact `__name__` match. That condition is structural (the tags side isn't in `id` order then), so it needs no new row threshold. It goes to James as a proposal with these numbers.
- **The cause is wrong:** the no-join variant also scales ≥ 3×, or the lock-wait share is small. Then the collector isn't the serial part at scale; find what is (`log_processors_profiles=1`, sum `elapsed_us` by processor) and revise the report's "Why" section.
- **T5:** `readImpl`'s thresholds significantly slower than the defaults by more than 5% at 16 threads means the subquery shouldn't inherit them. Report it; it's a one-line change in `readImpl`.
- **T6** decides the order of the next work, not pass/fail. A tags-subquery share ≥ 25% on shape 3 at 240 samples and 16 threads makes the collector change (handoff #3) the next branch.

## Checklist
- [ ] record the build version and hash, the CPU model and the RAM
- [ ] load each size (`load.sh`); record the on-disk sizes it prints
- [ ] `gen.py`, `derive.py`, `streams.sh` per size; save the stream counts under `bench/tags-read-parallelism/ab/`
- [ ] run T1–T7 and G1–G4; save the raw output under `bench/tags-read-parallelism/ab/`
- [ ] `sig.sql` per run; lock-wait query for shape 3
- [ ] add a 16-thread table to the report, correct or confirm the verdict, update the backlog row

## Results (local build, 2026-12-06)
- **Build:** base `9b43b39f3f15` (master of 2026-12-06 02:45 UTC, version 26.12.1.1), clang 23.1.6, CI's no-LTO PR flags, `-g0`: a non-LTO, non-PGO build. Settings-only experiment, so every variant ran on that one binary and one server. A/A floor of this base (`aa_noise` in its `BUILD_INFO`): no significant change, max |change| 0.6% on `promql_selector_pk_range`.
- **Machine:** 16 vCPU Xeon (VM), 31 GiB, clang 23, non-LTO build. Local disk, warm runs only, nothing else timed (heavy-work lock held; an upstream-watch refresh, network-bound and under 1% CPU, ran during the first report-size sweep).
- **Tables:** `TimeSeries SETTINGS version = 12, samples_bucket_step_seconds = 3600` (bucketed samples, so `readImpl` sets `merge_tree_min_rows_for_concurrent_read = 0` as well as the 4 MiB byte threshold). Master now joins the time ranges table with `ANY LEFT JOIN` (upstream PR 127847); `derive.py` was fixed for it in the dry run (`bench/tags-read-parallelism/smoke-2026-12-06.txt`).
- **Method:** as planned. `EXTRA_SETTINGS="max_threads_min_free_memory_per_thread=0"`; variants interleaved per round, round 0 dropped; N = 15 (shapes 1–3), 50 (shape 0), 7 for the full selector and the 240-sample `sweep2.py`. T5 ran with the new interleaved `t5.py` instead of two `sweep2.py` passes. Significance by `sig.sql` (outside 0.95–1.05 and p < 0.005). Raw output: `bench/tags-read-parallelism/ab/`.
- **Stream counts** at `max_threads = 16`, report size (`ab/report-streams.txt`): as on 2026-11-10. `{job="job3"}`: tags side 16 streams with `readImpl`'s thresholds, 12 with the defaults; time ranges side 15 against 5. `{__name__=~"metric_1.*"}`: 8 against 9, and 15 against 5. `metric_0` and `metric_1{job="job3"}`: one in-order stream per join side under every setting.
- **Correctness:** every variant returned the same `sum(sipHash64(x)), count()` per shape and size. Series per shape: 502 / 100,000 / 100,118 / 502,050 at 1M series; 500,000 / 499,760 / 2,510,056 for shapes 1–3 at 5M.

**Normal-use queries: the full selector, through the PromQL entry point** (1M series, 240 samples per series, the handoff's size; the tags subquery share is `sweep2.py`'s current variant over this wall time). Query: `SELECT count(), sum(length(samples)) FROM timeSeriesSelector(ts, '<selector>', toDateTime64(<t_end> - 300, 3), toDateTime64(<t_end>, 3), 'samples')`.

| Query (selector, series) | 1 thread | 4 threads | 16 threads | tags subquery share at 16 threads |
|---|---|---|---|---|
| `metric_1{job="job3"}` (502), control | 16 ms | 14 ms | 15 ms | ~50% (8 of 14 ms at 20 samples) |
| `metric_0` (100,000) | 150 ms | 64 ms | 78 ms | 64% |
| `{job="job3"}` (100,118) | 649 ms | 214 ms | 139 ms | 55% |
| `{__name__=~"metric_1.*"}` (502,050) | 913 ms | 417 ms | 448 ms | **76%** |

At 20 samples per series (the report's size) the same queries take 17/15/14, 142/64/67, 632/197/124 and 952/415/396 ms, and the name-regex share at 16 threads is 92%. The two selectors with the most matching series stop getting faster after 4 threads.

**Mechanism: the tags subquery alone, settings sweep (T1, G1)** (1M series; the subquery as this build generates it, `sub_<k>.sql`, run as `SELECT sum(sipHash64(x)), count() FROM (<subquery>)` with `readImpl`'s thresholds). Cells: the current setting's median wall, then each alternative's ratio to it; **bold** = significant and more than 10% faster.

| Query (selector) | threads | current: merge join, in order | merge join, not in order | hash, in order | hash, not in order | parallel_hash | hash memory vs current |
|---|---|---|---|---|---|---|---|
| `metric_1{job="job3"}` | 1 / 4 / 16 | 8 / 8 / 8 ms | 1.12 / 1.00 / 1.12 | 1.25 / 1.25 / 1.38 | 1.12 / 1.25 / 1.38 | 1.12 / 1.25 / 1.38 | 1.0 |
| `metric_0` | 1 | 91 ms | 1.21 | 1.12 | 1.09 | 1.11 | 1.4 |
| `metric_0` | 4 / 8 / 16 | 40 / 45 / 48 ms | 1.95 / 1.89 / 1.88 | 1.40 / 1.29 / 1.29 | 1.37 / 1.29 / 1.25 | 1.41 / 1.26 / 1.27 | 1.5–1.7 |
| `{job="job3"}` | 1 | 282 ms | 1.34 | 1.09 | 1.11 | 1.09 | 1.6 |
| `{job="job3"}` | 4 / 8 | 96 / 76 ms | 1.28 / 1.23 | 1.01 / 0.93 | 1.01 / 0.93 | 0.99 / 0.92 | 1.1 |
| `{job="job3"}` | 16 | 78 ms | 1.05 | **0.865** | **0.865** | **0.871** | 1.2 |
| `{__name__=~"metric_1.*"}` | 1 / 4 / 8 | 684 / 318 / 338 ms | 1.19 / 1.15 / 1.07 | 0.97 / 0.97 / 0.97 | 0.94 / 0.99 / 0.99 | 0.95 / 0.99 / 0.98 | 1.1–1.2 |
| `{__name__=~"metric_1.*"}` | 16 | 364 ms | 0.99 | **0.900** | **0.887** | **0.904** | 1.1 |

At 5M series (T7, `ab/large-sig.txt`) the hash join's edge is gone: `{job="job3"}` 0.99–1.01 at 8 and 16 threads (1.15 at 1 thread), `{__name__=~"metric_1.*"}` 0.99–1.02 at every thread count, with 1.1–1.25× the memory. Turning in-order reading off is still slower everywhere (1.04–1.34×).

**Mechanism: where the time goes (T4, T7)**: the same subquery, current, without the time ranges join (collector kept), and id only (join kept, no collector). Median wall; scaling = 1 thread ÷ 16 threads.

| Query (selector, size) | variant | 1 thread | 4 | 8 | 16 | scaling |
|---|---|---|---|---|---|---|
| `{__name__=~"metric_1.*"}`, 1M | current | 693 ms | 317 | 312 | 345 | 2.0× |
| | no join | 440 ms | 268 | 278 | 298 | **1.48×** |
| | id only | 214 ms | 110 | 110 | 115 | **1.86×** |
| `{__name__=~"metric_1.*"}`, 5M (2.5M series) | current | 4,653 ms | 2,518 | 2,564 | 2,688 | 1.7× |
| | no join | 3,520 ms | 2,460 | 2,597 | 2,639 | 1.33× |
| | id only | 1,101 ms | 500 | 475 | 488 | 2.3× |
| `{job="job3"}`, 1M | current / no join / id only | 288 / 180 / 143 ms | | | 80 / 56 / 48 | 3.6× / 3.2× / 3.0× |

- **Collector lock wait** (shape 3, 1M, 16 threads, real-time profiler at 1 ms, `ab/report-lockwait.txt`): 6,467 samples over 18 threads; 4,119 of them (64%) are inside `ContextTimeSeriesTagsCollector`, from 17 threads, and 3,763 of those (91%) sit in `syscall` (the futex wait on its mutex). Predicted > 50%.
- **Collector share** of the name-regex subquery at 16 threads: (current − id only) ÷ current = 67% at 1M series, 82% at 5M (T7 predicted ≥ 60%).
- **T5, the concurrent-read thresholds** (`ab/report-t5.jsonl`): the defaults against `readImpl`'s 0.975 (p 0.80) and 1.026 (p 0.28) on `{job="job3"}` at 4 and 16 threads, 1.026 (p 0.02) and 0.993 (p 0.76) on the name regex. The thresholds change the stream counts above but not the wall time. Predicted: within 5%.
- **G2–G4** (the `tests/performance` XMLs) were not run: no setting in this experiment reaches them.

**Verdict against the pass rule: partly confirmed. The report's verdict stands (no settings change), and the collector is confirmed as the serial part at 16 threads. Two predictions fail.**
- Confirmed: the collector holds the name-regex selector back. Without the join (collector kept) it scales only 1.48× from 1 to 16 threads, 91% of the collector's profiler samples are lock waits from 17 threads, and its share grows from 67% to 82% between 1M and 5M series. T5: the thresholds don't matter (within 3%, not significant).
- Failed: "id only scales ≥ 3×". It scales 1.86× (2.3× at 5M), because the merge join is one thread (`MergeJoinTransform 2 → 1`) after a 15–16-stream read. So "confirmed" in the strict sense doesn't hold.
- Failed: "no variant more than 10% faster". The hash joins are 11–14% faster on the two selectors without a metric name at 16 threads at 1M series (significant), but not the 15% the "verdict flips" rule asks for, and the edge is gone at 5M series (−1..+2%). The current setting is the best one by 25–95% on `metric_0` at 4–16 threads. A hash join for selectors without a metric name isn't worth proposing.
- T6 (the order of the next work): the tags subquery is 55–76% of the full selector at 16 threads on the handoff's 240 samples, far above the plan's 25% bar. That points at the collector, which is handoff #3's code: James closed #3 on 2026-11-24 as superseded by upstream PR 132565 (tags passed as a column, which drops the collector from the PromQL selector). That PR is open and hasn't moved since 2026-11-23.
- Against the 2 vCPU numbers (2026-11-01): the name-regex subquery went from 1,116 → 1,142 ms at 1 → 2 threads there to 684 → 364 ms at 1 → 16 threads here (best 318 ms at 4). The plan's absolute predictions for 16 threads (650–1,150 ms, 260–380 ms, 110–125 ms) were set from the slower host; the shape of the claim (no scaling past a few threads where many series match) holds.
