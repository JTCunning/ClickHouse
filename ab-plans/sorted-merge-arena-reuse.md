# A/B plan: reuse the arena of simple aggregate states across groups in merges
**Results 2026-12-06 (run 1, here):** pass. W1 server CPU per sample −4.08% (17.773 → 17.048 µs; lower in each of the 4 core-swapped pairs, −3.7..−4.4%; A/A 0.45%; the bench's unpaired Mann-Whitney p = 0.20 with 4 cells per arm); W2 merge CPU samples −8.6%, recent samples −8.2% (tags −2.3%, time ranges −1.0%); reads C1/C2 no significant change (settled −1.45%, active −1.74%, 0 of 22; A/A 3.43%), equivalence gate passed. M5 −3.5% (faster), M6 +2.2% same (the target that didn't move), M0–M4 same; added shapes (`bench/…/ab/sorted_merge_arena_controls.xml`): `groupArrayArray` `FINAL` of 2M keys −42.5% (Aggregating) and −39.0% (Summing), plain sums and an unused arena same. Tests as predicted. Raw perf.py output: `bench/sorted-merge-arena-reuse/ab/`; the bench's report is kept locally (private harness), its tables are in the results comment. The ingest run used `0fb083dce468`; the perf.py run and the tests used `f9f421a8471a` (adds the `usedBytes()` guard and MSan poisoning).
**Experiment:** ../reports/2026-12-06-sorted-merge-arena-reuse.md · **Branch:** `lilred-perf-sorted-merge-arena-reuse` @ `aeb2c19de5e` (base master `9b43b39f3f15`) · **Task:** 2026-11-25-handoff-reuse-arena-across-groups-in-ag · **Issue:** #31
**Claim:** under paced Prometheus remote-write ingest, the background-merge CPU per sample of a default `TimeSeries` table drops by about 2–5%, and the insert CPU per sample by 0–2%, because a merge of the samples tables (`SimpleAggregateFunction(timeSeriesGroupArray, ...)`) no longer frees and allocates a 4 KiB arena chunk per output row. PromQL reads don't reach the change (their `FINAL` is a `GROUP BY`) and must not move. Mechanism: `ArenaAllocChunks` of a merge of 10,000 groups goes from about 10,000 to a handful.
**Evidence so far:** the handoff's profile on master `ee9db68a1373` (1M active series, 8 cores): `Arena` allocation, its atomic profile events and `je_free` under `AggregatingSortedAlgorithm` were 4.42% of merge CPU (0.325 µs/sample in merges, 0.448 µs/sample with `optimize_on_insert`, of 15.37 µs/sample of server CPU); a prototype of the same mechanism cut that to 0.002 µs/sample. Counted on the base build `9b43b39f3f15` here (`clickhouse local`, `system.events`): one chunk per group in each of the four paths, `optimize_on_insert` INSERT (10,000 per 10,000 rows), `SELECT ... FINAL` (+10,001), `OPTIMIZE FINAL` of `AggregatingMergeTree` (+10,003) and of `SummingMergeTree` (+10,006).

## Builds
- A: the base, master `9b43b39f3f15` (`build/BASE`): `build/bin/9b43b39f3f15/clickhouse`. B: the branch head on that base, built incrementally: `build/bin/<head sha12>/clickhouse`.
- Both: clang 23, CI's no-LTO PR flags, `-g0`, no sanitizers. Results say "non-LTO, non-PGO build".

## Machine
- This host: 16 vCPU Xeon (VM), 31 GiB, Ubuntu 24.04, under the heavy lock. Nothing in the claim needs another machine.

## Data
- Normal use: James's `timeseries-ab-bench` (`repos/timeseries-ab-bench`, main `e870395`), profile `profiles/fleet-k8s.json` at its classifier's `standard` scale (6 clusters; 7 topology labels, histograms, container metrics, pod churn, 30 s scrape, 2,000 series per request), default `TimeSeries` table, live merges.
- Mechanism: `tests/performance/timeseries_group_array.xml` as it is on master (40,000 series, 4 parts of rows of 60 samples, 9.6M samples).

## Cases
Normal use (the headline), from `timeseries-ab-bench run --mode both` (classifier: `both`, live merges):
| Label | Query / workload | Role | Predicted change |
|---|---|---|---|
| C1 | the bench's 25 fleet-suite queries, settled (recording rules, alerts, `/api/v1/query_range`, metadata API, 3 controls) | control | 0 (no PromQL read reaches the merge algorithm) |
| C2 | the same 25 queries, active (during paced ingest and live merges) | control | 0, not judged per query (merges compete for CPU) |
| W1 | paced remote-write ingest: insert CPU per sample (`cpu_us_per_sample`, write cell) | measured | −0..−2% (`optimize_on_insert` merges every insert block of the samples tables) |
| W2 | background merges during that ingest: merge CPU per sample (merge cell) | target | −2..−5% |

Mechanism (evidence only), `perf_ab.sh` on `timeseries_group_array.xml`, `RUNS=13`, `max_threads = 1` (the XML's):
| Label | Query | Role | Predicted change |
|---|---|---|---|
| M0 | `SELECT id, timeSeriesGroupArrayState(samples) FROM ts_group_array_rows GROUP BY id FORMAT Null` (q1) | control | 0 |
| M1 | `SELECT id, timeSeriesGroupArrayState(timestamp, value) FROM ts_group_array_samples GROUP BY id FORMAT Null` (q3) | control | 0 |
| M2 | `SELECT id, samples FROM ts_group_array_parts FORMAT Null` (q5) | control | 0 |
| M3 | `SELECT id, timeSeriesGroupArray(samples) FROM ts_group_array_rows GROUP BY id FORMAT Null` (q0) | control | 0 (the aggregator, not a merge) |
| M4 | `SELECT id, timeSeriesGroupArray(timestamp, value) FROM ts_group_array_samples GROUP BY id FORMAT Null` (q2) | control | 0 |
| M5 | `SELECT id, samples FROM ts_group_array_parts FINAL FORMAT Null` (q4) | target | −3..−8% (40,000 groups) |
| M6 | `INSERT INTO ts_group_array_merged SELECT id, samples FROM ts_group_array_rows SETTINGS optimize_on_insert = 1, max_insert_threads = 1` (q6) | target | −2..−5% |
| M7 | `ArenaAllocChunks` of the counted queries of `06049_simple_aggregate_merge_arena_reuse` | count | ~10,000 → < 1000 (the test asserts it) |

## Method
- `clickhouse-local-build` §5. Build A and B; run the branch tests on B, and the new test on A.
- W1/W2/C1/C2: `./bin/timeseries-ab run --mode both --bin-a build/bin/9b43b39f3f15/clickhouse --bin-b build/bin/<B>/clickhouse --sha-a 9b43b39f3f15e9588d9b9198f1e7782e64c40bd9 --sha-b <B sha> --ch-repo /root/nerve-workspace/repos/ClickHouse` (its runner takes the heavy lock itself: don't hold it around this command). Default run count. The headline is the bench's `Effect:` line.
- M0–M6: `heavy_lock.sh acquire sorted-merge-arena-reuse`, then `perf_ab.sh build/bin/9b43b39f3f15/clickhouse build/bin/<B>/clickhouse build/ClickHouse-src <work dir> timeseries_group_array` with the tree at B, then release.
- Noise: the base's A/A floor (`aa_noise=` in `build/bin/9b43b39f3f15/BUILD_INFO`: max |change| 0.6%, all `same`) and the bench's own A/A cells.

## Correctness
- The bench's strict parity check on the settled reads (A and B give the same answers).
- `06049_simple_aggregate_merge_arena_reuse` passes on B 10 of 10; on A it fails only in its 4 count lines (`... 0` instead of `... 1`), and its result lines are equal on both.
- `gtest --gtest_filter='Arena.*'` passes on B.

## Pass / fail
- **Pass:** W2 lower on B at the bench's significance (its `Effect:` line not "within A/A noise"), M5 significantly faster, no control (C1, M0–M4) significantly slower, the tests as above.
- **Fail:** W2 within noise means the per-group churn is too small a share of merge CPU on this workload to matter end to end. Report "no measurable change in normal TimeSeries ingest" and ask James to park or drop. A slower control means a cost I haven't found: triage per `clickhouse-ab-results-triage`.

## Checklist
- [ ] build A and B here; record both shas
- [ ] tests on B; the new test on A
- [ ] dry-run: the bench at `--runs 2` on A and B
- [ ] full runs; raw output under `bench/sorted-merge-arena-reuse/ab/`
- [ ] result tables with the full query in every row
- [ ] `prs/sorted-merge-arena-reuse.md` filled in
- [ ] outbox item and results comment
