# Reuse the arena of simple aggregate states across groups in merges
**Verdict:** worth fixing. Under paced Prometheus remote-write ingest of 1.06M live series, the branch uses 4.1% less server CPU per sample (lower in each of 4 interleaved pairs; A/A 0.45%), because the merges and inserts of the two samples tables stop allocating a memory chunk per output row (their merge CPU −8.2..−8.6%). PromQL reads don't move.
**Task:** 2026-11-25-handoff-reuse-arena-across-groups-in-ag, handoff #31 · **Build:** local, non-LTO, non-PGO builds (clang 23): A = master `9b43b39f3f15`, B = `lilred-perf-sorted-merge-arena-reuse` · **Date:** 2026-12-06
**A/B plan:** ab-plans/sorted-merge-arena-reuse.md

## What happens (plain language)
`AggregatingMergeTree` and `SummingMergeTree` merge rows with the same key one group at a time. When a `SimpleAggregateFunction` column keeps its running state in a memory pool (an "arena"), the merge threw the pool away and made a new one at the start of every group, so every output row cost one 4 KiB allocation and free, plus two updates of shared server-wide counters. The samples tables of a `TimeSeries` table are exactly this case: one row per series per hour, merged with `timeSeriesGroupArray`, in every background merge and every insert. The branch empties the pool instead and keeps its first block for the next group.

## Numbers
Dataset: James's `timeseries-ab-bench`, profile `fleet-k8s` at `standard` scale: 1,058,676 live series (7 topology labels, histograms, container metrics, pod churn), 30 s scrape, 2,000 series per remote-write request, 21.2M samples, default `TimeSeries` table, live merges. Each write cell replays the same frames into a fresh server; A and B run side by side on separate core halves, then swapped. Host: 16 vCPU Xeon (VM), 31 GiB, under the heavy-work lock.

Normal use, ingest (server CPU per sample, whole server; medians of 4 cells per arm):
| Label | Workload | A | B | Change |
|---|---|---|---|---|
| W0 | A/A: the same base binary on both core halves | 17.649 | 17.728 µs | +0.45% |
| W1 | paced remote-write ingest, all inner tables, merges running | 17.773 µs | 17.048 µs | **−4.08%** |
| W1 by pair | pass 1 forward / swapped, pass 2 forward / swapped | 18.605 / 17.813 / 17.733 / 17.553 | 17.838 / 17.150 / 16.945 / 16.850 | −4.1 / −3.7 / −4.4 / −4.0% |

The bench's own test is unpaired (Mann-Whitney over 4 cells per arm, p = 0.20; its floor for 4 vs 4 is 0.03). It ignores the pairing: the core half alone moves a cell by up to 4% (pass 1: A at 18.605 on cores 0–3, 17.813 on 4–7). Paired by pass, B was lower in all 4 pairs by 3.7–4.4%.

Where it comes from (`system.part_log`, CPU per ingested sample, medians):
| Inner table | Event | A | B | Change |
|---|---|---|---|---|
| samples | merges | 2.839 µs | 2.596 µs | −8.6% |
| recent samples | merges | 2.816 µs | 2.585 µs | −8.2% |
| samples | new parts (insert, `optimize_on_insert`), duration | 1.162 µs | 1.056 µs | −9.1% |
| recent samples | new parts, duration | 1.180 µs | 1.076 µs | −8.8% |
| tags (no arena) | merges | 0.170 µs | 0.166 µs | −2.3% |
| time ranges (no arena) | merges | 0.964 µs | 0.955 µs | −1.0% |

Normal use, reads (controls: PromQL reads with `FINAL` compile to a `GROUP BY`, not to these merges): the bench's 25 fleet-suite queries (recording rules, alerts, `/api/v1/query_range`, metadata API), 10 runs per arm. Settled: geomean −1.45%, 0 of 22 targets faster or slower (A/A spread 3.43%); active (during ingest): −1.74%, 0 of 22. Controls: `vector(42) + 1` 3.49 → 3.41 ms, `count(up{job="kubelet",cluster_name="cluster-0"})` 20.02 → 19.96 ms, `avg(node_memory_MemAvailable_bytes{cluster_name="cluster-0"} / node_memory_MemTotal_bytes{cluster_name="cluster-0"})` 36.46 → 36.66 ms (settled; none significant). The equivalence gate found all inner tables identical on A and B.

Mechanism (evidence only): `perf.py`, 13 interleaved runs per side, `max_threads = 1`, A against B' `f9f421a8471a` (the head's code); controls first:
| Label | Query | A | B' | perf.py |
|---|---|---|---|---|
| m0 | `SELECT id, samples FROM ts_group_array_parts FORMAT Null` (`timeseries_group_array.xml` q5) | 91.8 ms | 89.8 ms | same |
| m0b | the XML's 4 `GROUP BY id` queries (q0–q3) | | −2.4..+2.2% | same |
| m1 | `SELECT * FROM sm_sum FINAL FORMAT Null` (`SummingMergeTree`, numeric sums only, 2 parts × 2M keys) | 238.8 ms | 236.4 ms | same |
| m2 | `SELECT * FROM sm_any FINAL FORMAT Null` (`SimpleAggregateFunction(max, String)`, short strings: arena unused) | 180.2 ms | 173.9 ms | unstable |
| m3 | `SELECT id, samples FROM ts_group_array_parts FINAL FORMAT Null` (q4: 40,000 series, 4 parts) | 314.4 ms | 303.5 ms | −3.5%, faster (p = 0.022) |
| m3b | `INSERT INTO ts_group_array_merged SELECT id, samples FROM ts_group_array_rows SETTINGS optimize_on_insert = 1, max_insert_threads = 1` (q6) | 610.5 ms | 624.1 ms | +2.2%, same (p = 0.27) |
| m4 | `SELECT * FROM sm_arr FINAL FORMAT Null` (`SimpleAggregateFunction(groupArrayArray, Array(UInt64))`, 2 parts × 2M keys) | 402.3 ms | 231.5 ms | −42.5%, faster |
| m5 | `SELECT * FROM sm_sum_arr FINAL FORMAT Null` (the same column on `SummingMergeTree`) | 476.4 ms | 290.8 ms | −39.0%, faster |

m3b was a plan target (−2..−5%) that didn't move: 40,000 groups save about 4–11 ms of a 610 ms insert, inside its noise. In the ingest A/B the inserts' part writes of the samples tables took 9% less time.

`ArenaAllocChunks` of a merge of 10,000 groups (`06049_simple_aggregate_merge_arena_reuse`, server `query_log`): `FINAL` read 10,001 → 2, `OPTIMIZE FINAL` of `AggregatingMergeTree` 10,003 → 7; the `SummingMergeTree` merge likewise (≥ 1000 on A, < 1000 on B, 10 of 10 runs each with random settings).

## Why (cause)
`AggregatingSortedAlgorithm::AggregatingMergedData::startGroup` (`src/Processors/Merges/Algorithms/AggregatingSortedAlgorithm.cpp:201-213` at `9b43b39f3f15`) replaces `def.arena` with `std::make_unique<Arena>()` whenever the arena grew since it was made. A new `Arena` allocates nothing until its first use, so its size is 0 and any group that allocated anything triggers a new arena at the next group: one `Arena` object, one 4 KiB `MemoryChunk` (through `Allocator` and the memory tracker), the atomic `ArenaAllocChunks`/`ArenaAllocBytes` increments, and two frees per output row. `SummingSortedAlgorithm::SummingMergedData::startGroup` (`SummingSortedAlgorithm.cpp:818-822`) has the same pattern. `timeSeriesGroupArray` keeps its samples in the arena (`MixedAlignedArenaAllocator<…, 4096>`), so every samples-table row pays it.

## Proposed fix
Branch `lilred-perf-sorted-merge-arena-reuse` (compare: https://github.com/ClickHouse/ClickHouse/compare/master...JTCunning:ClickHouse:lilred-perf-sorted-merge-arena-reuse).
- `Arena::clear()` (new, `src/Common/Arena.h`): frees all chunks but the last, keeps the last one when it is no larger than an arena's first chunk (`initial_size` rounded to the page size), resets the counters, and re-poisons the kept memory for ASan and MSan. A larger chunk (one group that needed more memory) is freed, so memory between groups stays bounded as before.
- Both `startGroup`s call it when the previous groups used the arena (`usedBytes() > 0`). It is safe because `finishGroup` has already copied the results into the result columns and destroyed the states, the same point where the old arena was freed. A merge of plain sums (the arena exists but is never used) does one comparison per group, as before.
- Tests: `06049_simple_aggregate_merge_arena_reuse` (counts `ArenaAllocChunks`; master fails exactly its 3 count lines), gtests `Arena.ClearKeepsTheFirstChunk`, `Arena.ClearFreesLargerChunks`. Effort: S.

## Upstream overlap
- Open upstream PR 117095 rewrites `AggregatingMergedData::startGroup` (defers the state of one-row groups of identity functions; `timeSeriesGroupArray` is not one). Independent; whichever lands second keeps both. No upstream PR or issue covers arena reuse in merges (searched "Arena clear", "reuse arena", "ArenaAllocChunks", "AggregatingSortedAlgorithm arena", "startGroup arena").
- Submitted upstream PR 133502 (from outbox `ts-group-array-result-copy`) removed a different per-row cost on the same path (the result copy of `timeSeriesGroupArray`).

## How to reproduce
- Builds: `skills/clickhouse-local-build/scripts/build.sh start <sha>` for A `9b43b39f3f15` and B.
- Ingest: `repos/timeseries-ab-bench`: `./bin/timeseries-ab run --mode both --bin-a build/bin/9b43b39f3f15/clickhouse --bin-b build/bin/<B>/clickhouse --sha-a <A> --sha-b <B> --ch-repo repos/ClickHouse` (90 min here); its full report is kept locally (the harness is private); its key tables are in the results comment on #31.
- Mechanism: `perf_ab.sh <A bin> <B bin> /tmp/sm-tree <work> timeseries_group_array sorted_merge_arena_controls` with `bench/sorted-merge-arena-reuse/ab/sorted_merge_arena_controls.xml` beside the in-tree XML, `RUNS=13`.
