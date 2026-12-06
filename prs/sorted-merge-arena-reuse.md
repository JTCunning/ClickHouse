# Reuse the arena of simple aggregate states across groups in merges

**Branch:** [`lilred-perf-sorted-merge-arena-reuse`](https://github.com/ClickHouse/ClickHouse/compare/master...JTCunning:ClickHouse:lilred-perf-sorted-merge-arena-reuse) @ `aeb2c19de5e` (base master `9b43b39f3f15`) · fork issue #31 · A/B plan: `ab-plans/sorted-merge-arena-reuse.md` · report: `reports/2026-12-06-sorted-merge-arena-reuse.md`

<!-- upstream:start (the PR body is everything between these markers; the title is the heading above) -->
### Changelog category (leave one):
- Performance Improvement

### Changelog entry (a [user-readable short description](https://github.com/ClickHouse/ClickHouse/blob/master/docs/changelog_entry_guidelines.md) of the changes that goes into CHANGELOG.md):
Merges, `FINAL` reads and inserts with `optimize_on_insert` of `AggregatingMergeTree`, `SummingMergeTree` and `CoalescingMergeTree` tables no longer allocate and free a memory chunk for every row they write for `SimpleAggregateFunction(groupArrayArray, ...)` and `SimpleAggregateFunction(timeSeriesGroupArray, ...)` columns, and for strings of up to 2 KiB in `SimpleAggregateFunction(any/min/max, String)` columns and in the columns of `CoalescingMergeTree`. Prometheus remote-write ingest into a `TimeSeries` table uses about 4% less CPU per sample, and the merges of its samples tables about 8% less.

### Description

`AggregatingSortedAlgorithm` and `SummingSortedAlgorithm` keep the states of `SimpleAggregateFunction` columns in an `Arena`, and replace it with a new one at the start of every group whose previous group allocated in it. A new arena allocates its first 4 KiB chunk on first use, so every output row of such a merge allocates and frees a chunk through the memory tracker and increments the atomic `ArenaAllocChunks` and `ArenaAllocBytes` profile events: 10,000 chunks for a merge of 10,000 keys. The samples tables of `TimeSeries` (`SimpleAggregateFunction(timeSeriesGroupArray, ...)`, one row per series and hour) pay this in every background merge and every insert.

Now `startGroup` calls a new `Arena::clear` when the previous groups used the arena. It forgets the allocations and keeps the last chunk when it is no larger than an arena's first chunk (`initial_size` rounded up to the page size); a group that needed more memory frees it, so the memory held between groups stays bounded as before. `finishGroup` has already copied the results into the result columns and destroyed the states when the next group starts, which is where the old arena was freed. A merge of plain sums, which creates the arena but never allocates in it, does one comparison per group as before. Unchanged: `AggregateFunction` columns (their states live in the arenas of `ColumnAggregateFunction`).

x86-64, 16 vCPU, clang 23, non-LTO build, base `9b43b39f3f15`. Ingest: remote-write replay of 1.06M active series (Kubernetes-fleet labels, 30 s scrape, 21.2M samples) into a default `TimeSeries` table with merges running; base and this PR side by side on separate core halves, 2 passes each way with the halves swapped (4 pairs); A/A 0.45%. Reads: 25 recording-rule, alert and HTTP API queries on the ingested data, 10 interleaved runs per side.

| Label | Query | Base | This PR |
| --- | --- | --- | --- |
| c1 | `count(up{job="kubelet",cluster_name="cluster-0"})` (control) | 20.02 ms | 19.96 ms |
| c2 | 22 more reads: recording rules, alerts, `query_range` and 3 metadata API calls (control) | | geomean −1.5%, none significant (A/A ±3.4%) |
| w1 | remote-write ingest: server CPU per sample | 17.77 µs | 17.05 µs (−4.1%; lower in each of the 4 pairs, −3.7..−4.4%) |
| w2 | merges of the samples table: CPU per ingested sample | 2.84 µs | 2.60 µs (−8.6%; each pair −7.0..−9.8%) |
| w3 | merges of the recent samples table | 2.82 µs | 2.59 µs (−8.2%; each pair −7.2..−9.4%) |

Merges of other shapes, `max_threads = 1`, 13 interleaved runs (`perf.py`); m1, m2, m4, m5 merge 2 parts of 2M keys:

| Label | Query | Base | This PR |
| --- | --- | --- | --- |
| m1 | `SELECT * FROM t FINAL` on `SummingMergeTree`, numeric sums only (control) | 238.8 ms | 236.4 ms (same) |
| m2 | `SELECT * FROM t FINAL` on `AggregatingMergeTree`, `SimpleAggregateFunction(max, String)` of short strings (control) | 180.2 ms | 173.9 ms (unstable) |
| m3 | `SELECT id, samples FROM ts_group_array_parts FINAL FORMAT Null` (`timeseries_group_array.xml`, 40,000 series) | 314.4 ms | 303.5 ms (−3.5%) |
| m4 | `SELECT * FROM t FINAL` on `AggregatingMergeTree`, `SimpleAggregateFunction(groupArrayArray, Array(UInt64))` | 402.3 ms | 231.5 ms (−42.5%) |
| m5 | the same column on `SummingMergeTree` | 476.4 ms | 290.8 ms (−39.0%) |

The other queries of `timeseries_group_array.xml` (the `GROUP BY`s, the read without `FINAL`, and the `optimize_on_insert` insert, −2.4%..+2.2%) are unchanged. The replayed inner tables are identical on both sides, and the 25 PromQL queries return the same results.

Tests: `06049_simple_aggregate_merge_arena_reuse` reads `ArenaAllocChunks` from `system.query_log` for a `FINAL` read and an `OPTIMIZE FINAL` of an `AggregatingMergeTree` table and an `OPTIMIZE FINAL` of a `SummingMergeTree` table, 10,000 groups each, with one group that keeps a string larger than the first chunk; master fails exactly its three count lines (10,001 to 10,006 chunks each, 2 to 7 with this PR), as does this PR with `clear()` replaced by a new arena again. The gtests `Arena.ClearKeepsTheFirstChunk` and `Arena.ClearFreesLargerChunks` check the kept chunk, the freed larger chunks and the ASan poisoning of cleared memory.

Open https://github.com/ClickHouse/ClickHouse/pull/117095 changes `AggregatingMergedData::startGroup` too (it defers the state of one-row groups of identity functions); the two are independent.
<!-- upstream:end -->

<details>
<summary>Self-review and notes (not for upstream)</summary>

- **Preflight (1 round, independent bot-style review on `71442f50e1c`):** ⚠️ Request changes only for the then-missing numbers and the changelog wording; "the code change itself needs no change for approval". No Blocker or Major. Taken: the entry text (with `CoalescingMergeTree`, "long strings"); the outlier group of 06049 now keeps a 10,000-byte `max(String)` value in the arena (the old `range(2000)` group went to the heap and never reached the larger-chunk path); `__msan_poison` of the kept chunk next to the ASan poisoning; the `usedBytes() > 0` guard, so plain-sum `SummingMergeTree` merges (arena created lazily in `addRowImpl`, never used) skip the clear (control m1 measured). Reviewer preconditions P1–P5 all hold (nothing points into the arena after `finishGroup`; `create` takes no arena; `clear` keeps a head only when the arena had one chunk; no other reader of `Arena::head`; `arena_size` had no other user).
- **Builds and runs:** the ingest A/B (w1–w3, c1–c2) ran on B `0fb083dce468`; `f9f421a8471` then added the guard (skips the clear only for an arena no group used: on the samples tables every group uses it, so the measured path is the same) and the MSan poisoning (no code in a release build). m1–m5 and all tests ran on B' `f9f421a8471a`; head `aeb2c19de5e` changes only the test.
- **Statistics caveat:** the ingest harness tests w1 unpaired (Mann-Whitney, 4 cells per side: p = 0.20, its floor for 4 vs 4 is 0.03) and the core half alone moves a cell by up to 4%; paired by pass, the PR was lower in all 4 pairs. The text states the pairing rather than a p-value.
- **CI notes for James:** `timeseries_group_array.xml` is in-tree; m1, m2, m4, m5 come from a local XML (not part of the PR). Test 06049 is free on master `cc1250811de` (2026-12-06), and the branch merges cleanly with it.
- **Preflight round 2 (on `aeb2c19de5e`, with the numbers):** `Status: ✅ Approve`, no Blocker or Major. Taken: the changelog entry (strings only up to 2 KiB gain: `SingleValueDataString` rounds to a power of two, and 4 KiB no longer fits the first chunk, so `max(String)` of 2,100-byte strings still allocates a chunk per row, 10,001 → 10,001; `CoalescingMergeTree` columns gain, `Nullable(String)` of 100 bytes 10,001 → 2), the per-pair ranges of w2/w3, the c2 wording, the second table's header. Not taken (your call): adding the `groupArrayArray` shapes m4/m5 to a `tests/performance` XML so CI guards the largest gain; CI's ASan/MSan jobs are the first run of the sanitizer poisoning.
- **Style:** `check_cpp.sh` prints nothing for the changed files.

</details>
