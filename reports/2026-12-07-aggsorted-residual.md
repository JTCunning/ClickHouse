# What is left in TimeSeries merges after the batch queue: inline min/max and run copying aren't worth it
**Verdict:** not worth implementing. Removing the `min`/`max` aggregation completely would save at most 0.7–1.9% of a samples-table merge and 3.4–6.3% of a time-ranges merge: about 1% of server CPU per ingested sample at the very most, and a hand-written `min`/`max` would keep part of that. Copying runs of rows in bulk has nothing to copy in TimeSeries merges. The leftover cost is spread over key comparisons, the LowCardinality id and, the biggest single item, the always-empty `histograms` column (7–18% of a samples-table merge).
**Task:** 2026-11-25-handoff-aggregatingsortedalgorithm-inli, https://github.com/JTCunning/ClickHouse/issues/36 · **Build:** local base build 9b43b39f3f15 (master 2026-12-06), non-LTO, non-PGO · **Date:** 2026-12-07
**A/B plan:** none needed (the verdict is "no gain", measured as upper bounds on the real merge path; see "No A/B needed" in `ab-plans/README.md`)

## What happens (plain language)
The samples, recent-samples and time-ranges tables of a TimeSeries table are `AggregatingMergeTree`s. When parts merge, rows with the same key (`id, bucket` or `id`) are folded into one: the sample arrays are concatenated, sorted and deduplicated (`timeSeriesGroupArray`), and `min_time`/`max_time` keep the earliest and latest timestamp. The handoff proposed two ways to make the per-row loop cheaper: (1) a hand-written `min`/`max` for fixed-width types instead of the general aggregate-function machinery, (2) copying runs of rows from one part in bulk when they can't meet a row from another part. I measured how much each could save at most, on the base build, by giving the same merge a table where the cost isn't there.

## Numbers
Machine: 16 vCPU, local build, `OPTIMIZE TABLE … FINAL` of 8 parts copied fresh for every run (hardlinks, same parts each time), median of 9 rounds, variant order rotated. The id is the TimeSeries default, `Tuple(UInt64, LowCardinality(UUID))`, with 50 metric names; all samples in one 1 h bucket. No PromQL query reaches this code: it's ingest-side merge work, and merges of the two samples tables make up about half of server CPU per ingested sample (from the 2026-12-06 #31 A/B: −8.4% of their merge CPU gave −4.1% of server CPU).

Shapes: **S** = a first-level merge: 8 parts with disjoint eighths of 400k series, 1 sample per row (each key appears once). **M** = a later merge: 8 parts with all 400k series, 4 samples per row (8 rows per key). **L** = 8 parts with 100k series, 30 samples per row (8 rows per key; the result holds a full hour, 240 samples).

Samples table, exactly as version 12 creates it (V0), against the same table with `min_time`/`max_time` as plain `DateTime64(3)` columns (V1, the upper bound of any faster `min`/`max`), and without the `histograms` column (V2):

| Shape | Query | V0 as created | V1 plain min/max | V2 no histograms |
|---|---|---|---|---|
| S | `OPTIMIZE TABLE samples FINAL` (400k rows → 400k) | 0.350 s | 0.347 s (−0.9%) | 0.289 s (−17.4%) |
| M | `OPTIMIZE TABLE samples FINAL` (3.2M rows → 400k) | 1.675 s | 1.644 s (−1.9%) | 1.373 s (−18.0%) |
| L | `OPTIMIZE TABLE samples FINAL` (800k rows → 100k, 24M samples) | 1.608 s | 1.597 s (−0.7%) | 1.502 s (−6.6%) |

Time-ranges table (`ORDER BY id`, only `min_time`/`max_time`), 1M series:

| Shape | Query | V0 as created | V1 plain min/max |
|---|---|---|---|
| S | `OPTIMIZE TABLE timeranges FINAL` (1M rows → 1M) | 0.295 s | 0.285 s (−3.4%) |
| M | `OPTIMIZE TABLE timeranges FINAL` (8M rows → 1M) | 1.161 s | 1.088 s (−6.3%) |

Spread (min–max over 9 rounds) is in `bench/aggsorted-residual/run2-base-9b43b39f3f15.txt` and `tr-base-9b43b39f3f15.txt`; it's about ±3% around each median.

Run lengths in merge order (how many consecutive rows come from the same part, which is what a bulk copy could take at once): **1.33 rows** in shape S, **1.0** in shape M.

Where the merge time of shape M goes (software CPU sampling of the whole `OPTIMIZE`, leaf functions; the merge itself is about 77% of the process, the rest is `clickhouse local` start-up):

| Cost | Share of the process |
|---|---|
| Sample arrays: concatenate, sort, deduplicate (`timeSeriesGroupArray`) | 4.0% |
| Key comparisons (the tuple id, its LowCardinality UUID, the bucket) | 3.8% |
| The merge loop itself (start/finish a group, add a row) | 2.9% |
| Re-encoding the LowCardinality id into the merged block | 2.2% |
| The per-group "is the block full" byte count over every column | 1.9% |
| The `histograms` aggregate (empty arrays) | 1.0% |
| `min_time`/`max_time` aggregates | 0.5% |
| The merge queue itself (the old heap sift) | 0.03% |
| Compression (ALP, ZSTD) and part writing/reading | the rest |

## Why (cause)
- **Inline `min`/`max`.** The aggregate-function machinery around `min`/`max` (create a state, add through a function pointer, write the result, destroy the state) costs little next to the rest of a merge: even removing the aggregation completely (V1) saves under 2% of a samples merge and 3–6% of a time-ranges merge. A hand-written version would keep the comparison and the write, so it would save less. Weighted by each table's share of ingest (samples and recent-samples merges about half of server CPU, time-ranges merges about 6% by the handoff's own profile), that is 0.6–1.3% of server CPU per sample if the aggregation vanished, realistically half of that, at the edge of an ingest A/B (A/A 0.45% on the #31 run). For that, the generic algorithm would get a type-specific path (the handoff asks to keep it general), upstream PR 117095 already takes the single-row case, and the draft TimeSeries version 13 (upstream PR 136747) drops the time-ranges table, where the share is largest.
- **Run copying.** A row can be copied as is only when nothing else in the merge has its key and the aggregate of one value is the value itself. TimeSeries ids are hashes, so parts that hold different series interleave almost row by row (runs of 1.33), and parts that hold the same series meet on every key (runs of 1). Also, `timeSeriesGroupArray` sorts and deduplicates even a single row's array, so it isn't "the value itself" and the samples tables could never take that shortcut. Upstream PR 117095 already does the single-row shortcut for `min`/`max`/`any`/`sum` and leaves functions like this one on the general path.
- **Heap sift.** Master's batch sorting queue for `AggregatingMergeTree` merges (commit f024f11fec3, already in the base) took this cost down to 0.03%.
- **What's left.** The key comparisons are the subject of handoff #33 (flatten tuple keys, devirtualize comparisons) and the LowCardinality id of #37. The per-group block-size check walks every column of the output block each time a group closes, including the 15 nested columns of `histograms`; it's 1.9%, and there is no exact way to skip it without guessing row sizes. The always-empty `histograms` column is new information: it costs 7–18% of a samples-table merge for float-only data (version 11 tables don't have it), spread over per-granule bookkeeping of its ~17 file streams (granules are 256 rows), the block-size check and the per-row aggregate. Its fix is either a schema default (a table-version change) or a generic cheaper write path for empty nested columns; I filed it as a separate scout item rather than stretching this handoff.

Pointers (base 9b43b39f3f15): `src/Processors/Merges/Algorithms/AggregatingSortedAlgorithm.cpp` (`merge`, `startGroup`, `addRow`, `finishGroup`), `MergedData.cpp` (`hasEnoughRows`, the byte loop), `IMergingAlgorithmWithDelayedChunk.h` (batch queue, `rowsHaveDifferentSortColumns` already skips the comparison for rows of one merged part), `src/AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesGroupArray.h` (`sort`, `deduplicateSorted`).

## Proposed fix
None for this handoff. Effort to reach the residual is better spent on #33 (key comparisons, 3.8%) and #37 (LowCardinality id, 2.2%), and on the `histograms` cost (scout item). Report only.

## Upstream overlap
- Upstream PR 117095 (open): skips the aggregate state for single-row groups of identity functions (`min`, `max`, `any`, `sum`, …) in `AggregatingSortedAlgorithm`. Covers the single-row half of idea 1; not `timeSeriesGroupArray`.
- Upstream PR 123142 (open): skips `AggregatingSortedAlgorithm` on inserts with unique keys. Insert side, not merges.
- Upstream PR 131514 (open, `SummingMergeTree`) and 131552 (open, `ReplacingMergeTree`): bulk copy of unique-key runs. The same idea as 2 for other engines; it pays when one part's keys don't interleave with the others', which TimeSeries hashed ids don't give.
- Upstream PR 138159 (draft, James): reuses the arena of simple aggregate states across groups; same files, a different cost (already measured on #31).
- `git log 9b43b39f3f15..origin/master` (84ad6381047f) on `src/Processors/Merges/Algorithms/`, `SortCursor.h`, `SingleValueData.h`: no new commits.

## How to reproduce
```bash
BIN=/root/nerve-workspace/build/bin/9b43b39f3f15/clickhouse
D=/root/nerve-workspace/tools/clickhouse/data/aggsorted-residual
cd research/bench/aggsorted-residual
python3 lab.py $BIN $D fill && python3 lab.py $BIN $D run 9   # samples table, V0/V1/V2 × S/M/L (needs enable_subcolumn_codecs, set by the script)
python3 tr.py  $BIN $D fill && python3 tr.py  $BIN $D run 9   # time-ranges table, V0/V1 × S/M
```
`samples_ddl.tpl` is the samples inner table's `CREATE` as a version-12 TimeSeries table makes it (`SHOW CREATE` of `.inner_id.samples.*`). The profile: `perf record -e cpu-clock -F 4999 -- $BIN local --path $D -q "OPTIMIZE TABLE <copy of tpl_V0_M> FINAL"`.
