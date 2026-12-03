# Tags deduplication cache: skip the second hash pass (#28), review of upstream PR 134606

Handoff: https://github.com/JTCunning/ClickHouse/issues/28 · Reviewed: upstream PR 134606 at `644ae9247c04` (draft; merge base `66e72b1188d4`, 2026-11-25) against master `7f5e0f276b41` (2026-12-03). Repro on the master binary `3227166dbce0`. No build.

## What it changes (plain language)

On every remote-write request, the tags cache decides which series are already in the tags table. Today it hashes each series twice more after the id generator has hashed it: once over the id (the cache key) and once over the whole tags row. When the table uses the default id, the id is already a hash of every tag, so the PR takes both cache hashes straight from the id's bits and skips the second SipHash pass. Tables with a custom id, and the metric families cache, keep the full row hash.

## Verdict

The mechanism is right, and the numbers match the handoff's estimate. The PR can't merge as it is: both bot [Blocker] threads from 11-26 are still open, and a plain merge with today's master throws on every `CREATE` of a TimeSeries table. A single change fixes both: decide the mode in the sink, not in the storage (finding 3). It also removes the merge conflict.

## Numbers (from the PR, not re-measured here)

| Workload | Base | PR | Change |
|---|---:|---:|---:|
| Remote-write 1.0, 1M series, warm 1 GiB cache, `async_insert = 1`, merges stopped: server CPU per sample | 8.70 µs | 8.20 µs | −5.7% |
| Same, `async_insert = 0` | 7.80 µs | 7.60 µs | −2.6% |
| Same, `async_insert = 1`, merges running | 13.80 µs | 13.40 µs | −2.9% |
| A/A calibration | 8.70 µs | 8.60 µs | −1.1% |

The handoff estimated 2–3% of server CPU per sample, and the run with merges running (the realistic case) shows 2.9%. `filterOutWrittenRows` per row 569 → 121 ns is the mechanism evidence. I can't emulate a hashing change on the master binary, so there's no A/B of mine.

## Review

1. **A plain merge with master breaks every `CREATE` and `ATTACH`.** `git merge-tree` reports one conflict: the include block of `StorageTimeSeries.cpp` (keep both lines). The auto-merged constructor hunk is the real problem. In the PR it runs after `targets = buildTargets(...)`. Master commit `6de45c4ca762` ("Validate restored and fully attached definitions like `CREATE` in more places") moved `buildTargets` below the settings load, and the hunk now lands above it. `isInnerTable(ViewTarget::Tags)` then finds no targets and throws `LOGICAL_ERROR` "Unexpected target kind", because Tags isn't an optional target. Fix: move the block below `buildTargets`, or delete it (finding 3). After the merge, `TimeSeriesColumnNames.h` is also included twice, because master added the same include. That's harmless: `check_duplicate_includes` in `ci/jobs/check_style.py` is defined but never called.
2. **Blocker 1 is reachable, shown on master.** `bench/tags-dedup-hash/repro.sh`: an `ALTER ... MODIFY COLUMN id ... DEFAULT <constant uuid half>` on the inner tags table is accepted. The next inserts of `{job=api}` and `{job=web}` both get the constant id. The TimeSeries definition still shows the default expression. On master both tags rows reach the tags table, because the row hash differs. On the PR the cache mode comes from the saved definition, so the second row would count as a hit and be dropped.
3. **One fix for both Blockers and finding 1.** In `TimeSeriesSink::initTagsAndSamplesPipelines`, the sink already resolves `id_type` and `id_generator` from the same snapshot it inserts with. Compute `id_identifies_row = TimeSeriesIDGenerator::isDefault(id_type, id_generator)` there. Pass it per call to `filterOutWrittenRows` (and so to `hashRows`), instead of fixing it in the cache constructor.
   - Then drop the constructor capture, `hasDefaultTagsIDGenerator`, the `alter()` predicate and the constructor flag: about −55 lines in `StorageTimeSeries.cpp`/`.h`, and no conflict with master.
   - The two modes can share one cache safely. Their hash formulas differ, so an entry written in one mode is only ever a miss in the other, never a false hit: at worst one extra tags row after an `ALTER`, as on any miss. The `ALTER` race in Blocker 2 goes away, because the flag travels with the insert's own snapshot.
   - Interaction: open draft 126132 (cache prewarm) adds a `hashRows` caller, which would need the same flag.
4. **Tests.** Add the regression Blocker 1 asks for: the `ALTER` of the inner `id` default from finding 2, then the two series. The expected result is two tags rows, which matches master today. With finding 3, the Blocker 2 interleaving can't happen by construction, so a code comment is enough; a stateless test can't schedule that race anyway.
5. **Correctness argument, checked on today's master.** The cache is off for tables that store `min_time`/`max_time` in the tags table (`createOrDropTagsDeduplicationCache`). When it's on, the tags block holds only `id`, `metric_name`, the `tags_to_columns` columns and `tags`. `tags` holds every tag, including `__name__` and the `tags_to_columns` tags (`insertSortedTagsToColumns`), so equal default ids mean equal rows. The derived `(key_hash, row_hash)` maps one-to-one onto the id: `row_hash` is the first component, and the key is the second component XOR-mixed with the first. So a hit means the same id, with the id's own collision risk. That holds for every type `tryGetDefault` accepts.
6. **CI** (read only): 52 pass, 6 fail. The failures are Review Threads (the two Blockers), Mergeable Check, PR, Finish Workflow, and the two stateless jobs `amd_debug, flaky check` and `amd_debug, parallel`. I didn't open the stateless logs.

## Upstream overlap

Nothing else upstream makes this change. Since the PR's base, master changed `TimeSeriesSink.cpp` (122051 histograms, 134529 lazy pipelines, 122158 stale markers) and `StorageTimeSeries.cpp`. The cache and `TimeSeriesIDGenerator` files are unchanged.

## How to reproduce

- Finding 1: `git merge-tree --write-tree origin/master <PR head>`, then read the `StorageTimeSeries` constructor in the result tree.
- Finding 2: `bench/tags-dedup-hash/repro.sh <master clickhouse binary>` (runs `clickhouse local`, about 2 s).
