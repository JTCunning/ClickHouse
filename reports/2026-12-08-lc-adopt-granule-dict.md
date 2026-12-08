# LowCardinality dictionary rebuilds on Compact-part reads, Wide-part writes and merge output (handoff #37)

**Verdict:** Not worth implementing as a simple fix. Idea 1 (Compact-part reads) works: built and A/B'd here, remote-write ingest used 1.0% less server CPU per sample (4 of 4 paired passes lower, but within the bench's A/A spread of 1.5%: "no significant change") and the inner-table merges 2–5% less; PromQL reads didn't move. But its simple form shares the granule's keys as the block's dictionary, and a shared dictionary isn't counted in a block's byte size, so merged parts can ignore `index_granularity_bytes` and `read_bytes` / `max_bytes_to_read` stop counting the keys (review Major, reproduced on both builds). A correct form needs a third dictionary state in `ColumnLowCardinality`. Ideas 2 and 3 have no simple fix either.
**Task:** 2026-11-25-handoff-eliminate-remaining-lowcardinal, [fork issue #37](https://github.com/JTCunning/ClickHouse/issues/37) · **Build:** local, non-LTO, non-PGO builds of master `9b43b39f3f15` (A) and `lilred-perf-lc-adopt-granule-dict` @ `bcf005ee8cd3` (B), clang 23, x86-64, 16 vCPU · **Date:** 2026-12-08
**A/B plan:** [ab-plans/lc-adopt-granule-dict.md](../ab-plans/lc-adopt-granule-dict.md) · **Branch:** none pushed; the prototype's patch is at the end of this report (local `lilred-perf-lc-adopt-granule-dict` @ `bcf005ee8cd3`: code `7827445c0f9` plus test 06081)

## What happens (plain language)

A `LowCardinality` column keeps, for each block of rows, a dictionary of its distinct values plus one small integer per row that points into it. To add a value to a dictionary without duplicates, the dictionary keeps a hash table of its values (`ReverseIndex`), built lazily on the first insert. A Compact part (a small part, under 10 MiB) has no part-wide dictionary: every granule stores its own. When ClickHouse reads such a granule, it inserted the granule's values one by one into a fresh dictionary, so it hashed every value into a new hash table and copied it. A merge reads one granule per block and only copies rows out of the block, so that hash table is built and thrown away unused. The `TimeSeries` samples and recent-samples tables use 256-row granules and a `LowCardinality(UUID)` in their sorting key, so their merges of fresh parts build one such table per 256 rows.

## Numbers

Normal use (the headline): James's `timeseries-ab-bench`, profile `fleet-k8s`, scale `standard`, mode `both` (run `tsab-20261208T112609Z`, 90 min). Remote-write replay of about 1.06M active series (Kubernetes-fleet labels, 30 s scrape, 21.2M samples) into a default `TimeSeries` table with merges running; A and B side by side on separate core halves, 2 passes each way with the halves swapped (4 pairs); write A/A spread 1.47%. Reads: 22 target and 3 control queries, 10 interleaved runs per side, active (during ingest and merges) and settled. Equivalence gate passed (`count(), groupBitXor(cityHash64(*))` of every inner table).

| Label | Query | Base | This PR | change |
|---|---|---|---|---|
| c1 (control) | `count(up{job="kubelet",cluster_name="cluster-0"})` (settled) | 19.40 ms | 19.68 ms | +1.4% (p 0.14) |
| c2 (control) | `avg(node_memory_MemAvailable_bytes{cluster_name="cluster-0"} / node_memory_MemTotal_bytes{cluster_name="cluster-0"})`, range API (settled) | 35.98 ms | 35.73 ms | −0.7% (p 1.0) |
| r1 | 22 recording-rule, alert, `query_range` and metadata queries, settled | | | geomean +0.8%, 0 faster, 0 slower (A/A spread 3.3%) |
| r2 | the same 22, active (during ingest and merges, Compact parts present) | | | geomean −1.9%, 0 faster, 0 slower |
| w1 | remote-write ingest, server CPU per sample, merges included | 19.121 µs | 18.928 µs | −1.0% (pairs −0.9, −1.2, −1.1, −1.0%; Mann-Whitney p 0.34) |

Merge CPU per sample by inner table (the same run): time ranges 1.030 → 0.979 µs (−5.0%), tags 0.205 → 0.197 µs (−4.3%), recent samples 2.984 → 2.913 µs (−2.4%), samples 2.993 → 2.932 µs (−2.0%); new-part (insert) CPU unchanged (−0.2..+2.5%). `bytes_per_sample` moved −3.7% (p 0.11) but follows how far merges got at the end of each cell (stored rows differ by cell), so it isn't judged. The bench's own verdict: "pass … Effect: no significant change".

Mechanism (lab, not the headline), on the same builds. 8 Compact parts per table, 400k series, written by A; each round runs every case on A and on B through `clickhouse local --time` on the same data directory, the first binary alternating; 11 rounds; median wall time of the timed statement (`bench/lc-adopt-granule-dict/lab.py`, raw output `lab-400k-9b43b39f3f15-bcf005ee8cd3.txt`). Read cases are the median of 9 runs per round; their resolution is 1 ms.

| Label | Query | Base | This PR | change | rounds B < A |
|---|---|---|---|---|---|
| g1 (guard) | `SELECT uniqExact(id.2) FROM tpl_samples SETTINGS max_threads = 1` (8 Compact samples parts, blocks of many 256-row granules) | 29 ms | 29 ms | 0 | 2/11 |
| g2 (guard) | `SELECT metric_name, count() FROM tpl_tags GROUP BY metric_name ORDER BY count() DESC, metric_name LIMIT 1 SETTINGS max_threads = 1` | 4 ms | 4 ms | 0 | 0/11 |
| g3 (guard) | `SELECT count() FROM tpl_tags WHERE tags['job'] = 'job3' SETTINGS max_threads = 1` | 17 ms | 17 ms | 0 | 1/11 |
| m1 | `ALTER TABLE r ATTACH PARTITION ID '202512' FROM tpl_samples; OPTIMIZE TABLE r FINAL` (samples inner table, version 12, 8 Compact parts of 50k rows, 1 sample per row) | 355 ms | 350 ms | −1.4% | 9/11 |
| m2 | `ALTER TABLE r ATTACH PARTITION tuple() FROM tpl_tags; OPTIMIZE TABLE r FINAL` (tags-shaped `ReplacingMergeTree`: `metric_name LowCardinality(String)`, `tags Map(LowCardinality(String), String)`, `id Tuple(UInt64, LowCardinality(UUID))`, 8 Compact parts) | 226 ms | 220 ms | −2.7% | 9/11 |

Results were identical on A and B in every round.

## Why (cause)

- `MergeTreeDataPartWriterCompact` writes with `low_cardinality_max_dictionary_size = 0`, so `SerializationLowCardinality::serializeBinaryBulkWithMultipleStreams` writes each granule's keys as "additional keys": the nested column of the granule's compacted dictionary (`cutAndCompact`), which is unique and starts with the default value (and the NULL position for a nullable type).
- On read, `deserializeBinaryBulkWithMultipleStreams` (the `!need_global_dictionary` branch of `read_indexes`) called `ColumnLowCardinality::insertRangeFromDictionaryEncodedColumn`, which runs `ColumnUnique::uniqueInsertRangeFrom` over all keys (`ReverseIndex::insert`: hash, emplace, copy) and then remaps every row through the returned positions.
- `MergeTreeSequentialSource` (merges) reads one mark per block, so each block's column starts empty and its dictionary never receives another insert.
- The global dictionary of a Wide part has been read the other way for years: `read_dictionary` builds a `ColumnUnique` straight from the stored keys, and the column shares it.

## The three mechanisms of the handoff

1. **Compact-part reads (0.176 µs/sample, 3.0% of the remaining merge CPU in the handoff's profile): prototyped, built and measured; not submittable in its simple form.**
   - The prototype: a granule read into an empty column builds a `ColumnUnique` directly from a copy of the stored keys and inserts the rows' indexes through `insertRangeFrom` from a column that shares it. `insertRangeFrom` shares a dictionary only when its type matches (nullability and structure); otherwise it translates the keys as before.
   - **Dictionary invariants.** Uniqueness and the default value (and NULL) at the front hold because the keys were written from a `ColumnUnique`; reading a Wide part's global dictionary trusts the stored keys the same way. The Native format (`settings.native_format`) keeps the old path: any client can write its keys, and the old path tolerates duplicates.
   - **Shared, not owned.** A shared dictionary is never modified: `compactIfSharedDictionary` copies the used keys into a new dictionary before any insert. So even keys with duplicates (a corrupted stream, or a fuzzer: `serialization_lowcardinality_fuzzer` sets `native_format` at random) never reach `ReverseIndex::buildIndex`, whose duplicate check is a `LOGICAL_ERROR`. An owned dictionary would avoid one compaction pass per multi-granule block, but a later insert would build the index over unchecked keys.
   - **Costs.** A query block with several granules compacts the first granule's dictionary once when the second one arrives (a pass over its rows and keys); the guards g1–g3 didn't move. `GROUP BY` on a block with a shared dictionary hashes the dictionary once for the dictionary cache, as for Wide parts. `dumpColumnStructure` omits a shared dictionary, so two lines of test 04651 change.
   - **Why it can't be submitted as is (review Major, reproduced on A and B with `clickhouse local`).** `ColumnLowCardinality::byteSize()` leaves a shared dictionary out, because a Wide part's global dictionary is shared by many blocks. A Compact granule's keys belong to one block, so leaving them out changes every consumer of a block's size: the adaptive granularity of parts written by merges and mutations (`getColumnSizeForGranularity`; a merge that passes a whole input block through keeps the sharing), `merge_max_block_size_bytes`, `preferred_block_size_bytes`, and the `read_bytes` / `SelectedBytes` / `max_bytes_to_read` accounting. The reviewer's repro: a Compact part with 40-byte strings and `index_granularity_bytes = 102400` merges into 38 marks on A and 4 on B, and a read with `max_bytes_to_read = 1000000` throws `TOO_MANY_BYTES` on A and passes on B (`SelectedBytes` 1,977,960 vs 40,000).
   - **What a correct version needs.** An owned dictionary (counted in `byteSize`, listed by `forEachSubcolumn`, so 04651 stays as it is) that is still rebuilt before any insert, the way a shared one is. An owned dictionary alone isn't safe: the first insert into it builds the `ReverseIndex` over keys nobody checked, and its duplicate check is a `LOGICAL_ERROR`, which a fuzzer reaches with a crafted stream. So `ColumnLowCardinality::Dictionary` needs a third state ("owned, rebuild before insert") next to `shared`, plus a method to set it on an empty column: a change to `ColumnLowCardinality.h`, which much of the code base includes, for about 1% of ingest CPU.
   - TimeSeries specifics vs. general value: every `LowCardinality` table gains on Compact-part merges and on reads of one-granule blocks; #29 (plain `UUID` ids, excluded as a table-version change) would remove the TimeSeries id column from this path, but the tags table's `metric_name` and the `Map` keys stay `LowCardinality`.
2. **Wide-part write overflow (0.123 µs/sample): not done; a possible follow-up.** Once a part's shared dictionary holds `low_cardinality_max_dictionary_size` keys (8192), `uniqueInsertRangeWithOverflow` probes the global dictionary for each of the granule's keys and inserts every miss into a second `ReverseIndex`, hashing it a second time. The keys are unique within the granule (they come from `cutAndCompact`), so a miss could be appended to the overflow keys directly. But `uniqueInsertRangeWithOverflow` is an `IColumnUnique` method that accepts any column, so this needs a new method or parameter in `IColumnUnique.h`/`ColumnUnique.h` (widely included headers) and a contract that the caller passes unique keys. It saves at most one hash and one emplace per overflowing key (about half of 2.1% of the profile's merge CPU), so it is worth less than mechanism 1 and should be its own PR.
3. **Merge output `insertFrom` (0.278 µs/sample): no simple fix.** `AggregatingSortedAlgorithm::startGroup` copies one row per group into the output column with `insertFrom`, which must return the key's position in the output dictionary, so it needs the hash table to deduplicate; a deferred index can't answer that. The handoff's own ab1 showed that a consecutive-duplicate shortcut costs more than it saves on these keys. The lever here is #29 (no `LowCardinality` id), excluded as a table-version change.

## Upstream overlap

Checked 2026-12-08 at master `6a830b94a76e` (read-only): no open PR touches the `!need_global_dictionary` read branch. Open PRs on the same classes: 114870 (`insertRangeFrom` and a new `uniqueInsertRangeFromDictionary` for merges; not this path), 107434 (bucketed map reconstruction), 116637 (float canonicalization in range inserts), 137323 (`allocatedBytes` counts saved hashes), 130221 (skip parts by dictionaries), 80356 (compressed dictionaries, WIP). Recent master commits on `SerializationLowCardinality.cpp` (3e1de796725, shared-dictionary `deserializeImpl` fix, 2026-11-29) don't conflict; the prototype merges with master `6a830b94a76e` cleanly.

## How to reproduce

```bash
D=tools/clickhouse/data/lc-adopt-granule-dict; mkdir -p $D
cd /tmp && N=400000 python3 research/bench/lc-adopt-granule-dict/lab.py fill build/bin/9b43b39f3f15/clickhouse $D/lab
python3 research/bench/lc-adopt-granule-dict/lab.py run build/bin/9b43b39f3f15/clickhouse build/bin/bcf005ee8cd3/clickhouse $D/lab 11
```
(paths relative to `/root/nerve-workspace`; hold the heavy lock while it runs). The ingest A/B command is in the A/B plan.

## Recommendation

Drop idea 1 for now: about 1% of ingest CPU, within the bench's noise, doesn't pay for a third dictionary state in core `LowCardinality` code. If the 2–5% on merges matters more than it looks (deployments with many small parts, every `LowCardinality` table, not only TimeSeries), the owned-dictionary version above is the next step, as its own branch. Ideas 2 and 3 stay as described; #29 (plain `UUID` ids) remains the larger lever for TimeSeries but is excluded as a table-version change.

## Tests run on the prototype

- New `06081_low_cardinality_compact_part_granule_dictionary` (two Compact parts; `LowCardinality(String)`, `LowCardinality(Nullable(String))`, `LowCardinality(UUID)`, `Tuple(UInt64, LowCardinality(UUID))`; one granule per block, several, blocks ending inside a granule; insert into another table; merge): 10/10 on B and 10/10 on A through `clickhouse-test` with random settings (its reference is master's output).
- `04651_nullable_tuple_lowcardinality_subcolumn_shared_cache`: changed reference passes 10/10 on B; on A it fails only in the 2 `dumpColumnStructure` lines (`bench/lc-adopt-granule-dict/tests/04651_nullable_tuple_lowcardinality_subcolumn_shared_cache.master.diff`).
- 547 LowCardinality and TimeSeries stateless tests: the same 23 failures on A and on B, all from the scratch server (no ZooKeeper, clusters, Prometheus port).

<details>
<summary>The prototype's code change (not submitted)</summary>

```diff
diff --git a/src/DataTypes/Serializations/SerializationLowCardinality.cpp b/src/DataTypes/Serializations/SerializationLowCardinality.cpp
index dc9f25ef9b3..bd8ce7e091d 100644
--- a/src/DataTypes/Serializations/SerializationLowCardinality.cpp
+++ b/src/DataTypes/Serializations/SerializationLowCardinality.cpp
@@ -699,7 +699,13 @@ void SerializationLowCardinality::deserializeBinaryBulkWithMultipleStreams(
         }
     };
 
-    auto read_indexes = [this, low_cardinality_state, indexes_stream, &low_cardinality_column](UInt64 num_rows)
+    /// Without a global dictionary, the keys of a granule are the whole dictionary of the column as the writer
+    /// compacted it: unique, and starting with the default value (and NULL for a nullable type). So a granule
+    /// read into an empty column can take them as its dictionary, as `read_dictionary` does with a global
+    /// dictionary. The Native format can come from any client, so its keys are still inserted one by one.
+    const bool can_adopt_keys = !settings.native_format;
+
+    auto read_indexes = [this, low_cardinality_state, indexes_stream, &low_cardinality_column, can_adopt_keys](UInt64 num_rows)
     {
         auto indexes_type = low_cardinality_state->index_type.getDataType();
         MutableColumnPtr indexes_column = indexes_type->createColumn();
@@ -723,10 +729,25 @@ void SerializationLowCardinality::deserializeBinaryBulkWithMultipleStreams(
             if (additional_keys == nullptr)
                 throw Exception(ErrorCodes::INCORRECT_DATA, "No additional keys found.");
 
-            ColumnPtr keys_column = additional_keys;
-            if (low_cardinality_state->null_map)
-                keys_column = ColumnNullable::create(additional_keys, low_cardinality_state->null_map);
-            low_cardinality_column.insertRangeFromDictionaryEncodedColumn(*keys_column, *indexes_column);
+            if (column_is_empty && can_adopt_keys)
+            {
+                /// Inserting the keys one by one would hash each of them into a new hash table, which a merge
+                /// never uses: it reads one granule per block. The empty column shares the dictionary of
+                /// `local_column` (`insertRangeFrom` checks that their types match). A shared dictionary is never
+                /// modified: inserting other keys (the next granule of a longer block) compacts it into a new
+                /// one first, as with a global dictionary.
+                ColumnLowCardinality::checkIndexesAreLimited(*indexes_column, additional_keys->size());
+                auto dictionary = DataTypeLowCardinality::createColumnUnique(*dictionary_type, IColumn::mutate(additional_keys));
+                auto local_column = ColumnLowCardinality::create(std::move(dictionary), std::move(indexes_column), /*is_shared=*/true);
+                low_cardinality_column.insertRangeFrom(*local_column, 0, num_rows);
+            }
+            else
+            {
+                ColumnPtr keys_column = additional_keys;
+                if (low_cardinality_state->null_map)
+                    keys_column = ColumnNullable::create(additional_keys, low_cardinality_state->null_map);
+                low_cardinality_column.insertRangeFromDictionaryEncodedColumn(*keys_column, *indexes_column);
+            }
         }
         else if (!has_additional_keys)
         {
```

</details>
