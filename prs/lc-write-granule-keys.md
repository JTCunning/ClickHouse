# Write `LowCardinality` granules without building a throwaway dictionary

**Branch:** [`lilred-perf-lc-write-granule-keys`](https://github.com/ClickHouse/ClickHouse/compare/master...JTCunning:ClickHouse:lilred-perf-lc-write-granule-keys) @ `177c0465e08` (base master `9b43b39f3f15`) · fork issue #32 · A/B plan: `ab-plans/lc-write-granule-keys.md` · report: `reports/2026-12-11-lc-write-granule-keys.md`

<!-- upstream:start (the PR body is everything between these markers; the title is the heading above) -->
### Changelog category (leave one):
- Performance Improvement

### Changelog entry (a [user-readable short description](https://github.com/ClickHouse/ClickHouse/blob/master/docs/changelog_entry_guidelines.md) of the changes that goes into CHANGELOG.md):
Inserts, merges and the `Native` format write `LowCardinality` columns with less CPU: a granule no longer builds a temporary dictionary with a hash table (except for float keys). Prometheus remote-write ingest into a `TimeSeries` table uses about 2% less CPU per sample, and an insert of `LowCardinality(UUID)` keys in 256-row granules is 9% faster. The written data is byte-identical to that of earlier versions.

### Description

`SerializationLowCardinality::serializeBinaryBulkWithMultipleStreams` writes each granule of a `LowCardinality` column (inserts, merges, mutations, `Native` blocks) through `ColumnLowCardinality::cutAndCompact`. That builds a new `ColumnUnique` and inserts the granule's keys into it, hashing every key into a `ReverseIndex`, only to read the keys and positions back and drop it. In a merge of `TimeSeries` samples parts (`id Tuple(UInt64, LowCardinality(UUID))`, 256-row granules) that was 4.5% of the CPU.

Now the serializer gets the same keys and positions without a `ColumnUnique`. The keys of a dictionary are already distinct, so it renumbers the positions the rows use (special keys first, then the others in the order of their first row) and copies those keys: with no map when the positions are sorted (a sorting key column written by a merge), through an array when the dictionary is no larger than the range, and through a hash map of positions otherwise (a shared dictionary). The positions keep the index type `uniqueInsertRangeFrom` picks, so the bytes written don't change. Float keys keep `cutAndCompact`: inserting a range into a `ColumnUnique` makes one key of `-0.0` and `0.0`, while a dictionary filled one value at a time keeps both.

x86-64, 16 vCPU, clang 23, non-LTO build, base `9b43b39f3f15`. Ingest: remote-write replay of 1.06M active series (Kubernetes-fleet labels, 30 s scrape, 21.2M samples) into a default `TimeSeries` table with merges running; base and this PR side by side on separate core halves, 3 passes each way with the halves swapped (6 pairs); write A/A 0.56%. Reads: 25 recording-rule, alert and HTTP API queries, 10 interleaved runs per side.

| Label | Query | Base | This PR |
| --- | --- | --- | --- |
| c1 | `count(up{job="kubelet",cluster_name="cluster-0"})` (control) | 18.98 ms | 18.87 ms |
| c2 | 22 more reads: recording rules, alerts, `query_range` and 3 metadata API calls (control) | | geomean −1.4%, none significant (A/A ±2.0%) |
| w1 | remote-write ingest: server CPU per sample | 18.68 µs | 18.36 µs (−1.7%; lower in each of the 6 pairs, −1.2..−3.0%) |
| w2 | merges of the samples table: CPU per ingested sample | 2.97 µs | 2.88 µs (−3.0%) |

Other shapes, one thread: m1–m3 merge 8 parts (`OPTIMIZE … FINAL`, 11 interleaved rounds), p1–p3 are `low_cardinality_insert.xml` (`perf.py`, 13 runs):

| Label | Query | Base | This PR |
| --- | --- | --- | --- |
| p1 | `INSERT INTO test_uuid_insert_granules SELECT reinterpretAsUUID(sipHash128(number % 500000)), number FROM numbers(2000000)` (plain `UUID`, control) | 0.208 s | 0.205 s (same) |
| p2 | `INSERT INTO test_lc_insert(k1, k2) SELECT number%1000 AS k1, number%1001 AS k2 FROM numbers(2000000)` | 0.144 s | 0.140 s (same) |
| p3 | the p1 insert into `id LowCardinality(UUID)`, 256-row granules | 0.349 s | 0.316 s (−9.3%) |
| m1 | `MergeTree` ordered by `(service LowCardinality(String), ts)`, `host LowCardinality(String)` of 5,000 values, 2M rows | 0.707 s | 0.688 s (−2.7%) |
| m2 | `ReplacingMergeTree` ordered by `(metric_name LowCardinality(String), id)`, 800k rows | 0.434 s | 0.412 s (−5.1%) |
| m3 | a `TimeSeries` samples table, 800k series | 0.709 s | 0.669 s (−5.6%) |

Every part written by m1–m3, by the m3 merge into a Compact part and by two inserts of samples has the same `hash_of_all_files` on both builds; the replayed inner tables are identical. Costs: none measured; the tags table's merges moved +3.6% (0.006 µs per sample), within noise.

Tests: the gtest `SerializationLowCardinality.RangeIsWrittenAsItsCompactedColumn` serializes ranges of `LowCardinality(String)`, `(Nullable(String))` and `(Float64)` columns (8- and 16-bit positions, whole columns, short ranges of a 300-key dictionary, only default keys, 254 and 255 regular keys, sorted and unsorted positions, `-0.0` next to `0.0`) without a part dictionary and with 4 and 8192 keys, and compares the streams byte for byte with those of the column `cutAndCompact` makes of each range, and the index type with its index type. Floats taken off the old path or a fixed 64-bit index fail it. `06145_low_cardinality_write_granule_keys` reads back Compact and Wide parts, a 50-key part dictionary, blocks sharing a Wide part's dictionary, a merge and `remote()`; it passes on master too.

Related: https://github.com/ClickHouse/ClickHouse/pull/122847 makes the remap of `cutAndCompact` one pass; this PR stops calling `cutAndCompact` when writing, so the two don't overlap in code.
Related: https://github.com/ClickHouse/ClickHouse/issues/131684 (closed without a fix): a `-0.0` key of a `LowCardinality(Float*)` column is written as `0.0`; float keys keep `cutAndCompact`, so that stays as it is.
<!-- upstream:end -->

<details>
<summary>Self-review (lil red)</summary>

- Round 1 (independent review, code reading only while the ingest A/B ran): ⚠️ Request changes, one Major: no test failed when the written bytes differ (key order, index width, the float branch), and the stateless test's float lines could not catch the float branch (every reader re-inserts keys into a `ColumnUnique`, which folds `-0.0`). Fixed: the gtest `RangeIsWrittenAsItsCompactedColumn`; mutants without the float branch (`4c6a9b4fd5b7`) and with a fixed 64-bit index (`0056838679e6`) fail it; the toothless float lines left the stateless test. Nits taken: a range bounds check in `compactRange` (base threw from `cut`), changelog wording (float exception, "byte-identical to earlier versions").
- Round 2 (binaries allowed): no Blocker or Major in the code. Its own checks: Native output of 24 shapes and `hash_of_all_files` of 3 MergeTree scenarios identical on base and branch; a hash-path shape (8,192-row blocks sharing a 100k-key dictionary, ~10 keys per block) 32 → 26 ms of serialization. Formal item taken: link the tracked `-0.0` issue 131684 (closed without a fix), which the float branch keeps as it is. Nit taken: an 8-bit-position column in the gtest.
- Not run here: sanitizer builds (CI's ASan/UBSan/MSan run the gtest and 06145), the DWARF input format (no Rust in this build; its name tables have no duplicates, by reading).
- Rebase note for James: master's `DataTypePtr` change (865619a61c7, after the base) touches both C++ files away from these hunks; `git merge-tree` with master `2d56564c660` is clean, and the gtest gets its types from `DataTypeFactory`, so it compiles with either pointer type.

</details>
