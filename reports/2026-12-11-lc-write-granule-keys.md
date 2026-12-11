# Writing LowCardinality granules without a throwaway dictionary (handoff #32)

**Verdict:** Worth submitting: ready-to-submit pending James. Remote-write ingest used 1.7% less server CPU per sample (18.68 → 18.36 µs; lower in each of the 6 core-swapped pairs, −1.2..−3.0%, write A/A spread 0.56%; the bench's unpaired test says p 0.39, "no significant change"), the samples-table merges 3.0% less, PromQL reads unchanged, and every part written is byte-identical to master's. A `LowCardinality(UUID)` insert in 256-row granules is 9.3% faster (`perf.py`), merges of other `LowCardinality` shapes 2.7–5.6% faster.
**Task:** 2026-11-25-handoff-skip-throwaway-cutandcompact-in, [fork issue #32](https://github.com/JTCunning/ClickHouse/issues/32) · **Build:** local, non-LTO, non-PGO builds of master `9b43b39f3f15` (A) and `lilred-perf-lc-write-granule-keys` @ `177c0465e08` (the head; the tests and the perf XML ran on `db563e62364e`, the same server code, and the head adds one gtest column; the ingest A/B ran on `2ab467827549`, the same algorithm before a range check and comment fixes, and the lab on the code commit `6f7d35309c99`), clang 23, x86-64, 16 vCPU · **Date:** 2026-12-11
**A/B plan:** [ab-plans/lc-write-granule-keys.md](../ab-plans/lc-write-granule-keys.md) · **Branch:** [`lilred-perf-lc-write-granule-keys`](https://github.com/ClickHouse/ClickHouse/compare/master...JTCunning:ClickHouse:lilred-perf-lc-write-granule-keys) · **PR text:** [prs/lc-write-granule-keys.md](../prs/lc-write-granule-keys.md)

## What happens (plain language)

A `LowCardinality` column stores, per block, a dictionary of distinct values and one small number per row pointing into it. When ClickHouse writes such a column to a part (an insert, a merge, a mutation) or sends it in the `Native` format, it writes each granule as "the keys this granule uses, and each row's position among them". To get that list, it built a brand-new dictionary object for every granule and inserted the granule's keys into it, which hashes every key into a hash table, then read the keys and positions back out and threw the dictionary away. The keys of the block's dictionary are already distinct, so the list can be made by renumbering the positions the rows use; nothing needs hashing. The `TimeSeries` samples and recent-samples tables pay this once per 256-row granule on their `LowCardinality(UUID)` series id, in every insert and every merge, and the tags table on its metric name and label names.

## Numbers

Normal use (the headline): James's `timeseries-ab-bench`, profile `fleet-k8s`, scale `standard`, mode `both` (run `tsab-20261211T113159Z`, 116 min). Remote-write replay of about 1.06M active series (Kubernetes-fleet labels, 30 s scrape, 21.2M samples) into a default `TimeSeries` table with merges running; A and B side by side on separate core halves, 3 passes each way with the halves swapped (6 pairs, `--cells-per-pass 3`); write A/A spread 0.56%. Reads: 22 target and 3 control queries, 10 interleaved runs per side, active (during ingest and merges) and settled. Equivalence gate passed (`count(), groupBitXor(cityHash64(*))` of every inner table).

| Label | Query | Base | This PR | change |
|---|---|---|---|---|
| c1 (control) | `count(up{job="kubelet",cluster_name="cluster-0"})` (settled) | 18.98 ms | 18.87 ms | −0.6% (p 0.40) |
| c2 (control) | `avg(node_memory_MemAvailable_bytes{cluster_name="cluster-0"} / node_memory_MemTotal_bytes{cluster_name="cluster-0"})`, range API (settled) | 34.76 ms | 34.65 ms | −0.3% (p 0.80) |
| r1 | 22 recording-rule, alert, `query_range` and metadata queries, settled | | | geomean −1.4%, 0 faster, 0 slower (A/A spread 2.0%) |
| r2 | the same 22, active (during ingest and merges) | | | geomean −1.0%, 0 faster, 0 slower |
| w1 | remote-write ingest, server CPU per sample, merges included | 18.684 µs | 18.363 µs | −1.7% (pairs −1.6, −2.9, −3.0, −1.2, −1.8, −2.0%; Mann-Whitney p 0.39) |

Two of the six pairs ran with both arms about 16% slower (21.5 vs 18.5 µs: a busy neighbour on the VM), which is why the bench's unpaired test can't separate the arms; within each pair B was lower every time.

CPU per sample by inner table (the same run): new parts of time ranges 0.326 → 0.286 µs (−12.3%), recent samples 1.242 → 1.196 (−3.7%), samples 1.218 → 1.175 (−3.6%); merges of time ranges 1.012 → 0.959 (−5.2%), samples 2.965 → 2.876 (−3.0%), recent samples 2.952 → 2.871 (−2.7%); tags new parts 0.097 → 0.100 (+3.0%) and merges 0.179 → 0.185 (+3.6%), the smallest components (0.003 and 0.006 µs), inside the noise of unpaired medians (the lab's tags-shaped merge, m3 below, was 5.1% faster in 9 of 11 rounds). `bytes_per_sample` +0.01%.

`tests/performance/low_cardinality_insert.xml` (`perf_ab.sh`, `perf.py`, 13 interleaved runs, B = `db563e62364e`):

| Label | Query | Base | This PR | change |
|---|---|---|---|---|
| p1 (control) | `INSERT INTO test_uuid_insert_granules SELECT reinterpretAsUUID(sipHash128(number % 500000)), number FROM numbers(2000000)` (plain `UUID`) | 0.208 s | 0.205 s | −1.3% (same, p 0.27) |
| p2 | `INSERT INTO test_lc_insert(k1, k2) SELECT number%1000 AS k1, number%1001 AS k2 FROM numbers(2000000)` (existing query) | 0.144 s | 0.140 s | −2.8% (same, p 0.07) |
| p3 | `INSERT INTO test_lc_insert_granules SELECT reinterpretAsUUID(sipHash128(number % 500000)), number FROM numbers(2000000)` (`id LowCardinality(UUID)`, 256-row granules) | 0.349 s | 0.316 s | −9.3% (faster, p 7e-5) |

Mechanism (lab, not the headline), on the same builds: 8 Compact parts per table (800k series for the TimeSeries shapes, 2M rows for the log table), written by A; each round runs every case on A and on B through `clickhouse local --time` on the same data directory, the first binary alternating; 11 rounds; median wall time of the timed statement (`bench/lc-write-granule-keys/lab.py`, raw output `lab-800k-9b43b39f3f15-6f7d35309c99.txt`; `6f7d35309c99` is the code commit, the same binary code as B).

| Label | Query | Base | This PR | change | rounds B < A |
|---|---|---|---|---|---|
| m1 | `ALTER TABLE r ATTACH PARTITION ID '202512' FROM tpl_samples; OPTIMIZE TABLE r FINAL` (samples inner table, version 12, merged part Wide) | 0.709 s | 0.669 s | −5.6% | 9/11 |
| m2 | m1 with `min_bytes_for_wide_part = 1000000000` (merged part Compact) | 1.157 s | 1.105 s | −4.5% | 10/11 |
| m3 | the same for a tags-shaped `ReplacingMergeTree` ordered by `(metric_name, id)` | 0.434 s | 0.412 s | −5.1% | 9/11 |
| m4 | the same for a log table ordered by `(service LowCardinality(String), ts)`, `host LowCardinality(String)` 5,000 values, `level LowCardinality(Nullable(String))` | 0.707 s | 0.688 s | −2.7% | 10/11 |
| i1 | `INSERT INTO i_samples … FROM numbers(800000)` (one Wide part) | 1.157 s | 1.108 s | −4.2% | 8/11 |
| i2 | `INSERT` of 200k series, `max_insert_block_size = 4096` (about 50 Compact parts) | 0.273 s | 0.261 s | −4.4% | 8/11 |

Every part written in every round has the same `hash_of_all_files` on A and B (byte-identical parts).

Profile of m1 (DWARF call graphs, 1999 Hz, `perf record` of one `clickhouse local` run): `SerializationLowCardinality::serializeBinaryBulkWithMultipleStreams` took 6.87% of the process's CPU on A, 4.05% on B. On A, `cutAndCompact` was 4.54% (its `ColumnUnique::uniqueInsertRangeFrom`, the throwaway hash table, 4.04%); the rest is the part's own dictionary (`uniqueInsertRangeWithOverflow`, 2.05% → 1.75%), which stays.

## Why (cause)

- `SerializationLowCardinality::serializeBinaryBulkWithMultipleStreams` called `ColumnLowCardinality::cutAndCompact(offset, limit)` for every granule. `cutAndCompact` cuts the positions, remaps them with `mapUniqueIndex`, gathers the used keys, and inserts them into `unique.cloneEmpty()` with `uniqueInsertRangeFrom`: a `ReverseIndex` insert (hash, emplace, copy) per key. The serializer only reads the new dictionary's keys and the remapped positions.
- Wide parts then insert the keys into the part's dictionary (`uniqueInsertRangeWithOverflow`), a second hash per key that is needed. Compact parts and `Native` blocks (`low_cardinality_max_dictionary_size = 0`) write the keys as the granule's "additional keys".

## The change

- A helper in `SerializationLowCardinality.cpp` produces `cutAndCompact`'s keys and positions directly: the special keys (NULL, default) stay at their positions, the other used positions get new numbers in the order of their first row, the keys are one `IColumn::index` gather, and the positions get the narrowest index type whose maximum is at least the key count, which is the type `uniqueInsertRangeFrom` returns. So the bytes written don't change (checked on every lab case).
- Three ways to number, by shape: positions sorted (a sorting key column written by a merge, like the samples table's id): a position not in the previous row is new, no map; dictionary no larger than the range: an array; otherwise (a shared dictionary much larger than the granule, like an insert block's) a hash map of positions, sized to the range.
- Float keys (`Float32`, `Float64`, `BFloat16`, also `Nullable`) keep `cutAndCompact`: `ColumnUnique` makes one key of `-0.0` and `0.0` (and of all NaNs) when it inserts, and a dictionary built from text holds them apart, so the new path would write `-0` where master writes `0` (the test shows it).
- The first version used a hash map for every granule: the log-table merge (5,000 hosts in 8,192-row granules) came out +1.6% (2 of 11 rounds lower). The array path for dictionaries no larger than the range fixed it (−2.7%, 10 of 11).

## Handoff ideas and what this covers

1. "`mapUniqueIndexImplRef` in one pass": open upstream PR 122847 (2026-09-29, `NIKTONIKTO717`) does exactly that; left to it. The write path no longer calls `mapUniqueIndex` after this change.
2. "A monotonic fast path in `getMinimalDictionaryEncodedColumn`": done in the new helper instead (the sorted case), since the write path no longer goes through either `cutAndCompact` or `getMinimalDictionaryEncodedColumn`.
3. "Use `getMinimalDictionaryEncodedColumn` when `low_cardinality_max_dictionary_size != 0 || !nullable`": not done that way. Its keys lack the leading default (and NULL) key, so Compact parts and `Native` blocks would be written with different bytes, and its positions don't keep the index type. The helper keeps the exact layout for every path, Compact and nullable included.

## Upstream overlap

Checked 2026-12-11 at master `2d56564c660` (read-only): no master commit after the base touches `SerializationLowCardinality.cpp` or `ColumnLowCardinality.cpp`/`.h`; no open PR changes how the serializer compacts a granule. Nearby open PRs: 122847 (one-pass `mapUniqueIndexImplRef`, idea 1), 114870 (`insertRangeFrom` / merge-side dictionary sharing), 130221 (part dictionaries as a skip index; adds a marker in the same serializer function, so a textual rebase conflict is possible if it merges first), 115925, 116637, 134030 (other LowCardinality paths).

## How to reproduce

```bash
D=tools/clickhouse/data/lc-cut-compact; mkdir -p $D
cd /tmp && python3 /root/nerve-workspace/research/bench/lc-write-granule-keys/lab.py fill build/bin/9b43b39f3f15/clickhouse $D/lab2
python3 /root/nerve-workspace/research/bench/lc-write-granule-keys/lab.py run build/bin/9b43b39f3f15/clickhouse build/bin/2ab467827549/clickhouse $D/lab2 11
```
(paths relative to `/root/nerve-workspace`; hold the heavy lock while it runs). The ingest A/B command is in the A/B plan.

## Tests run

- `06145_low_cardinality_write_granule_keys` (kind A, same as master): 10 of 10 on B (`db563e62364e`) and 10 of 10 on A, through `branch_tests.sh` (real `clickhouse-test`, random settings, 3 parallel copies).
- gtest `SerializationLowCardinality.*` (3 tests, the new `RangeIsWrittenAsItsCompactedColumn` among them) passes on B and on the head `177c0465e080` (with an 8-bit-position column added after review round 2). Mutants, built here and not pushed: floats taken off the old path (`4c6a9b4fd5b7`) and a fixed 64-bit index type (`0056838679e6`) each fail `RangeIsWrittenAsItsCompactedColumn`.
- Neighbours: the 275 in-tree tests named `*low_cardinality*` / `*lowcardinality*` on B (on the code commit `6f7d35309c99`): 260 pass, 8 skipped (no shard cluster), 7 fail the same way on A (iceberg, PostgreSQL, external `GROUP BY`, two join tests: environment).
- CI's C++ style check on the head: no hits.
- Preflight: round 1 ⚠️ one Major (no byte-level test; answered by the gtest), round 2 no Blocker or Major in the code, one formal item (link the tracked `-0.0` issue 131684, done in the PR text) and one nit (8-bit positions in the gtest, done).
- `git merge-tree --write-tree origin/master` (master `2d56564c660`): clean; `06145` is free on master. Master's `make_intrusive` change to `DataTypePtr` (865619a61c7, after the base) touches both changed C++ files away from these hunks; the new gtest takes its types from `DataTypeFactory`, so it compiles either way.

## Recommendation

Submit. It is one mechanism in one function, writes the same bytes, and pays on every `LowCardinality` write, not only `TimeSeries`: about 2% of remote-write CPU per sample (3% of the samples merges), 9% on an insert of high-cardinality `LowCardinality(UUID)` keys in small granules, 3–6% on merges of other `LowCardinality` shapes. Ideas 1 and 2 of the handoff are covered (1 by open upstream PR 122847, 2 by the sorted path here); idea 3 is done in a form that keeps the format.
