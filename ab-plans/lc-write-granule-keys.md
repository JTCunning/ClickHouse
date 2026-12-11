# A/B plan: write LowCardinality granules without building a throwaway dictionary

**Experiment:** ../reports/2026-12-11-lc-write-granule-keys.md · **Branch:** `lilred-perf-lc-write-granule-keys` (base `9b43b39f3f15`) · **Task:** 2026-11-25-handoff-skip-throwaway-cutandcompact-in (fork issue #32)
**Claim:** remote-write ingest into a default `TimeSeries` table uses less server CPU per sample (predicted −1.5..−3%, from the inserts and merges of every inner table with a `LowCardinality` column), PromQL reads don't move, and every part written is byte-identical to master's; mechanism: each granule of a `LowCardinality` column is written without inserting its keys into a new `ColumnUnique` (a hash of every key into a `ReverseIndex` that nothing reads).
**Evidence so far:** measured on 16 vCPU, local builds, before the full A/B (`bench/lc-write-granule-keys/lab-800k-9b43b39f3f15-6f7d35309c99.txt`, 11 interleaved rounds): samples-table merges −5.6% (Wide output) and −4.5% (Compact output), tags-shaped merge −5.1%, a generic log table merge −2.7%, samples inserts −4.2% (one Wide part) and −4.4% (4,096-row blocks, Compact parts); `hash_of_all_files` of every written part identical on A and B. Profile of the Wide samples merge (DWARF call graphs, 1999 Hz): `SerializationLowCardinality::serializeBinaryBulkWithMultipleStreams` 6.87% → 4.05% of the process's CPU (`cutAndCompact` was 4.54%, its `ColumnUnique::uniqueInsertRangeFrom` 4.04%). That leaves unproven whether the ingest CPU per sample moves above the bench's A/A spread.

## Builds
- A: `build/bin/9b43b39f3f15/clickhouse` (`build/BASE`). B for the bench: `build/bin/2ab467827549/clickhouse` (the code commit `6f7d35309c99` plus the first stateless test); B for the tests and the perf XML: `build/bin/db563e62364e/clickhouse` (the head: adds a range check in `compactRange`, comment fixes, the gtest and the perf XML; same algorithm). Each incremental on A (18–47 s).
- Both: clang 23, CI's no-LTO PR flags, `-g0`, no sanitizers. Results say "non-LTO, non-PGO build".

## Machine
- This host: 16 vCPU Xeon (VM), 31 GiB, Ubuntu 24.04, under the heavy lock. The bench splits the cores into server and replayer slices (`clickhouse-local-build` §10). Nothing here needs S3, a cluster or hardware counters, so no case is left for James's re-check.

## Data
- Ingest and reads: James's `timeseries-ab-bench`, profile `fleet-k8s.json`, scale `standard` (about 1.06M active series, Kubernetes-fleet labels, 30 s scrape, 20 ticks), deterministic `.rwpack`; a default `TimeSeries` table (version 12 inner tables: samples and recent samples with 256-row granules and `id Tuple(UInt64, LowCardinality(UUID))`, tags with `metric_name LowCardinality(String)` and `tags Map(LowCardinality(String), String)`).
- Mechanism: `bench/lc-write-granule-keys/lab.py fill` with `N=800000`, `L=2000000`: 8 Compact parts each of the samples table (a disjoint 1/8 of the series, 1 sample per row), a tags-shaped `ReplacingMergeTree`, and a generic log table (`service LowCardinality(String)` first in the sorting key, `host LowCardinality(String)` with 5,000 values, `level LowCardinality(Nullable(String))`).

## Cases
Normal use (the headline). Controls first, then from the simplest to the most complex:
| Label | Query | Output | Role | Predicted change |
|---|---|---|---|---|
| c1 | the bench's 3 control queries (`count(up{job="kubelet",cluster_name="cluster-0"})` and two more) | scalars | control | 0 |
| w1 | remote-write replay of the fleet profile, server CPU per sample, merges running | µs/sample | target | −1.5..−3% |
| r1 | the bench's 22 target reads (recording rules, alerts, `query_range`, metadata API), active (during ingest and merges) and settled | per-query ms | guard | 0 (reads don't write parts) |

Mechanism (evidence only, never the headline):
| Label | Query | Output | Role | Predicted change |
|---|---|---|---|---|
| m1 | `ALTER TABLE r ATTACH PARTITION ID '202512' FROM tpl_samples; OPTIMIZE TABLE r FINAL` (8 Compact samples parts, 800k series; merged part Wide) | 1 part | target | −4..−6% |
| m2 | m1 into a table with `min_bytes_for_wide_part = 1000000000` (merged part Compact) | 1 part | target | −3..−5% |
| m3 | the same for 8 Compact tags-shaped parts (`ATTACH PARTITION tuple()`) | 1 part | target | −2..−5% |
| m4 | the same for 8 Compact parts of the log table (not TimeSeries) | 1 part | target | −1..−3% |
| i1 | `INSERT INTO i_samples … FROM numbers(800000)` into an empty samples table (one Wide part) | parts | target | −2..−5% |
| i2 | `INSERT` of 200k series with `max_insert_block_size = 4096` (about 50 Compact parts, like remote write) | parts | target | −2..−5% |
| p1 | `tests/performance/low_cardinality_insert.xml`: query 0 (existing: 2M rows, two `LowCardinality(String)` sorting keys), query 1 (new: `LowCardinality(UUID)` with 500k values, 256-row granules), query 2 (new control: the same with plain `UUID`) | | target, target, control | −, −3..−8%, 0 |

## Method
- Bench (§10): `./bin/timeseries-ab run --mode both --profile profiles/fleet-k8s.json --cells-per-pass 3 --bin-a build/bin/9b43b39f3f15/clickhouse --bin-b build/bin/2ab467827549/clickhouse --sha-a 9b43b39f3f15e9588d9b9198f1e7782e64c40bd9 --sha-b 2ab467827549dc08f4478a508f32d00f3ac191e5 --ch-repo /root/nerve-workspace/repos/ClickHouse` (classify: `both`, scale `standard`; `--cells-per-pass 3` for more write pairs than #37's run, whose −1.0% had p 0.34). Its `Effect:` line is the headline; its write cells give w1 with their A/A pair; reads run 10 interleaved runs per side.
- Lab: `cd /tmp && python3 research/bench/lc-write-granule-keys/lab.py run <A> <B> tools/clickhouse/data/lc-cut-compact/lab2 11`: per round, each binary runs each case in turn through `clickhouse local --time` on the same data directory, the first binary alternating per round and case; the timed statement is the `OPTIMIZE` or the `INSERT`.
- perf XML: `perf_ab.sh <A bin> <B bin> build/ClickHouse-src <work dir> low_cardinality_insert` (RUNS=13), source tree at B.
- A gain under twice the base's A/A floor (`aa_noise`: none significant, max |change| 0.6% on `promql_selector_pk_range`) or under the bench's own write A/A spread is "within noise".

## Metrics
- w1: server CPU µs per ingested sample (the bench's `cpu_us_per_sample`), merges included.
- Reads: server-side `query_duration_ms` from `query_log`.
- m1–m4, i1–i2: wall time of the timed statement (one merge or one insert, one thread).

## Correctness
- Byte identity: every lab case prints `hash_of_all_files` of the parts it wrote; the same text on A and B in every round (`parts byte-identical`).
- The bench's equivalence gate: `count(), groupBitXor(cityHash64(*))` of every inner table, A vs B; strict result parity for settled reads.
- `06145_low_cardinality_write_granule_keys` passes on B and on A, 10 of 10 each (kind A). gtest `SerializationLowCardinality.RangeIsWrittenAsItsCompactedColumn` (the byte-identity check added after preflight round 1) passes on B; mutants without the float branch or with a fixed 64-bit index fail it. 275 in-tree tests named `*low_cardinality*`/`*lowcardinality*` on B: 260 pass, 8 skipped (no shard), 7 fail on A the same way (iceberg, postgresql, external group by, joins: environment).

## Pass / fail
- **Pass:** w1 lower than A in the bench's paired passes and no read target or control significantly slower; m1–m4 and i1–i2 lower in at least 8 of 11 rounds; parts byte-identical; p1 query 2 (control) unchanged.
- **Fail:** any case slower beyond the noise floor (the renumbering costs more than the `ColumnUnique` build for some dictionary shape), or a part differs in bytes.
- **No measurable change in normal PromQL use** (w1 within the A/A spread): report it and ask James whether to park or drop (his #26 rule).

## Checklist
- [x] build A and B here; record both shas (from `BUILD_INFO`)
- [x] run the branch's tests on B, and the new ones on A (`clickhouse-branch-tests`)
- [x] generate the lab data
- [x] dry-run the lab on A and B (1 round, then 11)
- [x] under the heavy lock, run the bench (`tsab-20261211T113159Z`, report kept locally) and the perf XML
- [x] post the result tables with the full query in every row, in the plan's order (the report)
- [x] fill the A/B table of the PR text
- [x] outbox results (results comment on #32)
- [x] update the report verdict and the backlog row

## Result (2026-12-11)

- **Bench (normal use):** verdict pass, "Effect: no significant change" (its unpaired Mann-Whitney on 6 vs 6 cells: p 0.39). w1 −1.7% server CPU per sample (18.684 → 18.363 µs), lower in each of the 6 core-swapped pairs (−1.2..−3.0%); write A/A spread 0.56%; two pairs ran ~16% slower on both arms (VM neighbour). Samples-table merges −3.0%, recent samples −2.7%, time ranges −5.2%; new parts −3.6..−12.3%; tags +3.0/+3.6% on its 0.1–0.2 µs (unpaired medians). Reads: settled geomean −1.4%, active −1.0%, 0 of 22 targets faster or slower; controls unchanged. Equivalence gate passed.
- **perf XML:** p3 (`LowCardinality(UUID)`, 256-row granules) −9.3% (faster, p 7e-5); p2 (existing) −2.8% (same); p1 (plain `UUID` control) −1.3% (same).
- **Lab (mechanism):** m1–m4 −2.7..−5.6%, i1/i2 −4.2/−4.4% (8–10 of 11 rounds lower); parts byte-identical in every round.
- **Outcome:** pass on the plan's terms (w1 lower in every pair, beyond twice the A/A spread; no read or control slower; parts byte-identical; the control p1 unchanged). Outbox item `lc-write-granule-keys` → `ready-to-submit`.
