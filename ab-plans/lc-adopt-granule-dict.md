# A/B plan: share the keys of a Compact-part granule as the dictionary of a LowCardinality column

**Experiment:** ../reports/2026-12-08-lc-adopt-granule-dict.md · **Branch:** `lilred-perf-lc-adopt-granule-dict` @ `bcf005ee8cd3` (base `9b43b39f3f15`; local prototype, not pushed: report only) · **Task:** 2026-11-25-handoff-eliminate-remaining-lowcardinal (fork issue #37, idea 1 of 3)
**Claim:** remote-write ingest into a default `TimeSeries` table uses slightly less server CPU per sample (predicted −0.3..−1%, from the merges of Compact samples, recent-samples, tags and time-ranges parts), PromQL reads don't move; mechanism: an `OPTIMIZE FINAL` of 8 Compact samples-table parts (400k series) takes 1–3% less time, because each 256-row granule's keys are no longer hashed into a new `ReverseIndex`.
**Evidence so far:** measured on 16 vCPU, local builds, before the full A/B (`bench/lc-adopt-granule-dict/lab-400k-9b43b39f3f15-bcf005ee8cd3.txt`, 11 interleaved rounds): samples-table merge −1.4% (9/11 rounds lower), tags-shaped merge −2.7% (9/11), three multi-granule reads of the same Compact parts unchanged (1 ms resolution), results identical. That leaves unproven whether the ingest CPU per sample moves above the bench's A/A spread.

## Builds
- A: `build/bin/9b43b39f3f15/clickhouse` (`build/BASE`). B: `build/bin/bcf005ee8cd3/clickhouse` (the code commit `7827445c0f9` plus the test commit), incremental on A (23 s).
- Both: clang 23, CI's no-LTO PR flags, `-g0`, no sanitizers. Results say "non-LTO, non-PGO build".

## Machine
- This host: 16 vCPU Xeon (VM), 31 GiB, Ubuntu 24.04, under the heavy lock. The bench splits the cores into server and replayer slices (`clickhouse-local-build` §10). Nothing here needs S3, a cluster or hardware counters, so no case is left for James's re-check.

## Data
- Ingest and reads: James's `timeseries-ab-bench`, profile `fleet-k8s.json`, scale `standard` (about 1.06M active series, Kubernetes-fleet labels, 30 s scrape, 20 ticks), deterministic `.rwpack`; a default `TimeSeries` table (version 12 inner tables: samples and recent samples with 256-row granules and `id Tuple(UInt64, LowCardinality(UUID))`, tags with `metric_name LowCardinality(String)` and `tags Map(LowCardinality(String), String)`).
- Mechanism: `bench/lc-adopt-granule-dict/lab.py fill` with `N=400000`: 8 Compact parts of the samples table (each a disjoint 1/8 of the series, 1 sample per row: the first merge of fresh parts) and 8 Compact parts of a tags-shaped `ReplacingMergeTree`; 45 MB.

## Cases
Normal use (the headline). Controls first, then from the simplest to the most complex:
| Label | Query | Output | Role | Predicted change |
|---|---|---|---|---|
| c1 | the bench's 3 control queries (`count(up{...})` and two more) | scalars | control | 0 |
| w1 | remote-write replay of the fleet profile, server CPU per sample, merges running | µs/sample | target (measured) | −0.3..−1% |
| r1 | the bench's 22 target reads (recording rules, alerts, `query_range`, metadata API), active (during ingest and merges, Compact parts present) and settled | per-query ms | guard | 0 |

Mechanism (evidence only, never the headline):
| Label | Query | Output | Role | Predicted change |
|---|---|---|---|---|
| m1 | `ALTER TABLE r ATTACH PARTITION ID '202512' FROM tpl_samples; OPTIMIZE TABLE r FINAL` (8 Compact samples parts, 400k series) | 1 part | target | −1..−3% |
| m2 | the same for 8 Compact tags-shaped parts (`ATTACH PARTITION tuple()`) | 1 part | target | −1..−3% |
| g1 | `SELECT uniqExact(id.2) FROM tpl_samples SETTINGS max_threads = 1` (blocks of many 256-row granules: the first granule is compacted once) | 400000 | guard | 0 |
| g2 | `SELECT metric_name, count() FROM tpl_tags GROUP BY metric_name ORDER BY count() DESC, metric_name LIMIT 1 SETTINGS max_threads = 1` | 1 row | guard | 0 |
| g3 | `SELECT count() FROM tpl_tags WHERE tags['job'] = 'job3' SETTINGS max_threads = 1` | 1 row | guard | 0 |
| p1 | in-tree perf XMLs that read Compact parts with `LowCardinality`: `array_low_cardinality_sort.xml`, `group_by_low_cardinality_array_join.xml`, `low_cardinality_many_marks_point_lookups.xml` | | guard | 0 |

## Method
- Bench (§10): `./bin/timeseries-ab run --mode both --profile profiles/fleet-k8s.json --bin-a build/bin/9b43b39f3f15/clickhouse --bin-b build/bin/bcf005ee8cd3/clickhouse --sha-a 9b43b39f3f15e9588d9b9198f1e7782e64c40bd9 --sha-b bcf005ee8cd3eddde65af397f9d5c728dfc594f6 --ch-repo /root/nerve-workspace/repos/ClickHouse` (classify: `both`, scale `standard`). Its `Effect:` line is the headline; its write cells give w1 with their A/A pair; reads run 10 interleaved runs per side.
- Lab: `cd /tmp && python3 research/bench/lc-adopt-granule-dict/lab.py run <A> <B> tools/clickhouse/data/lc-adopt-granule-dict/lab 11`: per round, each binary runs each case in turn through `clickhouse local --time` on the same data directory, the first binary alternating per round and case; merge cases time the `OPTIMIZE` statement, read cases take the median of 9 runs in one invocation.
- perf XMLs: `perf_ab.sh <A bin> <B bin> build/ClickHouse-src <work dir> <names>` (RUNS=13), source tree at B.
- A gain under twice the base's A/A floor (`aa_noise`: none significant, max |change| 0.6% on `promql_selector_pk_range`) or under the bench's own write A/A spread is "within noise".

## Metrics
- w1: server CPU µs per ingested sample (the bench's `cpu_us_per_sample`), merges included.
- Reads: server-side `query_duration_ms` from `query_log`.
- m1/m2: wall time of the `OPTIMIZE` statement (one merge, one thread).

## Correctness
- The bench's equivalence gate: `count(), groupBitXor(cityHash64(*))` of every inner table, A vs B; strict result parity for settled reads.
- Lab: each case's result text is the same on A and B in every round (printed as `results equal`).
- `06081_low_cardinality_compact_part_granule_dictionary` passes on B and on A (kind A); `04651_nullable_tuple_lowcardinality_subcolumn_shared_cache` fails on A only in its 2 changed `dumpColumnStructure` lines (`bench/lc-adopt-granule-dict/tests/04651_nullable_tuple_lowcardinality_subcolumn_shared_cache.master.diff`).

## Pass / fail
- **Pass:** w1 lower than A in the bench's paired passes and no read target or control significantly slower; m1 and m2 lower in at least 8 of 11 rounds; no guard slower beyond the noise floor.
- **Fail:** w1 not lower, or any guard slower: then the granule-dictionary sharing costs more in reads than merges save (the compaction of a block's first granule, or `GROUP BY` hashing the shared dictionary), and the next step is an owned (not shared) dictionary, which needs a `ColumnLowCardinality` method and a duplicate-key guard for fuzzed input.
- **No measurable change in normal PromQL use** (w1 within the A/A spread): report it and ask James whether to park or drop (his #26 rule).

## Checklist
- [x] build A and B here; record both shas (from `BUILD_INFO`)
- [x] run the branch's tests on B, and the new ones on A (`clickhouse-branch-tests`)
- [x] generate the lab data; record its size on disk (45 MB)
- [x] dry-run the lab on A and B (1 round, then 11)
- [x] under the heavy lock, run the bench (`tsab-20261208T112609Z`; its report kept locally); the perf XMLs were not run, because the review Major withdrew the branch
- [x] post the result tables with the full query in every row, in the plan's order (the report)
- [-] fill the branch column of the PR text (no PR text: not submitted)
- [-] outbox results (no outbox item: report only)
- [x] update the report verdict and the backlog row

## Result (2026-12-08)

- **Bench (normal use):** verdict pass, "Effect: no significant change". w1 −1.0% server CPU per sample (19.121 → 18.928 µs; 4 of 4 paired passes lower, −0.9..−1.2%; Mann-Whitney p 0.34; write A/A spread 1.47%: within noise). Merge CPU per sample: time ranges −5.0%, tags −4.3%, recent samples −2.4%, samples −2.0%. Reads: settled geomean +0.8%, active −1.9%, 0 of 22 targets faster or slower; controls unchanged. Equivalence gate passed.
- **Lab (mechanism):** m1 −1.4%, m2 −2.7% (9/11 rounds lower each); g1–g3 unchanged; results identical.
- **Review:** ⚠️ Request changes, one Major the prototype introduces: a shared dictionary is left out of `ColumnLowCardinality::byteSize()`, so merged parts can ignore `index_granularity_bytes` and `read_bytes` / `max_bytes_to_read` stop counting the keys (reproduced on A and B).
- **Outcome:** report only (`reports/2026-12-08-lc-adopt-granule-dict.md`). A correct version needs a third dictionary state in `ColumnLowCardinality` (owned for size accounting, rebuilt before any insert), for about 1% of ingest CPU.
