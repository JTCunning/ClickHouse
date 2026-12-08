# A/B plan: does a plain UUID series id still beat LowCardinality(UUID) at realistic scale?
**Experiment:** ../reports/2026-11-01-lowcardinality-uuid-id.md · **Branch:** none yet: verifies a report conclusion (the default flip is a one-line branch, written only if James asks for it) · **Task:** 2026-10-31-timeseries-id-what-lowcardinalityuuid
**Claim:** with the series id declared as `Tuple(UInt64, UUID)` instead of the v11 default `Tuple(UInt64, LowCardinality(UUID))`, on 16 vCPU: the in-tree `promql_selector_pk_range` queries run **20–40% faster**, a one-series selector 10–20% faster, a ~1k-series metric 5–10% faster, and wide queries over 100k–1M series 0–5% faster (never slower). Remote-write ingest takes **5–10% less server CPU per sample** at 1, 4 and 8 senders, merges included. The id column is no larger on disk.
**Evidence so far:** measured on 2 vCPU / 4 GiB at `max_threads` 2 only, on build a7f713612c80 (2026-11-01), with every inner table merged to one part: pk_range LC/plain 1.73, 1.75, 1.52, 1.66; narrow 1.09–1.22; wide 1.00–1.05; ingest −7% CPU per sample (1 sender, paired median of 5 runs that were ±20% noisy because merges spilled across runs). A smoke run of this plan's scripts on 2026-11-14 (master 26.11.1.2253, f0a9e6bffa71; 2 vCPU, tiny servers, 10 iterations) still gave pk_range LC/plain **1.27, 1.37, 1.47, 1.59**, three of four significant at 99.5%, identical results, and a 22% larger LowCardinality id column on the samples table. Unproven: whether the per-range dictionary cost holds at 16 streams (on 2 vCPU it showed as 2.7× system time and 2.5× page faults, which may be contention), whether the gap holds with many unmerged parts, at 1M series, and with 4–8 senders.
- 2026-12-02 upstream watch (master `0dcf73882dff`): two changes landed after the 2026-11-14 dry run (`f0a9e6bffa71`). Upstream PR 131678 (merged 2026-11-16) made 262144 the default `samples_index_granularity_bytes`, so the fills on master now get a different samples layout. Upstream PR 122051 (native histograms, merged 2026-11-30) made table version 12 the default and added a `histograms` column to the samples tables; the id type is still `LowCardinality(UUID)`, so the Builds check now reads version 12, and a plain-id default would take version 13. Open upstream PR 110084 (`UUID2` with correct sorting) adds a setting that rewrites bare `UUID` in this definition; if it lands first, time both id types under both of its values. Before timing, re-run the smoke on the master of the run (`clickhouse-ab-kit-dryrun` §1).

## Builds
- One build, current master, release (as the CI performance job). No branch: both id types can be declared on master (`TAGS INNER COLUMNS (id Tuple(UInt64, UUID))` propagates to every inner table). Every server runs the same binary. Record the version and git hash.
- Check first that the default is still LowCardinality: `src/Storages/TimeSeries/normalizeTimeSeriesDefinitionImpl.cpp:486-487` (it was at 5157e6d4e02c, 2026-11-14; table version still 11). If upstream changed the default, the experiment is moot: mark the row and stop.

## Machine
- 16 vCPU, 64 GiB RAM, local NVMe. Why: pk_range and the wide selectors build up to 16 read streams, and the LowCardinality cost is paid per read range per stream, so the claim is about a host where that work is not fighting for 2 cores. The widest case (1M series, range query) needs about 10 GiB. Ingest at 8 senders needs the load generator on cores of its own (`taskset -c 12-15` for `rw.py`, the servers on 0–11).
- Nothing else running. Note the CPU model. Pass `max_threads_min_free_memory_per_thread=0` (the scripts do) and confirm `× 16` in `EXPLAIN PIPELINE` once.

## Data
Scripts: `bench/lc-uuid-id/ab/` (`server.sh` starts one server per variant from `config.xml.in`; `ab.py` fills, checks and runs). The fill is single-threaded with fixed 16,384-row blocks, so every server gets the same parts; `ab.py check` prints rows, parts and id-column bytes per inner table and stops if the servers differ. The dataset ends at the fill time (`out/t_end`), so the recent-samples table is populated (a fixed old end time lets its 4-day TTL empty it).

Own dataset (the report's generator: 6 labels, `pod` unique, `job` 10 values, 30 s scrape; `WIDE` series in `metric_0`, the rest over `metric_1` … `metric_49`):

| size | command | why |
|---|---|---|
| report | `ab.py fill-own 150000 100000 480` (4 h) | same data as the report, so the numbers line up |
| realistic | `ab.py fill-own 1000000 100000 960` (8 h) | 1M series: wider tags and time ranges tables, ~18k series per other metric |
| wide | `ab.py fill-own 2000000 1000000 240` (2 h) | 1M series in one metric: the wide cases at the size where LowCardinality's smaller in-memory id could matter |

Each size twice: `MERGED=1` (every inner table `OPTIMIZE FINAL`, the report's layout) and `MERGED=0` (`SYSTEM STOP MERGES` before the fill: about 10–120 parts per inner table, closer to a live remote-write table). In-tree tests: `ab.py xml <name>` uses each XML's own CREATE and fill, adds the plain id on B, then runs its queries.

Ingest: `bench/remote-write-baseline/` (`rw.py`, `run.sh`, `server-config.xml`). Create the plain table as `CREATE TABLE prometheus_uuid ENGINE = TimeSeries TAGS INNER COLUMNS (id Tuple(UInt64, UUID))`, not from `variant-plain-uuid-id.sql`: that file is a 2026-11-01 `SHOW CREATE` copy and would also pin that day's other defaults.

## Cases
Predictions for B (plain) against A (LowCardinality), at 16 threads. The report's 2 vCPU LC/plain ratio comes first.

| case | query | role | predicted A → B |
|---|---|---|---|
| T1 pk_range | `ab.py xml promql_selector_pk_range`: `pkr_metric`, `sum(pkr_metric{dc=~".*"})`, `sum(rate(pkr_metric[30m]))`, `sum(pkr_metric{dc="0"})` (20,000 series, one granule each) | target | 1.73 / 1.75 / 1.52 / 1.66 → **−20% to −40%** on each |
| T2 one series | own `metric_0{pod="pod-5"}` instant | target | 1.22 (28 → 23 ms) → **−10% to −20%** |
| T3 small metric | own `sum(rate(metric_7[5m]))` (~1k series at report size, ~18k realistic) | target | 1.09 → −5% to −10% |
| T4 tags transform | `ab.py xml promql_tags_transform` (3 TimeSeries queries) | target | 1.08–1.12 → −5% to −10% |
| T5 ingest, 1 sender | `SETTLE=1 ./run.sh warm write 1 2000 1 20000 20` vs the same on `write_uuid`, 5 interleaved rounds | target | −7% (25.8 → 23.3 µs/sample) → **−5% to −10%** CPU per sample |
| T6 ingest, 4 and 8 senders | 1M active series, one full scrape per round: `SETTLE=1 ./run.sh warm write 4 2000 1 250000 125 --ts0 $((NOW + k*15000))` and `... write 8 2000 1 125000 62 ...`, each vs `write_uuid`; round 0 (first sight of the series) is the cold pass and is reported apart | target | not measured → −4% to −8% (LowCardinality is 12% of ingest CPU, 9 points of it in merges; more senders mean bigger parts and fewer merges) |
| T7 disk | `ab.py check` after each fill | target | id column compressed: recent samples 3.13 → 2.89 MiB (−8%), samples 2.92 → 2.81 MiB (−4%) at report size → B ≤ A on every inner table |
| G1 wide own cases | own `metric_0` instant, `sum(rate(metric_0[5m]))`, `sum by (job) (rate(metric_0[5m]))` 4 h step 60, `rate(metric_0[5m])` 1 h, `timeSeriesSelector` raw 4 h, `metric_0 + metric_0` | guard | 1.00–1.05 → 0% to −5%, never slower |
| G2 label filter | own `sum(rate(metric_0{job="job3"}[5m]))` (10%) | guard | 1.05 time → −3% to −6%; memory 27 → 30 MiB (+11%), see E1 |
| G3 topk | `ab.py xml promql_topk` (topk, bottomk, topk by, limitk) | guard | 1.05 / 1.06 / 1.05 / 0.95 → unchanged to −6%; limitk unchanged |
| G4 set operators | `ab.py xml promql_set_operator_presence_mask` (and / or / unless, dense and sparse) | guard | 0.99–1.08 → unchanged to −7% |
| G5 id range row cost | `ab.py xml promql_selector_id_range_row_cost` | guard | 1.00–1.03 → unchanged |
| G6 name alternatives | `ab.py xml promql_selector_name_alternatives` (200k series; 100-name alternation, `m_100`, `m_1[0-9][0-9]`, each `max_threads = 4`) | guard | added upstream 2026-11-03, not in the report → unchanged to −5% |
| E1 memory, widest | G1 and G2 on the `wide` size: `memory_usage` per query | edge | LowCardinality holds the id in memory as a small index (25 vs 55 MiB decompressed on the report's recent-samples table), so B may use more memory: within +10% |
| E2 tune LowCardinality instead | server C: default id, started with `PROFILE_EXTRA='<low_cardinality_use_single_dictionary_for_part>1</low_cardinality_use_single_dictionary_for_part>'` (one dictionary per part instead of one per 8,192 keys; the writer takes it from the settings it is given, `MergeTreeIOSettings.cpp:108-109`, so a default-profile value should reach merges too: checked in Method); T1, T2, G1 as pairs (A, C) and (B, C) | edge | not measured. This is the reviewer's question "why not keep LowCardinality and tune it?". If C reads as fast as B, the report must offer the setting as an alternative |
| E3 many parts | T1–T3 and G1 with `MERGED=0` | edge | the dictionary is per part, so more parts should widen the gap: B at least as far ahead as with `MERGED=1` |

## Method
- Servers, all from the same binary, each on a fresh directory (raise the memory limits for this machine):
  `export SERVER_MEM=28000000000 QUERY_MEM=20000000000; ./server.sh start A 9001; ./server.sh start B 9002` (both run at once, so each gets less than half the RAM)
  (`server.sh stop A` / `stop B` at the end; it checks the pid is a clickhouse server before the kill.)
- Per size and layout: `MERGED=1 python3 ab.py fill-own <size>`, then `python3 ab.py own 40` (40 queries in total, about 20 per server; use 100 when the medians are under 100 ms). Then each XML: `python3 ab.py xml <name> 100`. `ab.py` checks the results first (exact, or 1e-9 relative for float sums), then runs `clickhouse benchmark` with both servers interleaved at `--confidence 5` (99.5%). Raw outputs go to `ab/out/`; copy them to `bench/lc-uuid-id/ab-<date>/` afterwards.
- `MAX_THREADS=16` (default) is applied where a query has no `max_threads` of its own; G6's `max_threads = 4` stays as the XML has it. One pass of T1 and G1 also at `MAX_THREADS=4`, to see whether the gap depends on the stream count.
- One A/A pass on the report size before the A/B: `./server.sh start A2 9004`, `PORTS=9001,9004 VARIANTS=lc,lc python3 ab.py fill-own 150000 100000 480 && PORTS=9001,9004 VARIANTS=lc,lc python3 ab.py own 40`. Any "difference proven" there is the method's false-positive rate; report it next to the results.
- E2: `PROFILE_EXTRA='<low_cardinality_use_single_dictionary_for_part>1</low_cardinality_use_single_dictionary_for_part>' ./server.sh start C 9003`, then `PORTS=9001,9003 VARIANTS=lc,lc` and `PORTS=9002,9003 VARIANTS=plain,lc` for `fill-own` (report size), `own`, `xml promql_selector_pk_range`. Confirm the setting took effect: C's id column bytes in `ab.py check` differ from A's. If they are identical, drop E2 and say so.
- Ingest (T5, T6): one server from `bench/remote-write-baseline/server-config.xml` holding both `prometheus` (default) and `prometheus_uuid`, as on 2026-11-01, now with `SETTLE=1`: `run.sh` waits for `system.merges` to empty before and after each run, so each run's CPU includes the merges it caused and none from the run before. Rounds alternate default / plain; at least 5 warm rounds per sender count; report the paired per-round change with its min–max. `rw.py` walks the universe round-robin in shards of 2,000 series, so a round of `universe / 2000` requests per sender sends every series once; `--ts0` moves one scrape (15 s) per round so no sample repeats. T5 keeps the report's shape (a 10-request cold run, then warm runs at `--ts0 $((NOW+1200000))` and later).

## Metrics
- Wall time: the median and p95 from `clickhouse benchmark` (one column per server) and its 99.5% verdict.
- Per query, on each server, from `system.query_log`: CPU, system time, page faults, memory, bytes read. These carry the mechanism: the report's 2 vCPU profile showed the LowCardinality reads as 2.7× system time and 2.5× page faults.
  ```sql
  SELECT normalized_query_hash, any(substring(query, 1, 80)) AS q, count() AS n, median(query_duration_ms) AS ms,
         median(ProfileEvents['OSCPUVirtualTimeMicroseconds']) / 1000 AS cpu_ms, median(ProfileEvents['SystemTimeMicroseconds']) / 1000 AS sys_ms,
         median(ProfileEvents['SoftPageFaults']) AS faults, median(memory_usage) AS mem, median(read_bytes) AS rb
  FROM system.query_log WHERE type = 'QueryFinish' AND event_time > now() - INTERVAL 2 HOUR AND query NOT LIKE '%query_log%'
  GROUP BY normalized_query_hash ORDER BY q
  ```
- Mechanism, one pass of T1 with `query_profiler_cpu_time_period_ns = 1000000` and `allow_introspection_functions = 1`: the share of `system.trace_log` samples whose stack contains `SerializationLowCardinality` on A (predicted the bulk of A's extra time) and on B (zero).
- Ingest: CPU µs per sample, parts per request and peak RSS (the `run.sh` line).
- Disk: id-column compressed and uncompressed bytes per inner table (`ab.py check`).

## Correctness
- `ab.py` compares every case's result across servers before timing it; any `same_result=False` stops the conclusion for that case. `ab.py check` must show the same rows and parts per inner table on every server (it exits otherwise).
- No new test: nothing in the code changes. If the default-flip branch follows, `04891_timeseries_lowcardinality_id` keeps covering explicit LowCardinality ids, and the ~13 `.reference` files that print the default schema change with it.

## Pass / fail
- **Pass** (the report's recommendation stands): all four T1 queries at least 20% faster on B and significant at 99.5%; T2 and T4 at least 5% faster and significant; T5 and T6 at least 3% less CPU per sample, with the same sign in at least 4 of 5 rounds; T7 B ≤ A on every inner table; no guard case (G1–G6) significantly slower by more than 5% at either layout; identical results everywhere. Then: the report gets the 16 vCPU numbers in its header, and James gets the offer of the default-flip branch (`normalizeTimeSeriesDefinitionImpl.cpp:487`, the documentation tables in `StorageTimeSeries.cpp`, the gtest constant, the references). That branch would need no perf XML change: every in-tree XML above creates its table with the default id, so a CI comparison of master against the branch measures exactly this.
- **Fail**, by branch:
  - T1 under 10% at 16 threads: the 2 vCPU gap was mostly contention (system time, page faults). The report keeps the ingest and disk argument only, and the verdict becomes "small; the maintainers' call".
  - A guard slower on B, or E1 above +10% memory: LowCardinality's compact in-memory id matters at scale. The report adds the trade-off and recommends the change only for write-heavy tables.
  - T6 under 3% at 4–8 senders: the −7% belonged to tiny parts from one sender. Drop the ingest claim.
  - E2's C as fast as B on T1 and T2: a setting closes most of the gap without a schema change. The report offers both, setting first.

## Checklist
- [ ] confirm the default at `normalizeTimeSeriesDefinitionImpl.cpp:486-487`; record the build's version and hash
- [ ] A/A pass; record its false positives
- [ ] three sizes × two layouts: `fill-own`, `check`, `own`; record the fill times and the sizes on disk
- [ ] the six XMLs at `MERGED=1`, and T1, G6 again at `MERGED=0`
- [ ] the `MAX_THREADS=4` pass of T1 and G1; the trace_log pass of T1
- [ ] E2 (server C), or a note that the setting had no effect
- [ ] ingest T5, T6 with `SETTLE=1`
- [ ] save the raw outputs under `bench/lc-uuid-id/ab-<date>/`; stop every server
- [ ] update the report verdict and header, and this row of the backlog

## Results (local build, 2026-12-08), part 1: reads

- **Commits:** one binary for every server: base build `9b43b39f3f15` (master of 2026-12-06, 26.12.1). The default is still `Tuple(UInt64, LowCardinality(UUID))` at table version 12 (`SHOW CREATE` on this build); upstream PR 110084 (`UUID2`) is still open. B's `TAGS INNER COLUMNS (id Tuple(UInt64, UUID))` reaches all four inner tables (checked in `system.columns`).
- **Machine:** 16 vCPU Xeon (VM), 31 GiB, clang 23, non-LTO build. Heavy-work lock held; nothing else ran. The base's A/A floor (`aa_noise`): nothing significant, max |change| 0.6% on `promql_selector_pk_range` (RUNS=13).
- **Method, normal use:** James's `timeseries-ab-bench` (main `e870395`), `run --mode read`, profile `fleet-k8s` at `standard` (1,058,676 live series, 21.2M samples, 6 clusters). A = `--create-a` with the default id, B = `--create-b` with the plain id, `--allow-layout-diff` (parity compares the PromQL results, since the id bytes differ). 10 runs per arm, active (during paced remote-write ingest with live merges) and settled (merges stopped, the same parts on both arms, strict result parity), core halves swapped. Dry run first (`compact-smoke` at `smoke`, 2 runs): every gate passed. The suite's query text stays out of this file (James's bench repo is private); the full report is in the bench's run `tsab-20261208T101342Z-9b43b39f` on lil red's host.
- **Method, kit:** `bench/lc-uuid-id/ab/` on two servers (12 GB each), `clickhouse benchmark` interleaved, 99.5% confidence, `MERGED=1`. T1 at 100 iterations at `MAX_THREADS` 16, 4 and 2; T4 at 16; own cases at report size (`fill-own 150000 100000 480`) at 200 iterations. A/A pass (A vs A2, both default id, same fill, `own 40`): 0 of 9 cases "difference proven". Raw output: `bench/lc-uuid-id/ab-2026-12-08/` (the per-case files hold the last pass of each case: T1 at 2 threads, own cases from the A/A pass; the summary files hold every pass).

Normal use (bench, settled; Mann-Whitney, Holm-corrected; significant = p < 0.05 and |change| ≥ 2%):

| Query (shape) | Default id ms | Plain id ms | Change | Significant |
|---|---:|---:|---:|---|
| control: scalar literal | 3.23 | 3.20 | −1.1% | no |
| control: `count(up{…})` in one cluster | 19.16 | 18.62 | −2.8% | no |
| control: one-cluster memory ratio, range query | 35.73 | 35.04 | −1.9% | no |
| 18 recording rules, alerts, `query_range` and metadata-API queries | | | −4.7% … +2.5% | none |
| alert: `min_over_time` over a metric-name regex selector (`{__name__=~"…"}` plus a label regex), `min by` 10 labels | 42.51 | 34.25 | **−19.4%** (CPU 126 → 71 ms) | yes, p < 0.0001 |
| alert: two `sum by` 9 labels of `rate` over metric-name regex selectors, joined by `or` | 61.89 | 47.58 | **−23.1%** (CPU 198 → 100 ms) | yes, p = 0.0001 |

Effect line: settled targets geomean 1.037x (−3.56%, A/A spread 4.74%, within A/A noise), 2 faster, 0 slower of 22; active targets geomean 1.063x (−5.96%), 0 faster, 0 slower of 22 after Holm. The metadata API (`/api/v1/labels`, `/api/v1/label/…/values`) is flat in wall time (1.2 s on both) with 5–10% less CPU on B.

In-tree and own cases (kit; "yes" = difference proven at 99.5%):

| Case | Query | Threads | Default id ms | Plain id ms | Change | Proven |
|---|---|---:|---:|---:|---:|---|
| T1 | `pkr_metric` | 16 | 220 | 216 | −1.8% | no |
| T1 | `sum(pkr_metric{dc=~".*"})` | 16 | 214 | 208 | −2.8% | no |
| T1 | `sum(rate(pkr_metric[30m]))` | 16 | 224 | 217 | −3.1% | no |
| T1 | `sum(pkr_metric{dc="0"})` | 16 | 107 | 103 | −3.7% | no |
| T1 | the same four | 4 | 238 / 234 / 255 / 111 | 227 / 225 / 231 / 105 | −4.6 / −3.8 / −9.4 / −5.4% | yes, all |
| T1 | the same four | 2 | 270 / 268 / 312 / 122 | 249 / 246 / 266 / 113 | −7.8 / −8.2 / −14.7 / −7.4% | yes, all |
| T2 | `metric_0{pod="pod-5"}` (one series), instant | 16 | 16 | 14 | about −13% | yes |
| T3 | `sum(rate(metric_7[5m]))` (~1k series) | 16 | 19 | 19 | 0% | no |
| T4 | `sum by() (foo)` (`max_threads = 1` in the XML) | 1 | 131 | 113 | −13.7% | yes |
| T4 | `sum by (namespace) (foo)` | 16 | 72 | 70 | −2.8% | no |
| T4 | `foo / on(pod) bar` | 16 | 233 | 233 | 0% | no |
| G1 | `metric_0` instant (100k series) | 16 | 135 | 134 | −0.7% | no |
| G1 | `sum(rate(metric_0[5m]))` | 16 | 110 | 110 | 0% | no |
| G1 | `sum by (job) (rate(metric_0[5m]))`, 4 h range, step 60 | 16 | 638 | 619 | −3.0% | no |
| G1 | `rate(metric_0[5m])`, 1 h range | 16 | 232 | 231 | −0.4% | no |
| G1 | `timeSeriesSelector` raw scan, 4 h | 16 | 107 | 105 | −1.9% | no |
| G1 | `metric_0 + metric_0` | 16 | 186 | 181 | −2.7% | yes |
| G2 | `sum(rate(metric_0{job="job3"}[5m]))` (10%) | 16 | 59 | 54 | −8.5% | yes |

T7 disk, report size, id column compressed (uncompressed): recent samples 6.00 → 5.67 MiB (27.6 → 54.9), samples 2.93 → 2.81 MiB (9.5 → 17.2), tags 2.38 → 2.30 MiB (3.7 → 3.4); pk_range data: samples 0.44 → 0.36 MiB (1.30 → 0.92). Same rows and parts on both servers.

**Verdict against the pass rule (reads only): fail on T1.** The four pk_range queries are 2–4% faster at 16 threads and not significant, against "≥ 20% faster, significant". The gap grows as the stream count drops (−4..−9% at 4 threads, −7..−15% at 2), so the dictionary cost is real but per stream, and 16 streams hide most of it in wall time: the plan's fail branch "T1 under 10% at 16 threads". T2 passes (about −13%), T4 passes on one of three, T3 fails (flat). No guard is slower; G1/G2 are flat or faster. T7 passes. New, not in the plan: the two normal-use alert rules that select metrics by name regex run 19–23% faster on the plain id, with half the CPU; everything else in the suite is flat. The cause is not traced yet (UNCONFIRMED: the id set or join of a name-regex selector).
**Not run yet (part 2, next backlog day):** T5/T6 ingest (the bench's write cells, about an hour), E1 memory at the wide size, E2 (single dictionary per part), E3 (`MERGED=0`), G3–G6, the realistic and wide sizes, and a `trace_log` profile of the name-regex alerts.
**Against the 2 vCPU numbers:** pk_range LC/plain was 1.52–1.75 at `max_threads` 2 (2026-11-01) and 1.27–1.59 in the 2026-11-14 smoke; here it is 1.02–1.04 at 16 threads and 1.08–1.17 at 2 threads on 16 vCPU. Most of the old gap was the small host.
