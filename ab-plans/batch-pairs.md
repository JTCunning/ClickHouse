# A/B plan: is the per-row hand-off of `timeSeries*ToGrid` worth batching on a large machine?

**Experiment:** ../reports/2026-11-29-batch-pairs.md · **Branch:** none yet. This verifies a report conclusion; a branch follows only if step 1 says so · **Task:** 2026-11-26-handoff-batch-arrayofpairsargument-i (handoff #42)
**Claim:** in the dashboard-query-profile capture (master `515c1baee633`, 498k series, 16 cores), the CPU under the per-row `add` of the grid functions but outside the bucketing kernel is at most 1% of all CPU. Most of the 7.25% at `AggregateFunctionTimeseriesBase.h:190` is the kernel's own work plus the buffer appends below it, which batching keeps.
**Evidence so far:** measured on 2 vCPU (master `4a6df05e3c26`, 1,000 series, 24 h). The per-row hand-off is 0–0.2% of CPU in six dashboard-shaped queries, and the emulated saving is 0–1.5%, not significant. Under memory pressure on this host it rose to about 0.37 µs per row: 30–33% of the grid aggregation at a 10 m step with a 5 m window, from buffer regrowth hitting `madvise`. That leaves one question open: does the large machine run in that regime? 2026-11-29 dry run of `breakdown.sh` on master (`bench/batch-pairs/promql-2026-11-29.txt`): it printed the six-stage split for six queries.

## Step 1: no build (re-read the existing capture)

- On the server that holds the capture's `system.query_log` and `system.trace_log`, run `bench/batch-pairs/breakdown.sh` with a condition that selects the capture's queries, grouped by query label. For example:
  `PORT=<tcp port> GROUP="splitByChar(':', log_comment)[2]" ./breakdown.sh "log_comment LIKE '<capture prefix>%'"`.
  `breakdown.sh` takes `CH` for the client binary.
- Report per label (D1_24h, D1_7d, D4_7d, D6_7d, D3_7d, D8_7d and the rest): `row_dispatch_pct`, `kernel_own_pct`, `buffer_append_pct`, `finalize_pct`, `read_pct`. Also report `memory_usage` and `ProfileEvents['ExternalAggregationWritePart']` from `query_log`.
- **Pass (the claim holds):** `row_dispatch_pct` ≤ 1% on every label. Then batching isn't worth a PR: close #42 and put the effort into #40.
- **Fail (the claim is wrong):** `row_dispatch_pct` ≥ 3% on the 7-day labels. Then the large machine is in the memory-pressure regime, and step 2 runs.

## Step 2: only if step 1 fails (a build)

- **Builds:** A is master at a fixed sha. B is A plus about 15 lines in `AggregateFunctionTimeseriesBase::addBatch`: each run of equal `places[i]` goes through `addBatchSinglePlaceWithFlags<true>`, so the contiguous samples of a run reach the kernel in one call. Release build, no sanitizers.
- **Machine:** the capture's machine (16 pinned cores, 123 GiB), nothing else running.
- **Data:** the capture's dataset (498k active series, 14 days, version 11).
- **Cases** (the actual queries, through `/api/v1/query_range`):

| case | query | role | predicted A → B |
|---|---|---|---|
| D1_24h | `sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))`, 24 h, 2 m step | target | −(row_dispatch_pct of step 1) |
| D1_7d | the same, 7 d, 10 m step | target | −(row_dispatch_pct of step 1) |
| D4_7d | `histogram_quantile(0.99, sum by (le, handler) (rate(http_request_duration_seconds_bucket[5m])))`, 7 d, 10 m step | target | −(row_dispatch_pct of step 1) |
| G1 | `rate(node_cpu_seconds_total{mode!="idle"}[5m])`, 1 h, 15 s step | guard | unchanged |
| G2 | `tests/performance/timeseries_to_grid_bucketing.xml`, `timeseries_to_grid_aggregation_functions.xml` | guard | unchanged |

- **Method:** two servers on copies of the same data directory, with `clickhouse benchmark --host A --host B -i 30 --confidence 5` per case (N ≥ 15 per server). Report CPU next to wall time, at `max_threads` 16 and 4.
- **Correctness:** md5 of each response with values rounded to 12 significant digits (`bench/range-json-timestamps/ab/run.py`, `values_md5`), A against A first.
- **Pass:** every target improves by at least 5% and is significant at 99.5%; no guard is significantly slower.

## Checklist
- [ ] step 1 on the capture; paste the table into the issue
- [ ] step 1 passes: close #42; it fails: lil red pushes the branch and the outbox item
- [ ] update the report verdict and the backlog row
