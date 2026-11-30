# A/B plan: what a summary per grid bucket would win over upstream PR 135482's flat buffer
**Experiment:** ../reports/2026-11-30-fold-summary.md · **Branch:** none yet: verifies a report conclusion · **Task:** 2026-11-26-handoff-fold-sorted-bucket-slices-into- (handoff #40)
**Claim:**
- On the 7-day dashboard panel `sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))` (7 d @ 10 m, 16 threads), master + upstream PR 135482 keeps at least 80% of master's peak memory (model: 36.2 of 41.7 GB at 112k series) and still spills.
- On master, the same panel with `irate`, whose buckets already hold a fixed-size summary, peaks at 25% of master's `rate` or less (model 6.9 GB) and is 25–40% faster in CPU.
- On the 24 h @ 2 m panel, 135482 alone gets memory to about half (model 10.3 of 18.4 GB), as much as a fold would.
- If this holds, a fold is worth designing on top of 135482 for long-step panels only.

**Evidence so far:**
- Measured on 2 vCPU, master `4a6df05e3c26` (`bench/fold-summary/run-2026-11-30.txt`): the twins are 28–45% faster in wall time on five of six panels, with 1.7–6.8× less peak memory. The alert-shaped `rate(m[5m])` over 1 h @ 15 s changed −4%, inside the noise.
- The memory model (16 B per sample plus about 50 B per bucket on master, about 60 B per bucket for the twin) predicts handoff #40's measured 43.0 GB on `D1_7d` as 41.7 GB, and its 22.9 GB on `D1_24h` as 18.4 GB.
- 135482 itself is unmeasured: it can't be built here, and its CI binary isn't public.
- 2026-11-30 dry run on master `4a6df05e3c26` (`bench/fold-summary/smoke-2026-11-30.txt`): the kit ran end to end. The `PORTS="A B"` mode ran as an A/A on one server, with the same direction (irate 300 vs rate 469 ms; peak 123 vs 210 MiB). `HASH=1` gives identical hashes A/A, with 10–100 rows per case. Questions 3–4 for B (135482) stay open until his build. CPU differed between that run and the main one (rate 841 vs 513 ms at 2 threads), so compare the twins only within one run.
- Written after the dry run and not run: `bench/fold-summary/cases-dashboard.tsv`. Its table exists only on James's host; it uses the same runner and query form as `cases.tsv`.

## Builds
- A: master at the merge base of upstream PR 135482 (`git merge-base origin/master <135482 head>`). B: the head of PR 135482 (`c1e9e283e7ab` on 2026-11-30, or its newest head; record it). Both release builds, no sanitizers.

## Machine
- 16 vCPU, at least 64 GB RAM: the claim is about peak memory at 16 threads, and about whether the 7-day panel spills. Nothing else running. Note the CPU model, `max_bytes_before_external_group_by` and `max_bytes_ratio_before_external_group_by`.

## Data
- **Main:** the dataset of the brief `dashboard-query-profile` (2026-11-25, handoff #40): 498k active series, 14 days, TimeSeries version 11. Same data directory for A and B (copy it; check `system.parts` matches on both before timing).
- **Reproducible fallback:** `bench/fold-summary/gen.sh` with `SERIES=20000 HOURS=168 TABLE=ts7` (1.6B samples) and the default `SERIES=1000 HOURS=24 TABLE=ts`. The generator writes `window-<table>.txt` from the fill time, and the runner reads the window from it.

## Cases
On the main dataset, use `CASES=cases-dashboard.tsv` (#40's metric names, table `prometheus`). First write `window-prometheus.txt` next to the runner as `0 <T_END>`, where `<T_END>` is the end, in epoch seconds, of the brief's query window. On the fallback data, use `cases.tsv`, where `m` stands for the counters and `g` for the gauge.

| case | query (range @ step) | role | predicted A → B (memory, CPU) |
|---|---|---|---|
| D1_7d | `sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))` (7 d @ 10 m) | target | memory ≥ 0.8× A, spills stay; CPU −5..−20% |
| D1_7d twin | `sum by (instance) (irate(node_cpu_seconds_total{mode!="idle"}[5m]))` (7 d @ 10 m) | target (fold ceiling, on A) | ≤ 0.25× A's `rate` memory, no spills; CPU −25..−40% vs A's `rate` |
| D8_7d | `sum by (handler) (increase(http_requests_total[1h]))` (7 d @ 10 m) | target | memory ≥ 0.8× A |
| D8_7d twin | `sum by (handler) (idelta(http_requests_total[1h]))` (7 d @ 10 m) | target (fold ceiling, on A) | ≤ 0.2× A's `increase` memory |
| D1_24h | `sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))` (24 h @ 2 m) | target | memory ≈ 0.45–0.6× A; CPU −10..−30% |
| D4_7d | `histogram_quantile(0.99, sum by (le, handler) (rate(http_request_duration_seconds_bucket[5m])))` (7 d @ 10 m) | target | memory ≥ 0.8× A |
| A_1h | `rate(node_cpu_seconds_total{mode!="idle"}[5m])` (1 h @ 15 s) | guard | unchanged |

## Method
- Two servers on copies of the same data directory: A on port 9001, B on 9002, same config, merges stopped after the copy.
- Run `PORTS="9001 9002" ROUNDS=16 MAX_THREADS=16 CH=<either binary> CASES=<cases file> ./run.sh` from `bench/fold-summary/`. Every round runs every case on both servers, and the server order rotates with the round. Round 1 is discarded; it prints wall, CPU, peak memory and profile shares per server. The client binary may be either build.
- Run each twin case on A and B too (the runner does). Its A/B difference is a guard for 135482 on preaggregated functions.
- Also read `ProfileEvents['ExternalAggregationWritePart']` per case from `system.query_log` on both servers.

## Metrics
- Peak memory (`memory_usage`), external-aggregation parts written, CPU (`OSCPUVirtualTimeMicroseconds`), wall (median, p95).

## Correctness
- `HASH=1 PORTS="9001 9002" ./run.sh` prints, per case and server, the md5 and row count of the result, with values rounded to 6 digits. A and B must match on every case, rows must be above 0, and no hash may be `d41d8cd98f00b204e9800998ecf8427e`. Run it once A against A first (`PORTS="9001 9001"`).

## Pass / fail
- **Pass (the report's conclusion holds):** on D1_7d and D8_7d, B's peak memory is at least 0.8× A's and the twin's is at most 0.3× A's `rate`/`increase`. The fold is then worth designing for long-step panels, on top of 135482.
- **Fail:** B cuts the 7-day panels' memory by 2× or more. The fold's case then shrinks to CPU, and the report's verdict gets a dated update.

## Checklist
- [ ] build A and B; record both shas
- [ ] copy the data; check `system.parts` on both
- [ ] run the hash pass, then the timed pass; save the raw output under `bench/fold-summary/ab/`
- [ ] update the report verdict and the backlog row
