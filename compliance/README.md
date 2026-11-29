# PromQL extended compliance: behavioral failures

Which upstream Prometheus engine tests ClickHouse still gets wrong, and how to close them. Updated by lil red's Sunday study runs. Analysis and fix plans only, no fix branches yet.

**Source:** CI job `PromQL Compliance`, suite `extended_support` (the pinned upstream Prometheus `promqltest` files in `tests/integration/test_prometheus_protocols/promqltest/`). Result JSON: `https://clickhouse-builds.s3.amazonaws.com/REFs/master/<sha>/promql_compliance/promql_compliance_result.json`.

**Latest:** master `9a18814197fd` (2026-11-29) · upstream Prometheus `3da2514eff5c` · compliance suite 539/539 (now 61 steps per range query, #125231, merged 2026-11-27) · extended support 693/732 passed (94.7%), **16 behavioral failures**, 23 unsupported · excluded: 149 native-histogram, 248 assertion evals. Since `903285ff6155` (2026-11-22): row 9 (`tanh`) fixed on master by #133324 (merged 2026-11-27); `sort_by_label`/`sort_by_label_desc` (11 unsupported evals) now pass after #133244 (merged 2026-11-25). Rows 1–8 unchanged. (Before: `958c7e7b54ef`, 2026-11-01: 682 passed, 16 behavioral; `7b5f2bf328f9`, 2026-11-07, to `903285ff6155`, 2026-11-22: 681 passed, 17 behavioral; row 9 appeared at `7b5f2bf`.)

"Behavioral" follows CI's own split (`compare_eval` in `promqltest_loader.py`): an error that says not implemented / not supported, code 48 or HTTP 501 is "unsupported" (a dialect gap) and is out of scope here. Everything else counts: a wrong value, a wrong series set or order, or an error where Prometheus returns a result.

Exact evals come from `research/bench/compliance/run_extended.py`, which runs the in-tree loader against a local master server. At `7b5f2bf` it gives the same 681 / 17 / 34 as CI; on 2026-11-15 it reproduced rows 2, 6 and 9 on the 2026-11-13 master binary.

| # | failure (as CI reports it) | count | evals (upstream file:line) | status | analysis |
|---|---|---|---|---|---|
| 1 | ClickHouse error: 500 Internal Server Error: Code: 768. DB::Exception: Multiple series have the same tags {'env': '1'}, duplicate series in  | 5 | name_label_dropping.test:59, 64, 69, 74, 89 | in PR #123419 | [delayed-name-removal](delayed-name-removal.md) |
| 2 | value mismatch for {'test': 'NaN sample'}: 0.8 vs 0.6 | 2 | aggregators.test:532, 538 | in PR #122914 | [quantile-nan-ordering](quantile-nan-ordering.md) |
| 3 | value mismatch for {}: inf vs 9.98846567431158e+307 | 2 | aggregators.test:651 (avg); functions.test:1062 (avg_over_time) | avg: in PR #122974; avg_over_time: analysed | [avg-overflow-and-duplicate-load](avg-overflow-and-duplicate-load.md) |
| 4 | value mismatch for {}: -inf vs -9.98846567431158e+307 | 2 | aggregators.test:654 (avg); functions.test:1069 (avg_over_time) | avg: in PR #122974; avg_over_time: analysed | [avg-overflow-and-duplicate-load](avg-overflow-and-duplicate-load.md) |
| 5 | series set mismatch: 2 vs 1 | 2 | name_label_dropping.test:119, 123 | in PR #123419 | [delayed-name-removal](delayed-name-removal.md) |
| 6 | value mismatch for {'test': 'NaN sample'}: 0.19999999999999996 vs nan | 1 | aggregators.test:513 | in PR #122914 | [quantile-nan-ordering](quantile-nan-ordering.md) |
| 7 | value mismatch for {}: inf vs nan | 1 | aggregators.test:636 | analysed (test loader, not engine) | [avg-overflow-and-duplicate-load](avg-overflow-and-duplicate-load.md) |
| 8 | series set mismatch: 1 vs 1 | 1 | name_label_dropping.test:115 | in PR #123419 | [delayed-name-removal](delayed-name-removal.md) |
| 9 | value mismatch for {'l': 'NaN'}: -1.0 vs nan (new at `7b5f2bf`) | 1 | trig_functions.test:48 (`tanh`) | fixed on master `9a18814197fd` (#133324, merged 2026-11-27) | [tanh-nan](tanh-nan.md) |

**Overlap re-check 2026-11-29:** #123419 (now has merge conflicts, last update 2026-10-15), #122914 and #122974 are still open. #122974 (head `4b6e3354ef`, master merged in 2026-11-25) still changes only the `avg` operator (`timeSeriesAvgOverGroup`), so the `avg_over_time` half of rows 3–4 stays parked. Row 7 (the loader keeps both duplicate `load` lines): no PR touches it. No new open PR on rows 1–8.

**Harness PRs to watch** (they change the denominator, not the engine): #125227 (open) scores the classic-histogram and stale-marker evals (its own measurement: 758 scored, 707 passed, 17 failed; the one new failure, `histograms.test:1146`, 0 vs NaN for a histogram with no observations, is fixed by #122779). #125231 (merged 2026-11-27) runs the compliance suite at 61 steps instead of 3: 539/539 at `9a18814197fd`. #125234 (open) doubles backslashes in the loader's SQL literal (`functions.test:523` still fails as expected).

**Unsupported (out of scope):** Function end is not implemented. (NOT_IMPLEMENTED) ×10; Function start is not implemented. (NOT_IMPLEMENTED) ×8; Aggregation operator 'quantile' with a non-constant scalar parameter is not supported. (NOT_IM ×1; Function 'quantile_over_time' does not support a time-varying first argument (the quantile) to ×1; Function 'quantile_over_time' does not support a time-varying first argument (the quantile) to ×1; Function double_exponential_smoothing is not implemented. (NOT_IMPLEMENTED) ×1 (open #135090 implements it); Aggregation operator 'limit_ratio' is not implemented. (CANNOT_EXECUTE_PROMQL_QUERY) ×1. `sort_by_label` ×8 and `sort_by_label_desc` ×3 closed by #133244.

Statuses: `todo` → `analysed` (cause and fix plan written) → `in PR #N` / `fixed on master <sha>`.

