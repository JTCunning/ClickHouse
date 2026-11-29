#!/usr/bin/env bash
# breakdown.sh: split the CPU profiler samples of finished queries into the stages of timeSeries*ToGrid's add path.
#   row_dispatch: under the per-row `add` but not under the bucketing kernel (what batching the rows of a series removes)
#   kernel_own: the kernel's own code (sample classification, range scans, the sortedness check, inlined)
#   buffer_append: under the kernel, in other functions (appends into the per-bucket sample buffers, allocation, copies)
#   finalize: insertResultInto (the sliding window over the buckets); read: MergeTree readers
# Usage: breakdown.sh "<condition on system.query_log>"  e.g. "startsWith(log_comment, 'bp3:')"
# Env: CH, PORT (19401), GROUP (expression for the label, default the 2nd ':' field of log_comment)
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${PORT:-19401}
GROUP=${GROUP:-"splitByChar(':', log_comment)[2]"}
"$CH" client --port "$PORT" --allow_introspection_functions 1 -q "
WITH ids AS (SELECT query_id, $GROUP AS label FROM system.query_log WHERE type = 'QueryFinish' AND ($1)),
t AS (SELECT label, arrayMap(a -> demangle(addressToSymbol(a)), trace) AS st, st[1] AS leaf,
             arrayExists(s -> s LIKE '%addSamplesToBucketsImpl%', st) AS in_kernel
      FROM system.trace_log JOIN ids USING query_id WHERE trace_type = 'CPU')
SELECT label, count() AS cpu_samples,
  round(100 * countIf(NOT in_kernel AND arrayExists(s -> s LIKE '%AggregateFunctionTimeseriesBase%::add(char*, DB::IColumn const**%', st)) / cpu_samples, 1) AS row_dispatch_pct,
  round(100 * countIf(in_kernel AND leaf LIKE 'DB::AggregateFunctionTimeseriesBase%') / cpu_samples, 1) AS kernel_own_pct,
  round(100 * countIf(in_kernel AND NOT leaf LIKE 'DB::AggregateFunctionTimeseriesBase%') / cpu_samples, 1) AS buffer_append_pct,
  round(100 * countIf(arrayExists(s -> s LIKE '%insertResultInto%', st)) / cpu_samples, 1) AS finalize_pct,
  round(100 * countIf(arrayExists(s -> s LIKE '%MergeTreeRangeReader%' OR s LIKE '%MergeTreeReader%' OR s LIKE '%deserializeBinaryBulk%', st)) / cpu_samples, 1) AS read_pct
FROM t GROUP BY label ORDER BY label FORMAT PrettyCompactMonoBlock" < /dev/null
