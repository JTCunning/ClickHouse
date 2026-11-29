#!/usr/bin/env bash
# prof.sh: interleaved rounds of dashboard-shaped PromQL range queries (cases.tsv: label, PromQL, range seconds
# ending at T_END of window.txt, step seconds, extra settings) on one server, with the CPU profiler on.
# Prints per case: wall and CPU medians (round 1 discarded) and the inclusive share of CPU profiler samples in
# the per-row add path of timeSeries*ToGrid (the frames named below), the batch kernel, and the whole aggregation.
# Env: CH, PORT (19401), ROUNDS (7), MAX_THREADS (2), TAG, PROF (CPU profiler period ns, default 1000000), CASES (file)
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${PORT:-19401}
ROUNDS=${ROUNDS:-7}; MT=${MAX_THREADS:-2}; TAG=${TAG:-bp}; PROF=${PROF:-1000000}; DIR=$(cd "$(dirname "$0")" && pwd)
read -r T_START T_END < "$DIR/window.txt"
mapfile -t LINES < "${CASES:-$DIR/cases.tsv}"; N=${#LINES[@]}
for r in $(seq 1 "$ROUNDS"); do
  for k in $(seq 0 $((N - 1))); do
    IFS=$'\t' read -r label expr span step extra <<< "${LINES[$(( (r + k) % N ))]}"
    "$CH" client --port "$PORT" --max_threads "$MT" --use_query_condition_cache 0 \
      --query_profiler_cpu_time_period_ns "$PROF" --query_profiler_real_time_period_ns 0 \
      --log_comment "$TAG:$label:$r" \
      -q "SELECT * FROM prometheusQueryRange('ts', '$expr', $((T_END - span)), $T_END, $step) FORMAT Null SETTINGS ${extra:-max_threads=$MT}" < /dev/null
  done
done
"$CH" client --port "$PORT" -q "SYSTEM FLUSH LOGS" < /dev/null
"$CH" client --port "$PORT" --allow_introspection_functions 1 -q "
WITH q AS (SELECT query_id, splitByChar(':', log_comment)[2] AS label,
             query_duration_ms AS wall_ms, ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu_us
           FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(log_comment, '$TAG:')
             AND toInt32(splitByChar(':', log_comment)[3]) > 1),
t AS (SELECT query_id, count() AS samples,
        countIf(arrayExists(s -> s LIKE '%AggregateFunctionTimeseriesBase%::add(char*, DB::IColumn const**%', st)) AS in_rowadd,
        countIf(arrayExists(s -> s LIKE '%addSamplesToBucketsImpl%', st)) AS in_kernel,
        countIf(arrayExists(s -> s LIKE '%Aggregator::execute%' OR s LIKE '%Aggregator::executeOnBlock%', st)) AS in_agg
      FROM (SELECT query_id, arrayMap(a -> demangle(addressToSymbol(a)), trace) AS st FROM system.trace_log
            WHERE trace_type = 'CPU' AND query_id IN (SELECT query_id FROM q)) GROUP BY query_id)
SELECT label, count() AS n, median(wall_ms) AS wall_med_ms, min(wall_ms) AS wall_min, max(wall_ms) AS wall_max,
  round(median(cpu_us) / 1000, 1) AS cpu_med_ms, sum(samples) AS prof_samples,
  round(100 * sum(in_rowadd) / greatest(sum(samples), 1), 1) AS rowadd_pct,
  round(100 * sum(in_kernel) / greatest(sum(samples), 1), 1) AS kernel_pct,
  round(100 * sum(in_agg) / greatest(sum(samples), 1), 1) AS agg_pct
FROM q LEFT JOIN t USING query_id GROUP BY label ORDER BY label
FORMAT PrettyCompactMonoBlock" < /dev/null
echo "(round 1 discarded as warm-up; max_threads=$MT; profiler period ${PROF} ns)"
