#!/usr/bin/env bash
# run.sh: interleaved rounds of dashboard-shaped PromQL range queries on one master server, each raw-sample function
# (rate/increase/delta) next to its twin with a preaggregated bucket state (irate/idelta), same selector, window and grid.
# cases.tsv: label (case:function), table, PromQL, range seconds ending at T_END of window-<table>.txt, step seconds.
# Prints per label: wall and CPU medians (round 1 discarded), median peak memory, and the share of CPU profiler samples
# in appending to the per-bucket buffers (under the bucketing kernel, outside its own code), in the final grid pass
# (insertResultInto), and in the MergeTree read. Env: CH, PORT (19401), ROUNDS (7), MAX_THREADS (2), TAG (fs), PROF (ns)
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${PORT:-19401}
ROUNDS=${ROUNDS:-7}; MT=${MAX_THREADS:-2}; TAG=${TAG:-fs}; PROF=${PROF:-1000000}; DIR=$(cd "$(dirname "$0")" && pwd)
mapfile -t LINES < "${CASES:-$DIR/cases.tsv}"; N=${#LINES[@]}; read -r -a P <<< "${PORTS:-$PORT}"; NP=${#P[@]}
if [ "${HASH:-0}" = 1 ]; then
  for line in "${LINES[@]}"; do
    IFS=$'\t' read -r label table expr span step <<< "$line"; read -r _ T_END < "$DIR/window-$table.txt"
    for p in "${P[@]}"; do
      out=$("$CH" client --port "$p" --max_threads "$MT" -q "SELECT arraySort(tags) AS t, arrayMap(s -> (s.1, round(s.2, 6)), samples)
        FROM prometheusQueryRange('$table', '$expr', $((T_END - span)), $T_END, $step) ORDER BY t FORMAT TSV" < /dev/null)
      echo "$label port=$p rows=$(printf '%s' "$out" | grep -c '' ) md5=$(printf '%s\n' "$out" | md5sum | cut -c1-32)"
    done
  done; exit 0
fi
for r in $(seq 1 "$ROUNDS"); do
  for k in $(seq 0 $((N - 1))); do
    IFS=$'\t' read -r label table expr span step <<< "${LINES[$(( (r + k) % N ))]}"
    read -r _ T_END < "$DIR/window-$table.txt"
    for j in $(seq 0 $((NP - 1))); do
      p=${P[$(( (r + k + j) % NP ))]}
      "$CH" client --port "$p" --max_threads "$MT" --use_query_condition_cache 0 \
        --query_profiler_cpu_time_period_ns "$PROF" --query_profiler_real_time_period_ns 0 --log_comment "$TAG|$label|$r" \
        -q "SELECT * FROM prometheusQueryRange('$table', '$expr', $((T_END - span)), $T_END, $step) FORMAT Null" < /dev/null
    done
  done
done
for p in "${P[@]}"; do
[ "$NP" -gt 1 ] && echo "server on port $p ($("$CH" client --port "$p" -q "SELECT version() || ' ' || substring((SELECT value FROM system.build_options WHERE name = 'GIT_HASH'), 1, 12)" < /dev/null))"
"$CH" client --port "$p" -q "SYSTEM FLUSH LOGS" < /dev/null
"$CH" client --port "$p" --allow_introspection_functions 1 -q "
WITH q AS (SELECT query_id, splitByChar('|', log_comment)[2] AS label, query_duration_ms AS wall_ms,
             ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu_us, memory_usage AS mem
           FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(log_comment, '$TAG|')
             AND toInt32(splitByChar('|', log_comment)[3]) > 1),
t AS (SELECT query_id, count() AS n, countIf(in_kernel AND NOT leaf LIKE 'DB::AggregateFunctionTimeseriesBase%') AS append,
        countIf(arrayExists(s -> s LIKE '%insertResultInto%', st)) AS fin,
        countIf(arrayExists(s -> s LIKE '%MergeTreeRangeReader%' OR s LIKE '%MergeTreeReader%' OR s LIKE '%deserializeBinaryBulk%', st)) AS rd
      FROM (SELECT query_id, arrayMap(a -> demangle(addressToSymbol(a)), trace) AS st, st[1] AS leaf,
                   arrayExists(s -> s LIKE '%addSamplesToBucketsImpl%', st) AS in_kernel
            FROM system.trace_log WHERE trace_type = 'CPU' AND query_id IN (SELECT query_id FROM q)) GROUP BY query_id)
SELECT label, count() AS runs, median(wall_ms) AS wall_med, min(wall_ms) AS wall_min, max(wall_ms) AS wall_max,
  round(median(cpu_us) / 1000) AS cpu_ms, round(median(mem) / 1048576, 1) AS peak_mib,
  round(100 * sum(append) / greatest(sum(n), 1), 1) AS append_pct, round(100 * sum(fin) / greatest(sum(n), 1), 1) AS final_pct,
  round(100 * sum(rd) / greatest(sum(n), 1), 1) AS read_pct
FROM q LEFT JOIN t USING query_id GROUP BY label ORDER BY label FORMAT PrettyCompactMonoBlock" < /dev/null
done
echo "(round 1 discarded as warm-up; max_threads=$MT; use_query_condition_cache=0; profiler period ${PROF} ns)"
