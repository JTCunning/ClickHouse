#!/usr/bin/env bash
# emulate.sh: the per-row cost of the array_of_pairs path of timeSeries*ToGrid on master, by subtraction.
# The same samples are fed to timeSeriesRateToGrid ... GROUP BY id twice: as the bucket rows of the recent samples
# table (15 min buckets = 60 samples per row, rows of a series contiguous) and as one row per series (what a
# batched addBatch would see for a run of rows of one series). max(length(samples)) over the same rows (the control)
# gives the Aggregator's own per-row cost (key hashing) and the cost of handing the samples column over, which a
# branch can't remove. Memory tables, so reading costs ~nothing.
# Env: CH, PORT (19401), ROUNDS (9), MT (1), TAG (em, log_comment prefix: use a new one per run), PROF (CPU profiler period ns, 0 = off). Usage: emulate.sh setup | run
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${PORT:-19401}; ROUNDS=${ROUNDS:-9}; MT=${MT:-1}
DIR=$(cd "$(dirname "$0")" && pwd); read -r T_START T_END < "$DIR/window.txt"
q() { "$CH" client --port "$PORT" "$@" </dev/null; }
RS=$(q -q "SELECT name FROM system.tables WHERE database = 'default' AND name LIKE '.inner_id.recentsamples%'")
TG=$(q -q "SELECT name FROM system.tables WHERE database = 'default' AND name LIKE '.inner_id.tags%'")
ONLY_M="id IN (SELECT id FROM \`$TG\` WHERE metric_name = 'm')"   # the counter, as rate(m[...]) reads it
if [ "$1" = setup ]; then
  for w in d24:$T_START h1:$((T_END - 3900)); do
    n=${w%%:*} lo=${w#*:}
    q -q "DROP TABLE IF EXISTS mem_r_$n; DROP TABLE IF EXISTS mem_1_$n" --multiquery
    q -q "CREATE TABLE mem_r_$n (id UInt64, samples Array(Tuple(DateTime64(3), Float64))) ENGINE = Memory"
    q -q "CREATE TABLE mem_1_$n (id UInt64, samples Array(Tuple(DateTime64(3), Float64))) ENGINE = Memory"
    q --max_threads 1 --max_insert_threads 1 -q "INSERT INTO mem_r_$n SELECT sipHash64(id), samples FROM \`$RS\` FINAL
      WHERE bucket >= toDateTime64($lo, 3) - INTERVAL 15 MINUTE AND $ONLY_M ORDER BY id, bucket"
    q --max_threads 1 --max_insert_threads 1 -q "INSERT INTO mem_1_$n SELECT id, arraySort(x -> x.1, arrayFlatten(groupArray(samples)))
      FROM mem_r_$n GROUP BY id ORDER BY id"
  done
  # The main samples table (1 h buckets = 240 samples per row): what queries longer than the recent samples TTL read.
  MS=$(q -q "SELECT name FROM system.tables WHERE database = 'default' AND name LIKE '.inner_id.samples%'")
  q -q "DROP TABLE IF EXISTS mem_m_d24"
  q -q "CREATE TABLE mem_m_d24 (id UInt64, samples Array(Tuple(DateTime64(3), Float64))) ENGINE = Memory"
  q --max_threads 1 --max_insert_threads 1 -q "INSERT INTO mem_m_d24 SELECT sipHash64(id), samples FROM \`$MS\` FINAL WHERE $ONLY_M ORDER BY id, bucket"
  q -q "SELECT name, total_rows, formatReadableSize(total_bytes) FROM system.tables WHERE name LIKE 'mem_%' ORDER BY name FORMAT TSV"
  exit 0
fi
# label | rows table | series table | start | step | window (seconds). Rows tables: r = recent samples (15 min rows),
# m = main samples (1 h rows); 1 = one row per series. 615 s = Grafana's $__rate_interval at a 10 min step, 15 s scrape.
CASES=("D24_2m|r_d24|1_d24|$T_START|120|300" "D24_10m|r_d24|1_d24|$T_START|600|300" "D24_10m_ri|r_d24|1_d24|$T_START|600|615"
       "H1_15s|r_h1|1_h1|$((T_END - 3600))|15|300" "M24_10m|m_d24|1_d24|$T_START|600|300" "M24_2m|m_d24|1_d24|$T_START|120|300")
CASES=(${ONLY_CASES:-${CASES[@]}})
for r in $(seq 1 "$ROUNDS"); do
  for k in "${!CASES[@]}"; do
    IFS='|' read -r label tr t1 s step win <<< "${CASES[$(( (r + k) % ${#CASES[@]} ))]}"
    for v in r 1; do t=$([ $v = r ] && echo "$tr" || echo "$t1"); for f in grid ctl; do
      if [ $f = grid ]; then expr="timeSeriesRateToGrid(toDateTime64($s, 3), toDateTime64($T_END, 3), $step, $win)(samples)"; else expr="max(length(samples))"; fi
      q --max_threads "$MT" --query_profiler_cpu_time_period_ns "${PROF:-0}" --query_profiler_real_time_period_ns 0 --log_comment "${TAG:-em}:$label:$v:$f:$r" -q "SELECT id, $expr FROM mem_$t GROUP BY id FORMAT Null"
    done; done
  done
done
q -q "SYSTEM FLUSH LOGS"
q -q "
WITH x AS (SELECT splitByChar(':', log_comment) AS p, p[2] AS label, p[3] AS v, p[4] AS f, toInt32(p[5]) AS r,
                  ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu, query_duration_ms AS ms
           FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(log_comment, '${TAG:-em}:') AND toInt32(p[5]) > 1),
y AS (SELECT label, r, sumIf(cpu, v = 'r' AND f = 'grid') - sumIf(cpu, v = 'r' AND f = 'ctl') AS grid_rows_us,
             sumIf(cpu, v = '1' AND f = 'grid') - sumIf(cpu, v = '1' AND f = 'ctl') AS grid_series_us,
             sumIf(cpu, v = 'r' AND f = 'grid') AS q_rows_us
      FROM x GROUP BY label, r)
SELECT label, count() AS rounds, round(median(q_rows_us) / 1000, 1) AS query_rows_ms,
  round(median(grid_rows_us) / 1000, 1) AS togrid_rows_ms, round(median(grid_series_us) / 1000, 1) AS togrid_series_ms,
  round(median(grid_rows_us - grid_series_us) / 1000, 1) AS per_row_cost_ms,
  round(min(grid_rows_us - grid_series_us) / 1000, 1) AS d_min, round(max(grid_rows_us - grid_series_us) / 1000, 1) AS d_max,
  round(100 * median((grid_rows_us - grid_series_us) / q_rows_us), 1) AS pct_of_query
FROM y GROUP BY label ORDER BY label FORMAT PrettyCompactMonoBlock"
echo "(CPU = OSCPUVirtualTimeMicroseconds; round 1 discarded; max_threads=$MT)"
