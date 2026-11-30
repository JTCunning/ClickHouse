#!/usr/bin/env bash
# gen.sh (from ../batch-pairs/gen.sh, plus TABLE): a default TimeSeries table $TABLE (version 11: recent samples in 15 min bucket rows, samples in 1 h rows) with
# SERIES series of the counter `m` and the gauge `g` (labels job, instance, pod), one sample every 15 s over HOURS hours
# ending at the start of the current hour. Each series scrapes at its own offset within the 15 s interval, as
# Prometheus spreads its targets, so storage-bucket boundaries fall at random points of the grid buckets.
# Writes window.txt (t_start t_end). Usage: gen.sh [tcp port]. Knobs: SERIES=1000 HOURS=24 CH=<binary> T_END=<epoch s>
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${1:-19401}
SERIES=${SERIES:-1000}; HOURS=${HOURS:-24}; TABLE=${TABLE:-ts}
q() { "$CH" client --port "$PORT" "$@" </dev/null; }
T_END=${T_END:-$(q -q "SELECT toUnixTimestamp(toStartOfHour(now()))")}
T_START=$(( T_END - HOURS * 3600 )); N=$(( HOURS * 240 ))
q -q "DROP TABLE IF EXISTS $TABLE SYNC"
q -q "CREATE TABLE $TABLE ENGINE = TimeSeries"
labels="map('job', concat('job', toString(i % 10)), 'instance', concat('host-', toString(intDiv(i, 10)), '.example.com:9100'), 'pod', concat('pod-', toString(i)))"
q --max_insert_threads=1 -q "INSERT INTO $TABLE (metric_name, tags, samples)
SELECT metric, $labels, arrayMap(k -> (toDateTime64($T_START - 15 + k * 15 + (i * 7919 % 15000) / 1000, 3),
       if(metric = 'm', toFloat64(k * (1 + i % 7)), round(sipHash64(i, k) % 100000 / 1000., 3))), range(1, $N + 1))
FROM (SELECT number AS i FROM numbers($SERIES)) ARRAY JOIN ['m', 'g'] AS metric"
q -q "OPTIMIZE TABLE $TABLE FINAL" || true
echo "$T_START $T_END" > "window-$TABLE.txt"
q -q "SELECT replaceRegexpOne(table, '^.inner_id.([a-z_]+).*', '\\\\1') AS t, count() AS parts, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table FORMAT TSV"
