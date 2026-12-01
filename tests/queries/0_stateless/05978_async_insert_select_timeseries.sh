#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_time_series_table=1 --enable_time_series_aggregate_functions=1"

PINNED_SETTINGS="async_insert = 1, async_insert_select_as_async_insert = 1, parallel_distributed_insert_select = 0, max_threads = 1, max_insert_threads = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 1, async_insert_busy_timeout_max_ms = 1"

wait_for_async_log()
{
    local query_id="$1"
    local reached=0
    for _ in $(seq 1 60); do
        ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS asynchronous_insert_log, query_log"
        reached=$(${CLICKHOUSE_CLIENT} -q "
            SELECT count() >= 1
            FROM system.asynchronous_insert_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600
              AND database = currentDatabase()
              AND query_id = '${query_id}'
        ")
        [ "$reached" = 1 ] && break
        sleep 0.2
    done
    echo "$reached"
}

${CLICKHOUSE_CLIENT} --enable_time_series_table=1 -q "
    DROP TABLE IF EXISTS ts_async_sel;
    CREATE TABLE ts_async_sel ENGINE = TimeSeries;
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SETTINGS async_insert = 0
    VALUES
        ('metric_a', {'job': 'app', 'instance': 'i1'}, [(toDateTime64('2025-01-01 00:01:00', 3), 10.0)]),
        ('metric_a', {'job': 'app', 'instance': 'i2'}, [(toDateTime64('2025-01-01 00:01:00', 3), 20.0)]),
        ('metric_a', {'job': 'app', 'instance': 'i3'}, [(toDateTime64('2025-01-01 00:01:00', 3), 30.0)]);
"

# Case 1: self-reading recording rule INSERT ... SELECT with wait_for_async_insert = 1 and 0.
echo "case1_wait1"
QID_WAIT1="${CLICKHOUSE_DATABASE}_ts_wait1"
${CLICKHOUSE_CLIENT} --query_id="${QID_WAIT1}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_wait1',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value * 2)]
    FROM prometheusQuery(ts_async_sel, 'metric_a', '2025-01-01 00:01:00')
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 1
"
${CLICKHOUSE_CLIENT} -q "
    SELECT count(), sum(value)
    FROM prometheusQuery(ts_async_sel, 'rule_wait1', '2025-01-01 00:01:00')
"
wait_for_async_log "${QID_WAIT1}" >/dev/null
${CLICKHOUSE_CLIENT} -q "
    SELECT status, data_kind
    FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND database = currentDatabase()
      AND query_id = '${QID_WAIT1}'
"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() >= 1
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND type = 'QueryFinish'
      AND ProfileEvents['AsyncInsertFlush'] >= 1
      AND query_id IN (
          SELECT flush_query_id
          FROM system.asynchronous_insert_log
          WHERE event_date >= yesterday() AND event_time >= now() - 600
            AND database = currentDatabase()
            AND query_id = '${QID_WAIT1}'
      )
"

echo "case1_wait0"
QID_WAIT0="${CLICKHOUSE_DATABASE}_ts_wait0"
${CLICKHOUSE_CLIENT} --query_id="${QID_WAIT0}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_wait0',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value * 3)]
    FROM prometheusQuery(ts_async_sel, 'metric_a', '2025-01-01 00:01:00')
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 0
"
wait_for_async_log "${QID_WAIT0}"
${CLICKHOUSE_CLIENT} -q "
    SELECT count(), sum(value)
    FROM prometheusQuery(ts_async_sel, 'rule_wait0', '2025-01-01 00:01:00')
"

# Case 2: distinct recording rules coalesce into one async insert flush.
echo "case2_coalesce"
QID_BATCH_A="${CLICKHOUSE_DATABASE}_ts_batch_a"
QID_BATCH_B="${CLICKHOUSE_DATABASE}_ts_batch_b"
COALESCE_SETTINGS="async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 0, parallel_distributed_insert_select = 0, max_threads = 1, max_insert_threads = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 600000, async_insert_busy_timeout_max_ms = 600000"

${CLICKHOUSE_CLIENT} --query_id="${QID_BATCH_A}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_batch_a',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value + 1)]
    FROM prometheusQuery(ts_async_sel, 'metric_a', '2025-01-01 00:01:00')
    SETTINGS ${COALESCE_SETTINGS}, log_comment = 'rule_batch_a'
"
${CLICKHOUSE_CLIENT} --query_id="${QID_BATCH_B}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_batch_b',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value + 2)]
    FROM prometheusQuery(ts_async_sel, 'metric_a{instance!=\"i3\"}', '2025-01-01 00:01:00')
    SETTINGS ${COALESCE_SETTINGS}, log_comment = 'rule_batch_b'
"
for _ in $(seq 1 60); do
    pending=$(${CLICKHOUSE_CLIENT} -q "
        SELECT sum(length(entries.query_id))
        FROM system.asynchronous_inserts
        WHERE database = currentDatabase() AND table = 'ts_async_sel'
    ")
    [ "${pending:-0}" -ge 2 ] && break
    sleep 0.1
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE ts_async_sel"
wait_for_async_log "${QID_BATCH_A}" >/dev/null
wait_for_async_log "${QID_BATCH_B}" >/dev/null
${CLICKHOUSE_CLIENT} -q "
    SELECT count(), uniqExact(flush_query_id)
    FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND database = currentDatabase()
      AND query_id IN ('${QID_BATCH_A}', '${QID_BATCH_B}')
      AND status = 'Ok'
"
${CLICKHOUSE_CLIENT} -q "
    SELECT count(), sum(value)
    FROM prometheusQuery(ts_async_sel, '{__name__=~\"rule_batch_.*\"}', '2025-01-01 00:01:00')
"

# Case 3: multi-chunk SELECT below vs above async_insert_max_data_size.
echo "case3_multichunk"
QID_MULTI_ASYNC="${CLICKHOUSE_DATABASE}_ts_multi_async"
QID_MULTI_SYNC="${CLICKHOUSE_DATABASE}_ts_multi_sync"
MULTI_SETTINGS="async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 1, parallel_distributed_insert_select = 0, optimize_trivial_insert_select = 0, max_threads = 4, max_insert_threads = 1, max_block_size = 2, preferred_block_size_bytes = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 1, async_insert_busy_timeout_max_ms = 1"

${CLICKHOUSE_CLIENT} --query_id="${QID_MULTI_ASYNC}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_multi_async',
        map('k', toString(number)),
        [(toDateTime64('2025-01-01 00:02:00', 3), toFloat64(number))]
    FROM numbers(20)
    SETTINGS ${MULTI_SETTINGS}, async_insert_max_data_size = 1048576
"
${CLICKHOUSE_CLIENT} --query_id="${QID_MULTI_SYNC}" -q "
    INSERT INTO ts_async_sel (metric_name, tags, samples)
    SELECT
        'rule_multi_sync',
        map('k', toString(number)),
        [(toDateTime64('2025-01-01 00:02:00', 3), toFloat64(number))]
    FROM numbers(20)
    SETTINGS ${MULTI_SETTINGS}, async_insert_max_data_size = 64
"
wait_for_async_log "${QID_MULTI_ASYNC}"
${CLICKHOUSE_CLIENT} -q "
    SELECT count()
    FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND database = currentDatabase()
      AND query_id = '${QID_MULTI_SYNC}'
"
${CLICKHOUSE_CLIENT} -q "
    SELECT
        (SELECT count() FROM prometheusQuery(ts_async_sel, 'rule_multi_async', '2025-01-01 00:02:00')),
        (SELECT count() FROM prometheusQuery(ts_async_sel, 'rule_multi_sync', '2025-01-01 00:02:00'))
"

# Case 4: concurrent ALTER / TRUNCATE / DROP against self-reading async INSERT ... SELECT.
echo "case4_ddl_race"
${CLICKHOUSE_CLIENT} --enable_time_series_table=1 -q "
    DROP TABLE IF EXISTS ts_ddl_race;
    CREATE TABLE ts_ddl_race ENGINE = TimeSeries;
    INSERT INTO ts_ddl_race (metric_name, tags, samples)
    SETTINGS async_insert = 0
    SELECT
        'metric_ddl',
        map('k', toString(number)),
        [(toDateTime64('2025-01-01 00:01:00', 3), toFloat64(number))]
    FROM numbers(10);
"

QID_ALTER="${CLICKHOUSE_DATABASE}_ts_ddl_alter"
${CLICKHOUSE_CLIENT} --query_id="${QID_ALTER}" -q "
    INSERT INTO ts_ddl_race (metric_name, tags, samples)
    SELECT
        'rule_ddl_alter',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value)]
    FROM prometheusQuery(ts_ddl_race, 'metric_ddl', '2025-01-01 00:01:00')
    WHERE sleepEachRow(0.05) = 0
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 1, function_sleep_max_microseconds_per_block = 3000000
" &
PID_ALTER=$!
wait_for_query_to_start "${QID_ALTER}" 30 "${PID_ALTER}"
${CLICKHOUSE_CLIENT} --lock_acquire_timeout=10 -q "
    ALTER TABLE ts_ddl_race MODIFY SETTING tags_deduplication_cache_size_bytes = 1048576
"
wait "${PID_ALTER}"
wait_for_async_log "${QID_ALTER}"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() FROM prometheusQuery(ts_ddl_race, 'rule_ddl_alter', '2025-01-01 00:01:00')
"

QID_TRUNC="${CLICKHOUSE_DATABASE}_ts_ddl_trunc"
${CLICKHOUSE_CLIENT} --query_id="${QID_TRUNC}" -q "
    INSERT INTO ts_ddl_race (metric_name, tags, samples)
    SELECT
        'rule_ddl_trunc',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value)]
    FROM prometheusQuery(ts_ddl_race, 'metric_ddl', '2025-01-01 00:01:00')
    WHERE sleepEachRow(0.05) = 0
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 1, function_sleep_max_microseconds_per_block = 3000000
" &
PID_TRUNC=$!
wait_for_query_to_start "${QID_TRUNC}" 30 "${PID_TRUNC}"
${CLICKHOUSE_CLIENT} --lock_acquire_timeout=10 -q "TRUNCATE TABLE ts_ddl_race"
wait "${PID_TRUNC}"
echo "truncate_ok"

${CLICKHOUSE_CLIENT} -q "
    INSERT INTO ts_ddl_race (metric_name, tags, samples)
    SETTINGS async_insert = 0
    SELECT
        'metric_ddl',
        map('k', toString(number)),
        [(toDateTime64('2025-01-01 00:01:00', 3), toFloat64(number))]
    FROM numbers(10);
"
QID_DROP="${CLICKHOUSE_DATABASE}_ts_ddl_drop"
${CLICKHOUSE_CLIENT} --query_id="${QID_DROP}" -q "
    INSERT INTO ts_ddl_race (metric_name, tags, samples)
    SELECT
        'rule_ddl_drop',
        mapFilter((k, v) -> k != '__name__', CAST(tags, 'Map(String, String)')),
        [(timestamp, value)]
    FROM prometheusQuery(ts_ddl_race, 'metric_ddl', '2025-01-01 00:01:00')
    WHERE sleepEachRow(0.05) = 0
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 1, function_sleep_max_microseconds_per_block = 3000000
" >/dev/null 2>&1 &
PID_DROP=$!
wait_for_query_to_start "${QID_DROP}" 30 "${PID_DROP}"
${CLICKHOUSE_CLIENT} --lock_acquire_timeout=10 -q "DROP TABLE ts_ddl_race"
wait "${PID_DROP}" || true
echo "drop_ok"

# Case 5: TimeSeries with a non-MergeTree inner target stays synchronous.
echo "case5_non_mergetree"
${CLICKHOUSE_CLIENT} --enable_time_series_table=1 -q "
    DROP TABLE IF EXISTS ts_mem_tags;
    CREATE TABLE ts_mem_tags ENGINE = TimeSeries TAGS INNER ENGINE = Memory;
"
QID_MEM="${CLICKHOUSE_DATABASE}_ts_mem"
${CLICKHOUSE_CLIENT} --query_id="${QID_MEM}" -q "
    INSERT INTO ts_mem_tags (metric_name, tags, samples)
    SELECT
        'rule_mem',
        map('k', toString(number)),
        [(toDateTime64('2025-01-01 00:01:00', 3), toFloat64(number))]
    FROM numbers(3)
    SETTINGS ${PINNED_SETTINGS}, wait_for_async_insert = 1
"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS asynchronous_insert_log"
${CLICKHOUSE_CLIENT} -q "
    SELECT count()
    FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
      AND database = currentDatabase()
      AND query_id = '${QID_MEM}'
"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() FROM prometheusQuery(ts_mem_tags, 'rule_mem', '2025-01-01 00:01:00')
"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ts_mem_tags; DROP TABLE ts_async_sel;"
