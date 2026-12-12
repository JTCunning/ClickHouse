#!/usr/bin/env bash

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ch="${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table=1"

echo "--- 1. Default v15 schema and inner tables"
$ch -q "CREATE TABLE ts_v15 ENGINE = TimeSeries"
$ch -q "
    SELECT replaceRegexpOne(name, '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$', '<uuid>') AS tbl
    FROM system.tables
    WHERE database = currentDatabase() AND (name = 'ts_v15' OR owner_table = 'ts_v15')
    ORDER BY tbl
"
$ch -q "
    SELECT name, type
    FROM system.columns
    WHERE database = currentDatabase() AND table LIKE '.inner_id.samples.%'
      AND table IN (SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_v15')
    ORDER BY position
"

echo "--- 2. Ingest tier routing and per-tier index granularity (marks)"
$ch -q "
    INSERT INTO ts_v15 (metric_name, tags, samples)
    SELECT
        'http_requests_total',
        map('job', 'api', 'pod', toString(number)),
        [(now() - INTERVAL 2 HOUR, toFloat64(number))]
    FROM numbers(300)
"
$ch -q "
    INSERT INTO ts_v15 (metric_name, tags, samples)
    SELECT
        'http_requests_total',
        map('job', 'api', 'pod', toString(number)),
        [('2025-05-10 01:00:00'::DateTime64(3, 'UTC'), toFloat64(number))]
    FROM numbers(300)
"
v15_samples=$($ch -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_v15' AND name LIKE '.inner_id.samples.%'")
$ch -q "OPTIMIZE TABLE \`${v15_samples}\` FINAL"
$ch -q "
    SELECT substring(partition_id, 1, 2) AS tier_prefix, count() AS parts, sum(rows) AS total_rows, sum(marks) AS total_marks
    FROM system.parts
    WHERE database = currentDatabase() AND table = '${v15_samples}' AND active AND rows > 0
    GROUP BY tier_prefix
    ORDER BY tier_prefix
"
$ch -q "DROP TABLE ts_v15"

echo "--- 3. Cross-partition compaction 0 -> 1 -> 2, per-tier marks, pruning, and restart"
$ch -q "
    CREATE TABLE ts_compact ENGINE = TimeSeries
    SETTINGS samples_partition_tiers = '36500d:1h:128:131072,36500d:1d:256:262144,inf:1mo:512:524288'
"
samples_tbl=$($ch -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_compact' AND name LIKE '.inner_id.samples.%'")

$ch -q "
    INSERT INTO ts_compact (metric_name, tags, samples)
    SELECT
        'cpu_seconds_total',
        map('host', 'h' || toString(number)),
        [
            ('2025-06-10 00:10:00'::DateTime64(3, 'UTC'), toFloat64(number)),
            ('2025-06-10 05:20:00'::DateTime64(3, 'UTC'), toFloat64(number + 1000))
        ]
    FROM numbers(200)
"
$ch -q "
    INSERT INTO ts_compact (metric_name, tags, samples)
    SELECT
        'cpu_seconds_total',
        map('host', 'h' || toString(number)),
        [('2025-06-15 12:30:00'::DateTime64(3, 'UTC'), toFloat64(number + 2000))]
    FROM numbers(200)
"

$ch -q "
    SELECT partition_id, rows, marks
    FROM system.parts
    WHERE database = currentDatabase() AND table = '${samples_tbl}' AND active AND rows > 0
    ORDER BY partition_id
"

before_final=$($ch -q "SELECT tags['host'] AS h, samples FROM ts_compact FINAL ORDER BY h, samples[1].1")
before_promql=$($ch -q "
    SELECT tags['host'] AS h, samples
    FROM prometheusQueryRange(currentDatabase(), 'ts_compact', 'cpu_seconds_total', '2025-06-10 00:00:00'::DateTime64(3, 'UTC'), '2025-06-16 00:00:00'::DateTime64(3, 'UTC'), 21600)
    ORDER BY h
")

# Compact Tier 0 -> Tier 1 only (whole-month gate holds Tier 1 at 36500d).
$ch -q "ALTER TABLE \`${samples_tbl}\` MODIFY SETTING partition_tier_rollup_policy = '24h:1h:128:131072,36500d:1d:256:262144,inf:1mo:512:524288'"
$ch -q "OPTIMIZE TABLE \`${samples_tbl}\` FINAL"

$ch -q "
    SELECT partition_id, rows, marks
    FROM system.parts
    WHERE database = currentDatabase() AND table = '${samples_tbl}' AND active AND rows > 0
    ORDER BY partition_id
"

# Verify minmax_bucket.idx prunes 1-20250615 when querying only 2025-06-10.
qid="prune_${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}"
$ch --enable_parallel_replicas=0 --query_id="${qid}" -q "
    SELECT count()
    FROM prometheusQuery(currentDatabase(), 'ts_compact', 'cpu_seconds_total', '2025-06-10 05:30:00'::DateTime64(3, 'UTC'))
" >/dev/null
$ch --enable_parallel_replicas=0 -q "SYSTEM FLUSH LOGS query_log"
$ch --enable_parallel_replicas=0 -q "
    SELECT ProfileEvents['SelectedParts']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${qid}' AND type = 'QueryFinish'
"

# Compact Tier 1 -> Tier 2 (whole closed month 202506 > 7d old).
$ch -q "ALTER TABLE \`${samples_tbl}\` MODIFY SETTING partition_tier_rollup_policy = '24h:1h:128:131072,7d:1d:256:262144,inf:1mo:512:524288'"
$ch -q "OPTIMIZE TABLE \`${samples_tbl}\` FINAL"

$ch -q "
    SELECT partition_id, rows, marks
    FROM system.parts
    WHERE database = currentDatabase() AND table = '${samples_tbl}' AND active AND rows > 0
    ORDER BY partition_id
"

# Reload from disk to verify loadPartitionAndMinMaxIndex and per-tier granularity restoration.
$ch -q "DETACH TABLE ts_compact"
$ch -q "ATTACH TABLE ts_compact"
samples_tbl=$($ch -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_compact' AND name LIKE '.inner_id.samples.%'")
$ch -q "
    SELECT partition_id, rows, marks
    FROM system.parts
    WHERE database = currentDatabase() AND table = '${samples_tbl}' AND active AND rows > 0
    ORDER BY partition_id
"

after_final=$($ch -q "SELECT tags['host'] AS h, samples FROM ts_compact FINAL ORDER BY h, samples[1].1")
after_promql=$($ch -q "
    SELECT tags['host'] AS h, samples
    FROM prometheusQueryRange(currentDatabase(), 'ts_compact', 'cpu_seconds_total', '2025-06-10 00:00:00'::DateTime64(3, 'UTC'), '2025-06-16 00:00:00'::DateTime64(3, 'UTC'), 21600)
    ORDER BY h
")

[[ "${before_final}" == "${after_final}" ]] && echo "SELECT FINAL parity: ok" || echo "SELECT FINAL mismatch"
[[ "${before_promql}" == "${after_promql}" ]] && echo "PromQL parity: ok" || echo "PromQL mismatch"

$ch -q "DROP TABLE ts_compact"

echo "--- 4. ReplicatedAggregatingMergeTree COALESCE_PARTITIONS and Keeper cleanup"
zk_prefix="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_ts_prog_${RANDOM}"
$ch -q "
    CREATE TABLE ts_r1 ENGINE = TimeSeries
    SETTINGS samples_partition_tiers = '36500d:1h:128:131072,36500d:1d:256:262144,inf:1mo:512:524288'
    SAMPLES INNER ENGINE = ReplicatedAggregatingMergeTree('${zk_prefix}_samples', 'r1') SETTINGS delay_merges_after_startup_seconds = 0
    TAGS INNER ENGINE = ReplicatedReplacingMergeTree('${zk_prefix}_tags', 'r1')
    METRIC FAMILIES INNER ENGINE = ReplicatedReplacingMergeTree('${zk_prefix}_mf', 'r1')
"
$ch -q "
    CREATE TABLE ts_r2 ENGINE = TimeSeries
    SETTINGS samples_partition_tiers = '36500d:1h:128:131072,36500d:1d:256:262144,inf:1mo:512:524288'
    SAMPLES INNER ENGINE = ReplicatedAggregatingMergeTree('${zk_prefix}_samples', 'r2') SETTINGS delay_merges_after_startup_seconds = 0
    TAGS INNER ENGINE = ReplicatedReplacingMergeTree('${zk_prefix}_tags', 'r2')
    METRIC FAMILIES INNER ENGINE = ReplicatedReplacingMergeTree('${zk_prefix}_mf', 'r2')
"

r1_samples=$($ch -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_r1' AND name LIKE '.inner_id.samples.%'")
r2_samples=$($ch -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND owner_table = 'ts_r2' AND name LIKE '.inner_id.samples.%'")

$ch -q "
    INSERT INTO ts_r1 (metric_name, tags, samples)
    SELECT
        'mem_bytes',
        map('pod', 'p' || toString(number)),
        [
            ('2025-07-02 01:00:00'::DateTime64(3, 'UTC'), toFloat64(number)),
            ('2025-07-02 04:00:00'::DateTime64(3, 'UTC'), toFloat64(number + 10)),
            ('2025-07-09 08:00:00'::DateTime64(3, 'UTC'), toFloat64(number + 20))
        ]
    FROM numbers(150)
"
$ch -q "SYSTEM SYNC REPLICA \`${r2_samples}\`"

$ch -q "ALTER TABLE \`${r1_samples}\` MODIFY SETTING partition_tier_rollup_policy = '24h:1h:128:131072,7d:1d:256:262144,inf:1mo:512:524288'"
$ch -q "ALTER TABLE \`${r2_samples}\` MODIFY SETTING partition_tier_rollup_policy = '24h:1h:128:131072,7d:1d:256:262144,inf:1mo:512:524288'"
$ch -q "OPTIMIZE TABLE \`${r1_samples}\` FINAL"
$ch -q "SYSTEM SYNC REPLICA \`${r2_samples}\`"

$ch -q "
    SELECT * FROM (
        SELECT 'r1' AS rep, partition_id, rows, marks
        FROM system.parts
        WHERE database = currentDatabase() AND table = '${r1_samples}' AND active AND rows > 0
        UNION ALL
        SELECT 'r2' AS rep, partition_id, rows, marks
        FROM system.parts
        WHERE database = currentDatabase() AND table = '${r2_samples}' AND active AND rows > 0
    )
    ORDER BY rep, partition_id
"
$ch --enable_parallel_replicas=0 -q "
    SELECT count()
    FROM system.zookeeper
    WHERE path = '${zk_prefix}_samples/block_numbers' AND name LIKE '0-%'
"

$ch -q "DROP TABLE ts_r1 SYNC"
$ch -q "DROP TABLE ts_r2 SYNC"
