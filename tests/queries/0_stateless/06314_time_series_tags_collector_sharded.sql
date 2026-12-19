-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_sharded;
CREATE TABLE ts_sharded ENGINE = TimeSeries SETTINGS tags_deduplication_cache_size_bytes = 0;

INSERT INTO ts_sharded (metric_name, tags, samples)
SELECT
    'node_cpu_seconds_total' AS metric_name,
    map(
        'region', concat('region-', toString(number % 2)),
        'cluster', concat('cluster-', toString(number % 4)),
        'instance', concat('node-', toString((number / 8)::UInt64)),
        'cpu', toString((number / 8)::UInt64 % 8),
        'mode', arrayElement(['idle', 'user', 'system', 'iowait', 'irq', 'softirq', 'nice', 'steal'], (number % 8) + 1)
    ) AS tags,
    arrayMap(
        step -> (toDateTime64(1000 + step * 30, 3), toFloat64(step * 10 + (number % 8))),
        range(6)
    ) AS samples
FROM numbers(640);

INSERT INTO ts_sharded (metric_name, tags, samples)
SELECT
    'node_cpu_seconds_total' AS metric_name,
    map(
        'region', concat('region-', toString(number % 2)),
        'cluster', concat('cluster-', toString(number % 4)),
        'instance', concat('node-', toString((number / 8)::UInt64)),
        'cpu', toString((number / 8)::UInt64 % 8),
        'mode', arrayElement(['idle', 'user', 'system', 'iowait', 'irq', 'softirq', 'nice', 'steal'], (number % 8) + 1)
    ) AS tags,
    arrayMap(
        step -> (toDateTime64(1180 + step * 30, 3), toFloat64(60 + step * 10 + (number % 8))),
        range(6)
    ) AS samples
FROM numbers(640);

INSERT INTO ts_sharded (metric_name, tags, samples)
SELECT
    'cluster:node_cpu:sum_rate5m' AS metric_name,
    map(
        'region', concat('region-', toString(number % 2)),
        'cluster', concat('cluster-', toString(number))
    ) AS tags,
    [(toDateTime64(1330, 3), toFloat64(4 + number))] AS samples
FROM numbers(4);

SELECT tags, round(value, 4) AS ratio
FROM prometheusQuery(
    ts_sharded,
    'cluster:node_cpu:sum_rate5m / count by (region, cluster) (sum by (instance, cpu, region, cluster) (node_cpu_seconds_total))',
    toDateTime64(1330, 3)
)
ORDER BY tags
SETTINGS max_threads = 8;

SELECT tags, round(value, 4) AS rate_sum
FROM prometheusQuery(
    ts_sharded,
    'sum without (instance, cpu, mode) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))',
    toDateTime64(1330, 3)
)
ORDER BY tags
SETTINGS max_threads = 8;

SELECT count(), round(sum(value), 4)
FROM prometheusQuery(
    ts_sharded,
    'topk(5, sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m])))',
    toDateTime64(1330, 3)
)
SETTINGS max_threads = 8;

DROP TABLE ts_sharded;

SELECT 'duplicate_id_same_tags:';
SELECT count(), uniqExact(timeSeriesIdToGroup(id)), min(timeSeriesIdToTags(id))
FROM
(
    SELECT timeSeriesStoreTags(
        (toUInt64(number % 4), reinterpretAsUUID(toUInt128((number % 4) + 100))),
        CAST(map('env', 'prod', 'tier', toString(number % 4)), 'Map(LowCardinality(String), String)'),
        toLowCardinality('__name__'),
        toLowCardinality('metric_dup')
    ) AS id
    FROM numbers(32)
);

SELECT 'empty_and_null_id:';
SELECT timeSeriesIdToGroup(timeSeriesStoreTags(99::UInt64, []));
SELECT timeSeriesStoreTags(CAST(NULL, 'Nullable(UInt64)'), [('env', 'prod')]);
SELECT timeSeriesStoreTags(CAST(NULL, 'Nullable(UInt64)'), [('', 'prod')]); -- { serverError BAD_ARGUMENTS }

SELECT 'conflicting_id_typed:';
SELECT count()
FROM
(
    SELECT timeSeriesStoreTags(1::UInt64, [('env', if(number = 0, 'prod', 'staging'))]) AS id
    FROM numbers(2)
); -- { serverError BAD_ARGUMENTS }

SELECT 'conflicting_id_generic:';
SELECT count()
FROM
(
    SELECT timeSeriesStoreTags((1::UInt64, 'series_a'), [('env', if(number = 0, 'prod', 'dev'))]) AS id
    FROM numbers(2)
); -- { serverError BAD_ARGUMENTS }

SELECT 'out_of_bounds_group:';
SELECT timeSeriesGroupToTags(999999); -- { serverError BAD_ARGUMENTS }
