-- Verify cache-gated hash-ramped next-bucket prefill and two-bucket deduplication cache retention.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts, ts_v13, ts_cap, ts_v12, ts_bad;

-- Use MergeTree for the inner tags table so row counts reflect exact writes without background merges.
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 0
TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

SELECT '-- one-shot cold insert near 23:59 UTC does not prefill the next bucket';
INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-01 23:59:59', 3, 'UTC'), 1.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- warm insert before the 1h prefill window writes nothing';
INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-01 22:59:59', 3, 'UTC'), 2.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- warm insert at midpoint of prefill window prefills a strict subset into next bucket';
INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-01 23:30:00', 3, 'UTC'), 3.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT countIf(bucket = toDateTime64('2026-01-02 00:00:00', 3, 'UTC')) = 50,
       countIf(bucket = toDateTime64('2026-01-03 00:00:00', 3, 'UTC')) > 0,
       countIf(bucket = toDateTime64('2026-01-03 00:00:00', 3, 'UTC')) < 50
FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
SETTINGS enable_parallel_replicas = 0;

SELECT '-- warm insert at bucket end prefills remaining series, then rollover and straggler write zero rows';
INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-02 00:00:00', 3, 'UTC'), 4.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-02 00:00:01', 3, 'UTC'), 5.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-01 23:59:55', 3, 'UTC'), 6.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- ALTER MODIFY SETTING tags_bucket_prefill_seconds = 0 disables prefill without clearing cache';
ALTER TABLE ts MODIFY SETTING tags_bucket_prefill_seconds = 0;

INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-03 00:00:00', 3, 'UTC'), 7.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- RESET SETTING restores prefill and max_partitions_per_insert_block = 1 suppresses prefill';
ALTER TABLE ts RESET SETTING tags_bucket_prefill_seconds;

INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-03 00:00:00', 3, 'UTC'), 8.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 1;

SELECT countIf(bucket = toDateTime64('2026-01-04 00:00:00', 3, 'UTC'))
FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
SETTINGS enable_parallel_replicas = 0;

INSERT INTO ts (metric_name, tags, samples)
SELECT 'cpu', map('series', toString(number)), [(toDateTime64('2026-01-03 00:00:00', 3, 'UTC'), 9.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- version 13 start-inclusive buckets prefill smoothly and leave zero rollover writes';
CREATE TABLE ts_v13 ENGINE = TimeSeries
SETTINGS version = 13, tags_bucket_step_seconds = 3600, tags_bucket_prefill_seconds = 600, recent_samples_ttl_seconds = 0
TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

INSERT INTO ts_v13 (metric_name, tags, samples)
SELECT 'mem', map('series', toString(number)), [(toDateTime64('2026-01-01 00:59:59.999', 3, 'UTC'), 1.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v13)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

INSERT INTO ts_v13 (metric_name, tags, samples)
SELECT 'mem', map('series', toString(number)), [(toDateTime64('2026-01-01 00:55:00.000', 3, 'UTC'), 2.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT countIf(bucket = toDateTime64('2026-01-01 00:00:00', 3, 'UTC')) = 50,
       countIf(bucket = toDateTime64('2026-01-01 01:00:00', 3, 'UTC')) > 0,
       countIf(bucket = toDateTime64('2026-01-01 01:00:00', 3, 'UTC')) < 50
FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v13)
SETTINGS enable_parallel_replicas = 0;

INSERT INTO ts_v13 (metric_name, tags, samples)
SELECT 'mem', map('series', toString(number)), [(toDateTime64('2026-01-01 00:59:59.999', 3, 'UTC'), 3.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

INSERT INTO ts_v13 (metric_name, tags, samples)
SELECT 'mem', map('series', toString(number)), [(toDateTime64('2026-01-01 01:00:00.000', 3, 'UTC'), 4.0)]
FROM numbers(50)
SETTINGS max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v13)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- cold-start catch-up cap bounds per-block prefills to series / 32';
CREATE TABLE ts_cap ENGINE = TimeSeries
SETTINGS tags_bucket_step_seconds = 3600, tags_bucket_prefill_seconds = 600, recent_samples_ttl_seconds = 0
TAGS INNER ENGINE = MergeTree ORDER BY (bucket, metric_name, id);

INSERT INTO ts_cap (metric_name, tags, samples)
SELECT 'net', map('series', toString(number)), [(toDateTime64('2026-01-01 01:00:00', 3, 'UTC'), 1.0)]
FROM numbers(2560)
SETTINGS max_threads = 1, max_block_size = 10000, min_insert_block_size_rows = 10000, max_insert_block_size = 10000, max_partitions_per_insert_block = 100;

INSERT INTO ts_cap (metric_name, tags, samples)
SELECT 'net', map('series', toString(number)), [(toDateTime64('2026-01-01 01:00:00', 3, 'UTC'), 2.0)]
FROM numbers(2560)
SETTINGS max_threads = 1, max_block_size = 10000, min_insert_block_size_rows = 10000, max_insert_block_size = 10000, max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_cap)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

INSERT INTO ts_cap (metric_name, tags, samples)
SELECT 'net', map('series', toString(number)), [(toDateTime64('2026-01-01 01:00:00', 3, 'UTC'), 3.0)]
FROM numbers(2560)
SETTINGS max_threads = 1, max_block_size = 10000, min_insert_block_size_rows = 10000, max_insert_block_size = 10000, max_partitions_per_insert_block = 100;

SELECT bucket, count() FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_cap)
GROUP BY bucket ORDER BY bucket SETTINGS enable_parallel_replicas = 0;

SELECT '-- setting validation';
CREATE TABLE ts_v12 ENGINE = TimeSeries SETTINGS version = 12, tags_bucket_prefill_seconds = 60; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS tags_bucket_prefill_seconds = 4294967296; -- { serverError INVALID_SETTING_VALUE }

DROP TABLE ts, ts_v13, ts_cap;
