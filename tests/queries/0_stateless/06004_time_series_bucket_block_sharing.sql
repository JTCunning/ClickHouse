-- Bucketed sample block sharing and typed time-range bounds across step alignments, empty series, unsorted duplicates, and pre-1970 timestamps.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;

SELECT '--- equal bucket steps and aligned first-quarter buckets ---';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 3600, recent_samples_bucket_step_seconds = 900, recent_samples_ttl_seconds = 864000
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
TIME RANGES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('k', 'a'), [(toDateTime64('2030-01-01 10:02:00', 3), 1.), (toDateTime64('2030-01-01 10:05:00', 3), 2.)]),
    ('m', map('k', 'b'), [(toDateTime64('2030-01-01 10:20:00', 3), 3.), (toDateTime64('2030-01-01 10:25:00', 3), 4.)]);

SELECT t.tags['k'] AS k, s.bucket, s.samples, s.min_time, s.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') AS s
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON s.id = t.id
ORDER BY k, s.bucket;

SELECT t.tags['k'] AS k, r.bucket, r.samples, r.min_time, r.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') AS r
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON r.id = t.id
ORDER BY k, r.bucket;

SELECT t.tags['k'] AS k, tr.min_time, tr.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.timeranges\\.') AS tr
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON tr.id = t.id
ORDER BY k;

DROP TABLE ts SYNC;

SELECT '--- hour boundary, 15-minute boundary, empty series, filtered row, and unsorted duplicates ---';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 3600, recent_samples_bucket_step_seconds = 900, recent_samples_ttl_seconds = 864000
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
TIME RANGES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('k', 'hour_cross'), [(toDateTime64('2030-01-01 10:59:00', 3), 10.), (toDateTime64('2030-01-01 11:01:00', 3), 11.)]),
    ('m', map('k', 'empty_mid'), []),
    ('', map(), []),
    ('m', map('k', 'qtr_cross'), [(toDateTime64('2030-01-01 12:14:00', 3), 20.), (toDateTime64('2030-01-01 12:16:00', 3), 21.)]);

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('k', 'unsorted_dup'), [(toDateTime64('2030-01-01 13:20:00', 3), 5.), (toDateTime64('2030-01-01 13:18:00', 3), 1.), (toDateTime64('2030-01-01 13:18:00', 3), 9.)]);

SELECT t.tags['k'] AS k, s.bucket, s.samples, s.min_time, s.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') AS s
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON s.id = t.id
ORDER BY k, s.bucket;

SELECT t.tags['k'] AS k, r.bucket, r.samples, r.min_time, r.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') AS r
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON r.id = t.id
ORDER BY k, r.bucket;

SELECT t.tags['k'] AS k, tr.min_time, tr.max_time
FROM merge(currentDatabase(), '^\\.inner_id\\.timeranges\\.') AS tr
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON tr.id = t.id
ORDER BY k;

DROP TABLE ts SYNC;

SELECT '--- non-divisible steps, inverted steps, and pre-1970 timestamps ---';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 1000, recent_samples_bucket_step_seconds = 900, recent_samples_ttl_seconds = 2000000000
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('k', 'split'), [(toDateTime64(950, 3), 1.), (toDateTime64(1050, 3), 2.)]),
    ('m', map('k', 'neg'), [(toDateTime64(-1500, 3), 7.), (toDateTime64(-950, 3), 8.)]);

SELECT t.tags['k'] AS k, toInt64(s.bucket) AS b, length(s.samples) AS n, toInt64(s.min_time) AS mn, toInt64(s.max_time) AS mx
FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') AS s
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON s.id = t.id
ORDER BY k, b;

SELECT t.tags['k'] AS k, toInt64(r.bucket) AS b, length(r.samples) AS n, toInt64(r.min_time) AS mn, toInt64(r.max_time) AS mx
FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') AS r
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON r.id = t.id
ORDER BY k, b;

DROP TABLE ts SYNC;

CREATE TABLE ts ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 300, recent_samples_bucket_step_seconds = 900, recent_samples_ttl_seconds = 864000
SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1
RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('k', 'inv_same'), [(toDateTime64('2030-01-01 10:06:00', 3), 1.), (toDateTime64('2030-01-01 10:07:00', 3), 2.)]),
    ('m', map('k', 'inv_merge'), [(toDateTime64('2030-01-01 10:04:00', 3), 3.), (toDateTime64('2030-01-01 10:06:00', 3), 4.)]);

SELECT t.tags['k'] AS k, s.bucket, length(s.samples) AS n
FROM merge(currentDatabase(), '^\\.inner_id\\.samples\\.') AS s
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON s.id = t.id
ORDER BY k, s.bucket;

SELECT t.tags['k'] AS k, r.bucket, length(r.samples) AS n
FROM merge(currentDatabase(), '^\\.inner_id\\.recentsamples\\.') AS r
JOIN merge(currentDatabase(), '^\\.inner_id\\.tags\\.') AS t ON r.id = t.id
ORDER BY k, r.bucket;

DROP TABLE ts SYNC;
