-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

SELECT 'default_v16_low_cardinality_tags:';
DROP TABLE IF EXISTS ts_lc_v16;
CREATE TABLE ts_lc_v16 ENGINE = TimeSeries;

INSERT INTO ts_lc_v16 (metric_name, tags, samples) VALUES
    ('http_requests', map('env', 'prod', 'region', 'eu'), [(toDateTime64(100, 3), 10.), (toDateTime64(200, 3), 20.)]),
    ('http_requests', map('env', 'dev', 'region', 'us'), [(toDateTime64(100, 3), 5.), (toDateTime64(200, 3), 15.)]);

SELECT tags, value
FROM prometheusQuery(ts_lc_v16, 'sum by (env) (http_requests)', toDateTime64(200, 3))
ORDER BY tags;

SELECT toTypeName(timeSeriesStoreTags(id, tags, '__name__', metric_name))
FROM timeSeriesTags(ts_lc_v16)
LIMIT 1;

DROP TABLE ts_lc_v16;

SELECT 'v10_low_cardinality_uuid_id_pruning:';
DROP TABLE IF EXISTS ts_lc_v10;
CREATE TABLE ts_lc_v10 ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS (id Tuple(UInt64, LowCardinality(UUID)))
SAMPLES INNER ENGINE = MergeTree ORDER BY (id, timestamp)
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ts_lc_v10 (metric_name, tags, samples) VALUES
    ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]),
    ('foo', map('env', 'dev'), [(toDateTime64(100, 3), 2.)]);
INSERT INTO ts_lc_v10 (metric_name, tags, samples) VALUES
    ('bar', map('env', 'prod'), [(toDateTime64(100, 3), 4.)]);

SELECT toTypeName(timeSeriesStoreTags(id, tags, '__name__', metric_name))
FROM timeSeriesTags(ts_lc_v10)
LIMIT 1;

SELECT tags, value
FROM prometheusQuery(ts_lc_v10, 'sum by (env) (foo)', toDateTime64(100, 3))
ORDER BY tags;

SELECT
    countIf(explain LIKE '%Parts: 1/2%') > 0 AS prunes_other_part,
    countIf(explain ILIKE '%Condition:%' AND explain ILIKE '%ffffffff-ffff-ffff-ffff-ffffffffffff%') > 0 AS has_pk_range
FROM (EXPLAIN indexes = 1 SELECT count() FROM timeSeriesSelector(ts_lc_v10, 'foo', 0, 1000, 'timestamp_and_value'));

DROP TABLE ts_lc_v10;

SELECT 'uint8_and_uint16_low_cardinality_maps:';
SELECT id, timeSeriesIdToTags(id)
FROM
(
    SELECT timeSeriesStoreTags(
        number,
        CAST(map('env', 'prod', 'k', toString(number)), 'Map(LowCardinality(String), String)'),
        materialize(toLowCardinality('__name__')),
        materialize(toLowCardinality('metric_u8'))
    ) AS id
    FROM numbers(3)
)
ORDER BY id;

SELECT count(), max(timeSeriesIdToTags(id)['k000']), max(timeSeriesIdToTags(id)['k299'])
FROM
(
    SELECT timeSeriesStoreTags(
        number,
        CAST(map(concat('k', leftPad(toString(number), 3, '0')), toString(number)), 'Map(LowCardinality(String), String)'),
        toLowCardinality('__name__'),
        toLowCardinality('metric_u16')
    ) AS id
    FROM numbers(300)
);

SELECT 'nullable_and_const_low_cardinality:';
SELECT id, timeSeriesIdToTags(id)
FROM
(
    SELECT timeSeriesStoreTags(
        number,
        CAST(map('env', 'prod', 'region', 'eu'), 'Map(LowCardinality(String), String)'),
        materialize(CAST('__name__', 'LowCardinality(Nullable(String))')),
        materialize(CAST('metric_const', 'LowCardinality(Nullable(String))')),
        materialize(toLowCardinality('opt')),
        CAST(if(number % 2 = 0, 'yes', NULL), 'LowCardinality(Nullable(String))')
    ) AS id
    FROM numbers(3)
)
ORDER BY id;

SELECT 'low_cardinality_id_and_default_arg_safety:';
SELECT timeSeriesStoreTags(toLowCardinality(42::UInt64), [], materialize(toLowCardinality('a')), 'v') AS id,
       toTypeName(id),
       timeSeriesIdToTags(id);

SELECT 'fixed_string_vs_low_cardinality_trailing_zero:';
SELECT
    timeSeriesIdToTags(timeSeriesStoreTags(
        10::UInt64,
        CAST([('a', 'x')], 'Array(Tuple(LowCardinality(FixedString(4)), LowCardinality(FixedString(4))))'),
        materialize(toLowCardinality(toFixedString('b', 4))),
        materialize(toLowCardinality(toFixedString('y', 4)))
    )) AS fs_tags,
    hex(timeSeriesIdToTags(timeSeriesStoreTags(
        11::UInt64,
        CAST(map('a', concat('x', char(0))), 'Map(LowCardinality(String), LowCardinality(String))')
    ))['a']) AS lc_zero_hex;

SELECT 'sorted_unsorted_and_empty_value_dedup:';
SELECT timeSeriesIdToTags(timeSeriesStoreTags(20::UInt64, CAST([('A_upper', '1'), ('z_lower', '2')], 'Array(Tuple(LowCardinality(String), String))'), toLowCardinality('__name__'), toLowCardinality('m')));
SELECT timeSeriesIdToTags(timeSeriesStoreTags(21::UInt64, CAST([('z', '1'), ('a', '2')], 'Array(Tuple(LowCardinality(String), String))')));
SELECT timeSeriesIdToTags(timeSeriesStoreTags(22::UInt64, CAST([('a', 'b'), ('a', ''), ('a', 'b')], 'Array(Tuple(LowCardinality(String), String))')));
SELECT timeSeriesIdToTags(timeSeriesStoreTags(23::UInt64, CAST([('a', 'b'), ('a', '')], 'Array(Tuple(LowCardinality(String), String))'), toLowCardinality('a'), toLowCardinality('b')));
SELECT timeSeriesIdToTags(timeSeriesStoreTags(24::UInt64, CAST(map('__name__', 'bar', 'x', '1'), 'Map(LowCardinality(String), String)'), toLowCardinality('__name__'), toLowCardinality('')));

SELECT 'error_cases:';
SELECT timeSeriesStoreTags(1::UInt64, [('', '')]); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(CAST(NULL, 'Nullable(UInt64)'), [('', 'v')]); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(1::UInt64, [], materialize(toLowCardinality('')), 'v'); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(1::UInt64, [], materialize(CAST(NULL, 'LowCardinality(Nullable(String))')), 'v'); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(1::UInt64, CAST([('a', '1'), ('a', '2')], 'Array(Tuple(LowCardinality(String), String))')); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(1::UInt64, CAST(map('__name__', 'foo'), 'Map(LowCardinality(String), String)'), toLowCardinality('__name__'), toLowCardinality('bar')); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesStoreTags(1::UInt64, CAST(map('env', if(number = 0, 'prod', 'dev')), 'Map(LowCardinality(String), String)')) FROM numbers(2); -- { serverError BAD_ARGUMENTS }
