SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_plain;
DROP TABLE IF EXISTS ts_clause;
DROP TABLE IF EXISTS ts_as;
DROP TABLE IF EXISTS ts_as_v16;
DROP TABLE IF EXISTS ts_tag_column;
DROP TABLE IF EXISTS ts_inner_column;
DROP TABLE IF EXISTS ts_dst;

CREATE TABLE ts ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_plain ENGINE = TimeSeries;

SELECT '-- default off vs opt-in store_exemplars';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'ts' AND name = 'exemplars';
SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'ts_plain' AND name = 'exemplars';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.exemplars.%';
SELECT name, type, compression_codec FROM system.columns WHERE database = currentDatabase() AND table LIKE '.inner\_id.exemplars.%' ORDER BY position;
SELECT engine_full LIKE '%MergeTree%PARTITION BY toYYYYMM(toDateTime64(timestamp, 0, \'UTC\'))%ORDER BY (id, timestamp)%'
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.exemplars.%';

SELECT '-- EXEMPLARS clause enables target, pins setting, preserves custom partition and TTL';
CREATE TABLE ts_clause ENGINE = TimeSeries
EXEMPLARS INNER ENGINE = MergeTree
    PARTITION BY toYYYYMMDD(toDateTime64(timestamp, 0, 'UTC'))
    ORDER BY (id, timestamp)
    TTL toDateTime(timestamp) + INTERVAL 7 DAY
    SETTINGS index_granularity = 1024, ttl_only_drop_parts = 1;
SELECT position(create_table_query, 'store_exemplars = true') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'ts_clause';
SELECT engine_full LIKE '%PARTITION BY toYYYYMMDD(toDateTime64(timestamp, 0, \'UTC\'))%TTL toDateTime(timestamp) + toIntervalDay(7)%index_granularity = 1024%'
FROM system.tables
WHERE database = currentDatabase()
    AND name = concat('.inner_id.exemplars.', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'ts_clause')));

SELECT '-- version boundary and alter rejection';
CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS version = 16, store_exemplars = 1; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS version = 16 EXEMPLARS INNER ENGINE = MergeTree ORDER BY (id, timestamp); -- { serverError INCORRECT_QUERY }
CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS store_exemplars = 0 EXEMPLARS INNER ENGINE = MergeTree ORDER BY (id, timestamp); -- { serverError INCORRECT_QUERY }
ALTER TABLE ts MODIFY SETTING store_exemplars = 0; -- { serverError NOT_IMPLEMENTED }

SELECT '-- reserved exemplars column name checks';
CREATE TABLE ts_bad ENGINE = TimeSeries SETTINGS store_exemplars = 1, tags_to_columns = {'job': 'exemplars'}; -- { serverError INVALID_SETTING_VALUE }
CREATE TABLE ts_tag_column ENGINE = TimeSeries SETTINGS tags_to_columns = {'job': 'exemplars'};
SELECT count() FROM ts_tag_column;
CREATE TABLE ts_inner_column ENGINE = TimeSeries SETTINGS store_exemplars = 1 TAGS INNER COLUMNS (exemplars String);
INSERT INTO ts_inner_column (metric_name, tags, samples) VALUES ('m', {'a': 'b'}, [(toDateTime64(100, 3), 1)]);
SELECT metric_name, tags, length(samples), length(exemplars) FROM ts_inner_column FORMAT TSV;

SELECT '-- CREATE TABLE AS inheritance and version downgrade';
CREATE TABLE ts_as AS ts ENGINE = TimeSeries;
SELECT match(create_table_query, 'store_exemplars = (1|true)'),
       (SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = concat('.inner_id.exemplars.', toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'ts_as'))))
FROM system.tables WHERE database = currentDatabase() AND name = 'ts_as';
CREATE TABLE ts_as_v16 AS ts ENGINE = TimeSeries SETTINGS version = 16;
SELECT position(create_table_query, 'store_exemplars') = 0, position(create_table_query, 'EXEMPLARS') = 0 FROM system.tables WHERE database = currentDatabase() AND name = 'ts_as_v16';

SELECT '-- SQL insert and select with exemplar-only series on v17 bucketed tags';
CREATE TABLE ts_dst ENGINE = TimeSeries SETTINGS store_exemplars = 1;
INSERT INTO ts (metric_name, exemplars) SELECT '', [(toDateTime64(100, 3), 1., map('trace_id', 'bad'))]; -- { serverError INCORRECT_DATA }
INSERT INTO ts (metric_name, exemplars) SELECT 'only_exemplars', [(toDateTime64(100, 3), 1., map('trace_id', 't'))];
INSERT INTO ts (metric_name, samples) SELECT 'only_samples', [(toDateTime64(100, 3), 1.)];
INSERT INTO ts (metric_name, samples, exemplars) SELECT 'both', [(toDateTime64(100, 3), 1.), (toDateTime64(100000, 3), 2.)], [(toDateTime64(100, 3), 2., map('trace_id', 'b'))];
INSERT INTO ts (metric_name) SELECT 'neither';

SELECT '-- bucketed tags table contains exemplar-only series bucket';
SELECT metric_name, bucket FROM timeSeriesTags(currentDatabase(), 'ts') WHERE metric_name = 'only_exemplars' ORDER BY bucket;

SELECT '-- exemplars';
SELECT metric_name, exemplars FROM ts FINAL ORDER BY ALL;
SELECT '-- samples';
SELECT metric_name, samples FROM ts FINAL ORDER BY ALL;
SELECT '-- samples and exemplars';
SELECT metric_name, samples, exemplars FROM ts FINAL ORDER BY ALL;
SELECT '-- without FINAL';
SELECT metric_name, samples, exemplars FROM ts ORDER BY ALL;
SELECT '-- all columns';
SELECT * FROM ts FINAL ORDER BY ALL;
SELECT '-- with a filter';
SELECT metric_name, samples, exemplars FROM ts FINAL WHERE metric_name = 'only_exemplars';
SELECT '-- with other join algorithms';
SELECT metric_name, samples, exemplars FROM ts FINAL ORDER BY ALL SETTINGS join_algorithm = 'full_sorting_merge';
SELECT metric_name, samples, exemplars FROM ts FINAL ORDER BY ALL SETTINGS join_algorithm = 'grace_hash';

SELECT '-- copy preserves exemplar-only series';
INSERT INTO ts_dst SELECT * FROM ts FINAL;
SELECT metric_name, samples, exemplars FROM ts_dst FINAL ORDER BY ALL;

DROP TABLE ts;
DROP TABLE ts_plain;
DROP TABLE ts_clause;
DROP TABLE ts_as;
DROP TABLE ts_as_v16;
DROP TABLE ts_tag_column;
DROP TABLE ts_inner_column;
DROP TABLE ts_dst;
