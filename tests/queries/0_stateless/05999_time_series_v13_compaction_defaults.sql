-- Tags: no-fasttest, no-replicated-database

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS ts_v13;
DROP TABLE IF EXISTS ts_v12;
DROP TABLE IF EXISTS ts_custom;
DROP TABLE IF EXISTS ts_v12_from_v13;

CREATE TABLE ts_v13 ENGINE = TimeSeries;
CREATE TABLE ts_v12 ENGINE = TimeSeries SETTINGS version = 12;
CREATE TABLE ts_custom ENGINE = TimeSeries
    SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS merge_selector_base = 7, min_age_to_force_merge_seconds = 600
    RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS merge_selector_base = 6, min_age_to_force_merge_seconds = 300, min_age_to_force_merge_on_partition_only = 0, number_of_free_entries_in_pool_to_execute_optimize_entire_partition = 4
    TAGS INNER ENGINE = ReplacingMergeTree SETTINGS min_age_to_force_merge_seconds = 120;
CREATE TABLE ts_v12_from_v13 AS ts_v13 SETTINGS version = 12;

SELECT '-- v13 default inner engine settings';
SELECT extract(name, '^\\.inner_id\\.([^.]+)\\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v13'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind
FORMAT TSVRaw;

SELECT '-- v12 does not get v13 compaction defaults';
SELECT extract(name, '^\\.inner_id\\.([^.]+)\\.') AS kind,
       engine_full LIKE '%merge_selector_base%',
       engine_full LIKE '%min_age_to_force_merge_seconds%'
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v12'))
ORDER BY kind;

SELECT '-- explicit inner engine compaction settings are preserved';
SELECT extract(name, '^\\.inner_id\\.([^.]+)\\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_custom'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind
FORMAT TSVRaw;

SELECT '-- CREATE AS downgrading v13 to v12 drops generated v13 compaction settings';
SELECT extract(name, '^\\.inner_id\\.([^.]+)\\.') AS kind,
       engine_full LIKE '%merge_selector_base%',
       engine_full LIKE '%min_age_to_force_merge_seconds%',
       engine_full LIKE '%number_of_free_entries_in_pool_to_execute_optimize_entire_partition%'
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v12_from_v13'))
ORDER BY kind;

DROP TABLE ts_v13;
DROP TABLE ts_v12;
DROP TABLE ts_custom;
DROP TABLE ts_v12_from_v13;
