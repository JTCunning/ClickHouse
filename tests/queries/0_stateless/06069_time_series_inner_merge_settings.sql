-- Generated MergeTree compaction defaults for bucketed TimeSeries inner tables (version >= 11).

-- Disable force_primary_key_reverse_order: test checks engine_full of inner tables
SET force_primary_key_reverse_order = 0;

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_v12;
DROP TABLE IF EXISTS ts_v11;
DROP TABLE IF EXISTS ts_v10;
DROP TABLE IF EXISTS ts_custom;
DROP TABLE IF EXISTS ts_v10_from_v12;
DROP TABLE IF EXISTS ts_v10_from_custom;

CREATE TABLE ts_v12 ENGINE = TimeSeries;
CREATE TABLE ts_v11 ENGINE = TimeSeries SETTINGS version = 11;
CREATE TABLE ts_v10 ENGINE = TimeSeries SETTINGS version = 10;
CREATE TABLE ts_custom ENGINE = TimeSeries
    SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS merge_selector_base = 7, min_age_to_force_merge_seconds = 600
    RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS merge_selector_base = 6, min_age_to_force_merge_seconds = 300, min_age_to_force_merge_on_partition_only = 1
    TAGS INNER ENGINE = ReplacingMergeTree SETTINGS min_age_to_force_merge_seconds = 120;
CREATE TABLE ts_v10_from_v12 AS ts_v12 SETTINGS version = 10;
CREATE TABLE ts_v10_from_custom AS ts_custom SETTINGS version = 10;

SELECT '-- v12 default inner engine settings';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v12'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind;

SELECT '-- v12 untouched inner tables';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind,
       engine_full LIKE '%merge_selector_base%',
       engine_full LIKE '%min_age_to_force_merge_seconds%',
       engine_full LIKE '%min_age_to_force_merge_on_partition_only%'
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v12'))
  AND kind IN ('metricfamilies', 'timeranges')
ORDER BY kind;

SELECT '-- v11 default inner engine settings';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v11'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind;

SELECT '-- v10 does not get bucketed merge defaults';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind,
       engine_full LIKE '%merge_selector_base%',
       engine_full LIKE '%min_age_to_force_merge_seconds%',
       engine_full LIKE '%min_age_to_force_merge_on_partition_only%'
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v10'))
ORDER BY kind;

SELECT '-- explicit inner engine merge settings are preserved';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_custom'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind;

SELECT '-- CREATE AS downgrading v12 to v10 drops generated merge settings';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind,
       engine_full LIKE '%merge_selector_base%',
       engine_full LIKE '%min_age_to_force_merge_seconds%',
       engine_full LIKE '%min_age_to_force_merge_on_partition_only%'
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v10_from_v12'))
ORDER BY kind;

SELECT '-- CREATE AS downgrading custom v12 to v10 keeps explicit merge settings';
SELECT extract(name, '^\.inner_id\.([^.]+)\.') AS kind, engine_full
FROM system.tables
WHERE database = currentDatabase()
  AND name LIKE concat('.inner_id.%.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts_v10_from_custom'))
  AND kind IN ('recentsamples', 'samples', 'tags')
ORDER BY kind;

DROP TABLE ts_v12;
DROP TABLE ts_v11;
DROP TABLE ts_v10;
DROP TABLE ts_custom;
DROP TABLE ts_v10_from_v12;
DROP TABLE ts_v10_from_custom;
