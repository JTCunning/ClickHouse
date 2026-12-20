-- Tags: no-replicated-database
-- Tag no-replicated-database: plain `DETACH TABLE` is not allowed there, only `DETACH TABLE PERMANENTLY`.

-- The default `index_granularity` of the inner samples and recent samples tables is 1440 for tables of version 17 or later,
-- 256 for versions 11 to 16, unless `samples_index_granularity` or `recent_samples_index_granularity` is set.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_latest;
DROP TABLE IF EXISTS ts_16;
DROP TABLE IF EXISTS ts_latest_512;
DROP TABLE IF EXISTS ts_16_1440;
DROP TABLE IF EXISTS ts_copy_of_16;
DROP TABLE IF EXISTS ts_16_copy_of_latest;

CREATE TABLE ts_latest ENGINE = TimeSeries;
CREATE TABLE ts_16 ENGINE = TimeSeries SETTINGS version = 16;
CREATE TABLE ts_latest_512 ENGINE = TimeSeries SETTINGS samples_index_granularity = 512, recent_samples_index_granularity = 128;
CREATE TABLE ts_16_1440 ENGINE = TimeSeries SETTINGS version = 16, samples_index_granularity = 1440, recent_samples_index_granularity = 1440;
-- A table created AS a table of an older version gets the latest version, and with it the latest defaults.
CREATE TABLE ts_copy_of_16 AS ts_16;
-- A copy of a latest-version table that asks for version 16 gets the defaults of version 16.
CREATE TABLE ts_16_copy_of_latest AS ts_latest SETTINGS version = 16;

SELECT '--- the inner samples and recent samples tables ---';
SELECT t.name,
       extract(t.create_table_query, 'version = (\d+)') AS version,
       extract(s.engine_full, 'index_granularity = (\d+)') AS samples_granularity,
       extract(r.engine_full, 'index_granularity = (\d+)') AS recent_samples_granularity
FROM system.tables AS t
INNER JOIN system.tables AS s ON s.database = t.database AND s.name = concat('.inner_id.samples.', toString(t.uuid))
INNER JOIN system.tables AS r ON r.database = t.database AND r.name = concat('.inner_id.recentsamples.', toString(t.uuid))
WHERE t.database = currentDatabase() AND t.name LIKE 'ts\_%' ORDER BY t.name;

DETACH TABLE ts_latest;
DETACH TABLE ts_16;
DETACH TABLE ts_latest_512;
DETACH TABLE ts_16_1440;
DETACH TABLE ts_copy_of_16;
DETACH TABLE ts_16_copy_of_latest;
ATTACH TABLE ts_latest;
ATTACH TABLE ts_16;
ATTACH TABLE ts_latest_512;
ATTACH TABLE ts_16_1440;
ATTACH TABLE ts_copy_of_16;
ATTACH TABLE ts_16_copy_of_latest;

SELECT '--- after DETACH/ATTACH ---';
SELECT t.name,
       extract(t.create_table_query, 'version = (\d+)') AS version,
       extract(s.engine_full, 'index_granularity = (\d+)') AS samples_granularity,
       extract(r.engine_full, 'index_granularity = (\d+)') AS recent_samples_granularity
FROM system.tables AS t
INNER JOIN system.tables AS s ON s.database = t.database AND s.name = concat('.inner_id.samples.', toString(t.uuid))
INNER JOIN system.tables AS r ON r.database = t.database AND r.name = concat('.inner_id.recentsamples.', toString(t.uuid))
WHERE t.database = currentDatabase() AND t.name LIKE 'ts\_%' ORDER BY t.name;

DROP TABLE ts_latest;
DROP TABLE ts_16;
DROP TABLE ts_latest_512;
DROP TABLE ts_16_1440;
DROP TABLE ts_copy_of_16;
DROP TABLE ts_16_copy_of_latest;
