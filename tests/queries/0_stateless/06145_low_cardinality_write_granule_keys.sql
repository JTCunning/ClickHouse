-- LowCardinality columns read back the values they were written with: Compact and Wide parts, granules of a few rows and of
-- more than 255 distinct keys, NULL and default keys, a dictionary shared by the whole block (read from a Wide part), the
-- overflow of a part's dictionary, floats (-0.0 and NaN), a merge, and blocks sent over the native protocol.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS src;
CREATE TABLE src (k UInt64, s String, ns Nullable(String), u UUID, f Float64) ENGINE = Memory;
INSERT INTO src SELECT
    number,
    if(number % 7 = 0, '', toString(number % 400)),
    if(number % 5 = 0, NULL, if(number % 11 = 0, '', toString(number % 17))),
    if(number % 9 = 0, toUUID('00000000-0000-0000-0000-000000000000'), reinterpretAsUUID(sipHash128(number % 300))),
    [-0., 0., nan, -nan, 1.5][number % 5 + 1]
FROM numbers(3000);

DROP TABLE IF EXISTS lc_compact;
DROP TABLE IF EXISTS lc_wide;
DROP TABLE IF EXISTS lc_copy;

-- Granules of 7 rows in Compact parts, of 1000 rows in Wide parts.
CREATE TABLE lc_compact (k UInt64, s LowCardinality(String), ns LowCardinality(Nullable(String)), u LowCardinality(UUID), f LowCardinality(Float64))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 7, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 0;
CREATE TABLE lc_wide (k UInt64, s LowCardinality(String), ns LowCardinality(Nullable(String)), u LowCardinality(UUID), f LowCardinality(Float64))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1000, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
-- Sorted by the LowCardinality column, so its positions in a merged block are sorted too.
CREATE TABLE lc_copy (k UInt64, s LowCardinality(String), ns LowCardinality(Nullable(String)), u LowCardinality(UUID), f LowCardinality(Float64))
ENGINE = MergeTree ORDER BY (s, k) SETTINGS index_granularity = 64, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES lc_compact;
SYSTEM STOP MERGES lc_wide;
SYSTEM STOP MERGES lc_copy;

INSERT INTO lc_compact SELECT * FROM src WHERE k % 2 = 0;
INSERT INTO lc_compact SELECT * FROM src WHERE k % 2 = 1;
INSERT INTO lc_wide SELECT * FROM src WHERE k % 3 != 0;
-- A part's dictionary of at most 50 keys: the other keys of each granule are written next to it.
INSERT INTO lc_wide SELECT * FROM src WHERE k % 3 = 0 SETTINGS low_cardinality_max_dictionary_size = 50;
-- The blocks read from a Wide part share the part's dictionary, which holds keys of other granules.
INSERT INTO lc_copy SELECT * FROM lc_wide;

SELECT table, arraySort(groupUniqArray(part_type)) FROM system.parts WHERE database = currentDatabase() AND table LIKE 'lc\_%' AND active GROUP BY table ORDER BY table;

DROP VIEW IF EXISTS check_view;
CREATE VIEW check_view AS
SELECT
    t,
    count() = 3000 AS rows_ok,
    sum(cityHash64(k, s, ifNull(ns, 'NULL'), isNull(ns), u)) = (SELECT sum(cityHash64(k, s, ifNull(ns, 'NULL'), isNull(ns), u)) FROM src) AS values_ok,
    sum(cityHash64(k, isNaN(f), if(isNaN(f) OR f = 0, 0., f))) = (SELECT sum(cityHash64(k, isNaN(f), if(isNaN(f) OR f = 0, 0., f))) FROM src) AS floats_ok
FROM
(
    SELECT 'compact' AS t, * FROM lc_compact
    UNION ALL SELECT 'wide', * FROM lc_wide
    UNION ALL SELECT 'copy', * FROM lc_copy
    UNION ALL SELECT 'remote', * FROM remote('127.0.0.1', currentDatabase(), lc_wide)
)
GROUP BY t
ORDER BY t;

SELECT * FROM check_view;

SYSTEM START MERGES lc_compact;
SYSTEM START MERGES lc_wide;
SYSTEM START MERGES lc_copy;
OPTIMIZE TABLE lc_compact FINAL;
OPTIMIZE TABLE lc_wide FINAL;
OPTIMIZE TABLE lc_copy FINAL;

SELECT table, arraySort(groupUniqArray(part_type)) FROM system.parts WHERE database = currentDatabase() AND table LIKE 'lc\_%' AND active GROUP BY table ORDER BY table;
SELECT * FROM check_view;

DROP VIEW check_view;
DROP TABLE lc_compact;
DROP TABLE lc_wide;
DROP TABLE lc_copy;
DROP TABLE src;
