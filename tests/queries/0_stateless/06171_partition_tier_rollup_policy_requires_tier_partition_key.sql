-- A roll-up of `partition_tier_rollup_policy` moves the rows of the partition `(tier, window)` into the partition of the
-- next tier and rewrites their column `_tier`, so the setting is accepted only with the partition key `(_tier, <window>)`
-- where `_tier` is a column of type UInt8. Before, a table with another key of two expressions got its rows moved into
-- partitions that their key does not give, and queries pruning by the key no longer found them.

DROP TABLE IF EXISTS t_tier_rollup_regions;
DROP TABLE IF EXISTS t_tier_rollup_tiered;

CREATE TABLE t_tier_rollup_regions (region UInt8, d Date) ENGINE = MergeTree
PARTITION BY (region, toYYYYMMDD(d)) ORDER BY d
SETTINGS partition_tier_rollup_policy = '1h:3h,1d:1d,inf:1mo'; -- { serverError INVALID_SETTING_VALUE }

CREATE TABLE t_tier_rollup_regions (_tier UInt16, d Date) ENGINE = MergeTree
PARTITION BY (_tier, toYYYYMMDD(d)) ORDER BY d
SETTINGS partition_tier_rollup_policy = '1h:3h,1d:1d,inf:1mo'; -- { serverError INVALID_SETTING_VALUE }

CREATE TABLE t_tier_rollup_regions (_tier UInt8, d Date) ENGINE = MergeTree
ORDER BY d
SETTINGS partition_tier_rollup_policy = '1h:3h,1d:1d,inf:1mo'; -- { serverError INVALID_SETTING_VALUE }

CREATE TABLE t_tier_rollup_regions (region UInt8, d Date) ENGINE = MergeTree
PARTITION BY (region, toYYYYMMDD(d)) ORDER BY d;
ALTER TABLE t_tier_rollup_regions MODIFY SETTING partition_tier_rollup_policy = '1h:3h,1d:1d,inf:1mo'; -- { serverError INVALID_SETTING_VALUE }
SELECT 'regions', countSubstrings(create_table_query, 'partition_tier_rollup_policy')
FROM system.tables WHERE database = currentDatabase() AND name = 't_tier_rollup_regions';

CREATE TABLE t_tier_rollup_tiered (_tier UInt8, ts DateTime('UTC'), k UInt64) ENGINE = MergeTree
PARTITION BY (_tier, multiIf(_tier = 0, toUInt64(toYYYYMMDD(ts)) * 100 + intDiv(toHour(ts), 3) * 3, _tier = 1, toUInt64(toYYYYMMDD(ts)), toUInt64(toYYYYMM(ts))))
ORDER BY k
SETTINGS partition_tier_rollup_policy = '36500d:3h,36501d:1d,inf:1mo';
ALTER TABLE t_tier_rollup_tiered MODIFY SETTING partition_tier_rollup_policy = '1h:3h,36501d:1d,inf:1mo';
SELECT 'tiered', extract(create_table_query, 'partition_tier_rollup_policy = \'[^\']*\'')
FROM system.tables WHERE database = currentDatabase() AND name = 't_tier_rollup_tiered';

DROP TABLE t_tier_rollup_regions;
DROP TABLE t_tier_rollup_tiered;
