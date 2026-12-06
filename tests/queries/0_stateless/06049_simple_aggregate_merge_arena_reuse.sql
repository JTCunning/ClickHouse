-- The merges of `AggregatingMergeTree` and `SummingMergeTree` clear the arena of the simple aggregate function states at the
-- start of every group instead of creating a new arena. A new arena allocated a new chunk for every group, so the number of
-- arena chunks of a merge grew with the number of rows it wrote (10000 here); now it stays small.

DROP TABLE IF EXISTS t_aggregating_arena;
DROP TABLE IF EXISTS t_summing_arena;

CREATE TABLE t_aggregating_arena
(
    key UInt64,
    vals SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
    str SimpleAggregateFunction(max, String)
)
ENGINE = AggregatingMergeTree ORDER BY key;
SYSTEM STOP MERGES t_aggregating_arena;

INSERT INTO t_aggregating_arena SELECT number, [number], '' FROM numbers(10000) SETTINGS optimize_on_insert = 0;
INSERT INTO t_aggregating_arena SELECT number, [number + 1, number + 2], '' FROM numbers(10000) SETTINGS optimize_on_insert = 0;
-- One group keeps a string longer than the first chunk of the arena in it: the larger chunk is freed after that group.
INSERT INTO t_aggregating_arena SELECT 5000, range(2000), repeat('x', 10000) SETTINGS optimize_on_insert = 0;

SELECT count(), sum(length(vals)), sum(arraySum(vals)), max(length(vals)), sum(length(str)) FROM t_aggregating_arena FINAL
SETTINGS max_threads = 1, log_comment = '06049_aggregating_final';

SYSTEM START MERGES t_aggregating_arena;
OPTIMIZE TABLE t_aggregating_arena FINAL SETTINGS log_comment = '06049_aggregating_optimize';
SELECT count(), sum(length(vals)), sum(arraySum(vals)), max(length(vals)), sum(length(str)) FROM t_aggregating_arena;

CREATE TABLE t_summing_arena (key UInt64, vals SimpleAggregateFunction(groupArrayArray, Array(UInt64)), n UInt64)
ENGINE = SummingMergeTree ORDER BY key;
SYSTEM STOP MERGES t_summing_arena;

INSERT INTO t_summing_arena SELECT number, [number], 1 FROM numbers(10000) SETTINGS optimize_on_insert = 0;
INSERT INTO t_summing_arena SELECT number, [number + 1], 1 FROM numbers(10000) SETTINGS optimize_on_insert = 0;

SYSTEM START MERGES t_summing_arena;
OPTIMIZE TABLE t_summing_arena FINAL SETTINGS log_comment = '06049_summing_optimize';
SELECT count(), sum(length(vals)), sum(arraySum(vals)), sum(n) FROM t_summing_arena;

-- Master prints 0 here: one chunk per group.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ArenaAllocChunks'] < 1000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06049_aggregating_final', '06049_aggregating_optimize', '06049_summing_optimize')
ORDER BY log_comment;

DROP TABLE t_aggregating_arena;
DROP TABLE t_summing_arena;
