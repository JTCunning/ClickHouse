SET allow_experimental_time_series_aggregate_functions = 1;

SELECT 'duplicate rule on the presorted paths';
DROP TABLE IF EXISTS ts_rule;
CREATE TABLE ts_rule
(
    id UInt64,
    samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(UInt32, Float64)))
)
ENGINE = AggregatingMergeTree ORDER BY id;

SYSTEM STOP MERGES ts_rule;

-- 1, 2: the second batch starts at the state's last timestamp (the fold of leading duplicates).
-- 3, 4: the second batch overlaps inside the state (the backward in-place merge).
-- 5, 6: -0 and +0 at one timestamp, in both orders.
INSERT INTO ts_rule VALUES
    (1, [(10, 1.), (20, reinterpretAsFloat64(toUInt64(9218868437227405314)))]),
    (2, [(10, 1.), (20, nan)]),
    (3, [(10, 1.), (20, reinterpretAsFloat64(toUInt64(9218868437227405314))), (30, 1.)]),
    (4, [(10, 1.), (20, nan), (30, 1.)]),
    (5, [(10, -0.), (20, 1.)]),
    (6, [(10, 0.), (20, 1.)]);

INSERT INTO ts_rule VALUES
    (1, [(20, nan), (30, 1.)]),
    (2, [(20, reinterpretAsFloat64(toUInt64(9218868437227405314))), (30, 1.)]),
    (3, [(20, nan), (25, 2.)]),
    (4, [(20, reinterpretAsFloat64(toUInt64(9218868437227405314))), (25, 2.)]),
    (5, [(5, 3.), (10, 0.)]),
    (6, [(5, 3.), (10, -0.)]);

SELECT id, arrayMap(x -> (x.1, hex(reinterpretAsUInt64(x.2))), samples) FROM ts_rule FINAL ORDER BY id;

SYSTEM START MERGES ts_rule;
OPTIMIZE TABLE ts_rule FINAL;

SELECT id, arrayMap(x -> (x.1, hex(reinterpretAsUInt64(x.2))), samples) FROM ts_rule ORDER BY id;

DROP TABLE ts_rule;
