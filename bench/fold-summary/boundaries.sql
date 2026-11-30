-- boundaries.sql: where folding a grid bucket's samples into a Summary (first, last, count, resets) stops matching
-- master, shown with master's own functions. Run from a directory without config.xml:
--   cd /tmp && clickhouse local --enable_time_series_aggregate_functions 1 --queries-file .../boundaries.sql
-- B1: a gauge series that stops at t=150 inside the window (0, 300] (pod churn), delta over the window.
--   a: the samples once; b: one interior sample stored twice (a retried batch, two unmerged parts);
--   c: that copy 1 ms later, which is what a Summary that adds up counts sees (count 11 instead of 10).
SELECT * FROM (
SELECT 'B1a once' AS c, timeSeriesDeltaToGrid(300, 300, 15, 300)(toDateTime64(t, 3), v)
FROM (SELECT 15 * number AS t, toFloat64(number) AS v FROM numbers(1, 10))
UNION ALL
SELECT 'B1b stored twice', timeSeriesDeltaToGrid(300, 300, 15, 300)(toDateTime64(t, 3), v)
FROM (SELECT 15 * number AS t, toFloat64(number) AS v FROM numbers(1, 10) UNION ALL SELECT 75, 5)
UNION ALL
SELECT 'B1c counted twice (fold)', timeSeriesDeltaToGrid(300, 300, 15, 300)(toDateTime64(t, 3), v)
FROM (SELECT 15 * number AS t, toFloat64(number) AS v FROM numbers(1, 10) UNION ALL SELECT toDecimal64(75.001, 3), 5)
) ORDER BY c;
-- B2: a counter whose samples arrive as two runs that overlap in time (two parts, or two threads):
--   run A = (10, 10), (30, 5); run B = (20, 20), (40, 15). In time order 10, 20, 5, 15: one reset, of 20.
--   Folding each run and merging the two Summaries gives first 10, last 15, count 4, resets 10 + 20 = 30.
--   b feeds master a sequence with exactly that Summary, so the extrapolation factor is the same.
SELECT * FROM (
SELECT 'B2a master (sorted)' AS c, timeSeriesIncreaseToGrid(40, 40, 10, 40)(toDateTime64(t, 3), v)
FROM values('t UInt32, v Float64', (10, 10), (30, 5), (20, 20), (40, 15))
UNION ALL
SELECT 'B2b runs folded then merged', timeSeriesIncreaseToGrid(40, 40, 10, 40)(toDateTime64(t, 3), v)
FROM values('t UInt32, v Float64', (10, 10), (20, 30), (30, 0), (40, 15))
UNION ALL
-- B3: the same counter as two runs that do not overlap (A = 10, 20; B = 30, 40): merging their Summaries in time
--   order is exact, so this is master's answer for any split of disjoint runs.
SELECT 'B3 disjoint runs (= master)', timeSeriesIncreaseToGrid(40, 40, 10, 40)(toDateTime64(t, 3), v)
FROM values('t UInt32, v Float64', (30, 5), (40, 15), (10, 10), (20, 20))
) ORDER BY c;
