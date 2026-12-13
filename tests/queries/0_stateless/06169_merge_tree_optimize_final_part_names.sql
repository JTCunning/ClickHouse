-- The parts that merges of a plain MergeTree produce have no mutation version when there is no mutation:
-- OPTIMIZE FINAL merges `all_1_1_0`, `all_2_2_0` and `all_3_3_0` into `all_1_3_1`, and then merges that into `all_1_3_2`.
-- Three parts of one row each are too few for a background merge, so the levels come from the two OPTIMIZE alone.

DROP TABLE IF EXISTS t_optimize_final_part_names;

CREATE TABLE t_optimize_final_part_names (k UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_optimize_final_part_names VALUES (1);
INSERT INTO t_optimize_final_part_names VALUES (2);
INSERT INTO t_optimize_final_part_names VALUES (3);

SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_optimize_final_part_names' AND active ORDER BY name;

OPTIMIZE TABLE t_optimize_final_part_names FINAL;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_optimize_final_part_names' AND active ORDER BY name;

OPTIMIZE TABLE t_optimize_final_part_names FINAL;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_optimize_final_part_names' AND active ORDER BY name;

SELECT count(), sum(k) FROM t_optimize_final_part_names;

DROP TABLE t_optimize_final_part_names;
