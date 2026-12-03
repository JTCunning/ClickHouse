#!/usr/bin/env bash
# Shows on a master binary that the TimeSeries sink takes the `id` expression from the inner tags table's
# current DEFAULT, which a direct ALTER of that table changes without changing the TimeSeries definition.
# Usage: repro.sh <path to clickhouse binary>. Runs `clickhouse local` in a scratch directory.
set -euo pipefail
B=${1:?usage: repro.sh <clickhouse binary>}
D=$(mktemp -d)
cd "$D"
run() { "$B" local --path "$D/data" --multiquery < /dev/stdin; }

run <<'SQL'
SET enable_time_series_table = 1;
CREATE DATABASE t ENGINE = Atomic;
CREATE TABLE t.ts ENGINE = TimeSeries TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, id);
SQL
INNER=$(echo "SELECT name FROM system.tables WHERE database = 't' AND name LIKE '.inner%tags%'" | run)

run <<SQL
SET enable_time_series_table = 1;
SELECT 'id default before', default_expression FROM system.columns WHERE database = 't' AND table = '$INNER' AND name = 'id' FORMAT TSV;
ALTER TABLE t.\`$INNER\` MODIFY COLUMN id Tuple(UInt64, LowCardinality(UUID))
    DEFAULT tuple(sipHash64(metric_name), toLowCardinality(toUUID('00000000-0000-0000-0000-000000000001')));
SELECT 'id default after', default_expression FROM system.columns WHERE database = 't' AND table = '$INNER' AND name = 'id' FORMAT TSV;
INSERT INTO t.ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'api'}, [(toDateTime64('2026-01-01 00:00:00', 3), 1.)]);
INSERT INTO t.ts (metric_name, tags, samples) VALUES ('http_requests', {'job': 'web'}, [(toDateTime64('2026-01-01 00:00:01', 3), 2.)]);
SELECT 'tags row', tupleElement(id, 2), tags['job'] FROM t.\`$INNER\` ORDER BY tags['job'] FORMAT TSV;
SELECT 'TimeSeries definition shows the new default', position(create_table_query, '00000000-0000-0000-0000-000000000001') > 0
    FROM system.tables WHERE database = 't' AND name = 'ts' FORMAT TSV;
SQL
rm -rf "$D"
