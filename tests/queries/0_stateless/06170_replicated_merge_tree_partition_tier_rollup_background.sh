#!/usr/bin/env bash
# Tags: zookeeper
# Tag zookeeper: the test needs a ReplicatedMergeTree table

# A ReplicatedMergeTree with `partition_tier_rollup_policy` rolls the expired 3-hour partitions of a day up into the
# partition of the day in the background, without OPTIMIZE, also when each of them has a single part, so that no regular
# merge is possible in any partition.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_tier_rollup_replicated (_tier UInt8, ts DateTime('UTC'), k UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_tier_rollup_replicated', 'r1')
    PARTITION BY (_tier, multiIf(_tier = 0, toUInt64(toYYYYMMDD(ts)) * 100 + intDiv(toHour(ts), 3) * 3, _tier = 1, toUInt64(toYYYYMMDD(ts)), toUInt64(toYYYYMM(ts))))
    ORDER BY k
    SETTINGS partition_tier_rollup_policy = '36500d:3h,36501d:1d,inf:1mo'"

# One part in each of two 3-hour windows of the day before yesterday.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO t_tier_rollup_replicated
    SELECT 0, toStartOfDay(now('UTC')) - INTERVAL 2 DAY + toIntervalHour(if(number < 3, 1, 4)), number FROM numbers(5)"

query_parts="
    SELECT substring(partition_id, 1, 1) AS tier, count() AS parts, sum(rows) AS total_rows
    FROM system.parts
    WHERE database = currentDatabase() AND table = 't_tier_rollup_replicated' AND active AND rows > 0
    GROUP BY tier
    ORDER BY tier"

$CLICKHOUSE_CLIENT -q "$query_parts"

# The 3-hour partitions expire one hour after the end of their day.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_tier_rollup_replicated MODIFY SETTING partition_tier_rollup_policy = '1h:3h,36501d:1d,inf:1mo'"

deadline=$((EPOCHSECONDS + 60))
while clickhouse_test_time_left && ((EPOCHSECONDS < deadline)); do
    remaining=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.parts
        WHERE database = currentDatabase() AND table = 't_tier_rollup_replicated' AND active AND rows > 0 AND startsWith(partition_id, '0-')")
    [[ $remaining == 0 ]] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "$query_parts"
$CLICKHOUSE_CLIENT -q "SELECT _tier, count(), sum(k) FROM t_tier_rollup_replicated GROUP BY _tier ORDER BY _tier"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_tier_rollup_replicated SYNC"
