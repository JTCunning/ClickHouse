#!/usr/bin/env bash
# leaves.sh: the CPU profiler's top leaf functions per case of a run.sh tag (default fs1), to see where the raw-sample
# functions spend the CPU their preaggregated twins don't. Env: CH, PORT (19401), TAG, LABELS (quoted SQL list), TOP (9)
set -euo pipefail
CH=${CH:-/root/nerve-workspace/tools/clickhouse/master/clickhouse}; PORT=${PORT:-19401}; TAG=${TAG:-fs1}; TOP=${TOP:-9}
LABELS=${LABELS:-"'D1_24h_2m:rate', 'D1_24h_2m:irate', 'D8_7d_10m:increase', 'D8_7d_10m:idelta'"}
"$CH" client --port "$PORT" --allow_introspection_functions 1 -q "
WITH ids AS (SELECT query_id, splitByChar('|', log_comment)[2] AS label FROM system.query_log
             WHERE type = 'QueryFinish' AND startsWith(log_comment, '$TAG|') AND toInt32(splitByChar('|', log_comment)[3]) > 1
               AND label IN ($LABELS))
SELECT label, substring(demangle(addressToSymbol(trace[1])), 1, 90) AS leaf, count() AS n
FROM system.trace_log JOIN ids USING query_id WHERE trace_type = 'CPU'
GROUP BY label, leaf ORDER BY label, n DESC LIMIT $TOP BY label FORMAT TSV" < /dev/null
