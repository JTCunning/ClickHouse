#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, zookeeper, no-replicated-database
# no-fasttest: needs protobufs and ANTLR4. no-parallel: reads system.events counters. no-replicated-database: ON CLUSTER.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1 --session_timezone=UTC"

$CLIENT -n -q "
DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_plain;
DROP TABLE IF EXISTS ts_repeated;
DROP TABLE IF EXISTS ts_normalized;
DROP TABLE IF EXISTS ts_separate;
DROP TABLE IF EXISTS ts_separate_plain;
DROP TABLE IF EXISTS ts_ns;
DROP TABLE IF EXISTS ts_policy;
DROP TABLE IF EXISTS ts_copy;
DROP TABLE IF EXISTS ts_v16;
DROP TABLE IF EXISTS ts_v16_copy;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_plain ENGINE = TimeSeries;
CREATE TABLE ts_repeated ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_normalized ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_separate ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_separate_plain ENGINE = TimeSeries;
CREATE TABLE ts_policy ENGINE = TimeSeries SETTINGS store_exemplars = 1;
CREATE TABLE ts_ns (samples Array(Tuple(DateTime64(9), Float64))) ENGINE = TimeSeries SETTINGS store_exemplars = 1;
"

echo "-- ON CLUSTER copy gets initiator UUID for v17 and omits EXEMPLARS for v16"
$CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ts_copy ON CLUSTER test_shard_localhost AS ts ENGINE = TimeSeries"
$CLIENT -q "
    SELECT count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '.inner\_id.exemplars.%'
        AND uuid IN (SELECT toUUIDOrZero(extract(query, 'EXEMPLARS INNER UUID \\'([^\\']+)\\''))
                     FROM system.distributed_ddl_queue WHERE query LIKE '%' || currentDatabase() || '%ts_copy%')"
$CLIENT -q "CREATE TABLE ts_v16 ENGINE = TimeSeries SETTINGS version = 16"
$CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ts_v16_copy ON CLUSTER test_shard_localhost AS ts_v16 ENGINE = TimeSeries SETTINGS version = 16"
$CLIENT -q "
    SELECT count() FROM system.distributed_ddl_queue
    WHERE query LIKE '%' || currentDatabase() || '%ts_v16_copy%' AND query NOT LIKE '%EXEMPLARS%'"

USER_PREFIX="user_06301_${CLICKHOUSE_DATABASE}"
$CLIENT -n -q "
DROP USER IF EXISTS ${USER_PREFIX}_granted, ${USER_PREFIX}_revoked, ${USER_PREFIX}_policy, ${USER_PREFIX}_none;
CREATE USER ${USER_PREFIX}_granted, ${USER_PREFIX}_revoked, ${USER_PREFIX}_policy, ${USER_PREFIX}_none;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${USER_PREFIX}_granted, ${USER_PREFIX}_revoked, ${USER_PREFIX}_policy;
REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.ts FROM ${USER_PREFIX}_revoked;
CREATE ROW POLICY policy_06301 ON ${CLICKHOUSE_DATABASE}.ts_policy USING metric_name = 'other_metric' TO ${USER_PREFIX}_policy;
"

BEFORE=$($CLIENT -q "SELECT value FROM system.events WHERE event = 'PrometheusRemoteWriteOutOfOrderExemplars'")
DROPPED_BEFORE=$($CLIENT -q "SELECT value FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedExemplars'")

python3 - "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/prometheus/api/v1" "${CLICKHOUSE_DATABASE}" "${USER_PREFIX}" <<'PYTHON'
import json, struct, sys, urllib.error, urllib.parse, urllib.request

base, database, user_prefix = sys.argv[1], sys.argv[2], sys.argv[3]

def varint(n):
    n &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)

def field(num, data):
    return varint((num << 3) | 2) + varint(len(data)) + data

def labels(pairs):
    return b''.join(field(1, field(1, n.encode()) + field(2, v.encode())) for n, v in pairs)

def series(lbls, samples, exemplars):
    out = labels(lbls)
    for ts, v in samples:
        out += field(2, varint(9) + struct.pack('<d', v) + varint(16) + varint(ts))
    for lb, v, ts in exemplars:
        out += field(3, labels(lb) + varint(17) + struct.pack('<d', v) + varint(24) + varint(ts))
    return field(1, out)

def snappy(data):
    out = bytearray(varint(len(data)))
    for pos in range(0, len(data), 65536):
        chunk = data[pos:pos + 65536]
        n = len(chunk) - 1
        out += bytes([n << 2]) if n < 60 else (bytes([60 << 2, n]) if n < 256 else bytes([61 << 2]) + struct.pack('<H', n))
        out += chunk
    return bytes(out)

T = 1724112000000
DAY_MS = 86400 * 1000
A = [('__name__', 'test_exemplars'), ('job', 'a'), ('instance', '1')]
first = (
    series(A, [(T, 1.0), (T + 60000, 2.0)], [
        ([('trace_id', 't1')], 1.0, T + 1),
        ([('trace_id', 't2'), ('span_id', '')], 2.0, T + 2),
        ([('trace_id', 't2')], 2.0, T + 2),
        ([('trace_id', 'old')], 5.0, T + 1),
        ([('trace_id', 't5')], 1.5, T + 2),
        ([('trace_id', 'x' * 130)], 3.0, T + 3),
        ([('trace_id', 't7')], 3.0, T + 3),
        ([('trace_id', 'tie_a')], 3.0, T + 3),
        ([('trace_id', 'tie_b')], 3.0, T + 3),
        ([('trace_id', 'tie_3')], 3.0, T + 3),
        ([('trace_id', 'tie_2')], 3.0, T + 3),
        ([('trace_id', 'future')], 9.0, 4102444800000),
        ([], 4.0, T + 4),
    ])
    + series([('__name__', 'test_exemplars'), ('job', 'b')], [(T, 1.0), (T + 60000, 2.0)], [([('trace_id', 'b1')], 10.0, T + 5000)])
    + series([('__name__', 'other_metric'), ('job', 'a')], [(T, 1.0), (T + 60000, 2.0)], [([('trace_id', 'c1'), ('span_id', 's1')], 7.25, T + 6000)])
    + series([('__name__', 'no_exemplars')], [(T, 1.0), (T + 60000, 2.0)], [])
)
second = (
    series(A, [(T + 120000, 3.0)], [([], 4.0, T + 4), ([('trace_id', 'r2')], 6.0, T + 7)])
    + series([('__name__', 'day2_only'), ('job', 'd')], [], [([('trace_id', 'd2')], 8.5, T + 2 * DAY_MS + 100)])
)

def write(table, body):
    request = urllib.request.Request(
        base + '/write?' + urllib.parse.urlencode({'database': database, 'table': table}), data=snappy(body),
        headers={'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'})
    try:
        print('write', table, urllib.request.urlopen(request).status)
    except urllib.error.HTTPError as e:
        print('write', table, e.code)

def query(table, params, user=None, method='GET'):
    qs = urllib.parse.urlencode(dict(params, database=database, table=table))
    headers = {'X-ClickHouse-User': user} if user else {}
    if method == 'POST':
        headers['Content-Type'] = 'application/x-www-form-urlencoded'
        req = urllib.request.Request(base + '/query_exemplars', data=qs.encode(), headers=headers)
    else:
        req = urllib.request.Request(base + '/query_exemplars?' + qs, headers=headers)
    try:
        response = urllib.request.urlopen(req)
        code, body = response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        code, body = e.code, e.read().decode()
    if code in (400, 404):
        body = json.loads(body)['errorType']
    if code == 403:
        body = 'forbidden'
    print(code, body.strip())

write('ts', first)
write('ts', second)
write('ts_plain', first)
write('ts_policy', first)

for params in [
    {'query': 'test_exemplars'},
    {'query': 'test_exemplars{job="a"}', 'start': '1724112000.002', 'end': '1724112000.003'},
    {'query': 'test_exemplars{job="b"} or other_metric'},
    {'query': 'rate(test_exemplars{job="a"}[5m])', 'start': '1724112000.004'},
    {'query': 'no_exemplars'},
    {'query': '1 + 1'},
    {'query': 'test_exemplars', 'start': '1724112010', 'end': '1724112005'},
    {'query': 'test_exemplars{'},
    {'query': 'test_exemplars{job=~"a|b"}', 'end': '1724112000.001'},
    {'query': 'day2_only', 'start': '1724284800', 'end': '1724284801'},
    {'query': 'day2_only', 'start': '1724112000', 'end': '1724115600'},
]:
    query('ts', params)

print('-- POST query_exemplars')
query('ts', {'query': 'test_exemplars{job="b"}', 'start': '1724112000', 'end': '1724112010'}, method='POST')

print('-- table without exemplars target')
query('ts_plain', {'query': 'test_exemplars'})

print('-- repeated series entries in one request share newest exemplar')
R = [('__name__', 'repeated_metric'), ('job', 'r')]
write('ts_repeated',
    series(R, [(T, 1.0)], [([('trace_id', 'n2')], 2.0, T + 2)])
    + series(R, [(T + 60000, 2.0)], [
        ([('trace_id', 'n1')], 1.0, T + 1),
        ([('trace_id', 'n2')], 2.0, T + 2),
        ([('trace_id', 'n3')], 3.0, T + 3),
    ]))
query('ts_repeated', {'query': 'repeated_metric'})

print('-- entries differing only in empty or duplicate labels share newest exemplar')
N = [('__name__', 'normalized_metric'), ('job', 'n')]
write('ts_normalized',
    series(N, [(T, 1.0)], [([('trace_id', 'n2')], 2.0, T + 2)])
    + series(N + [('optional', ''), ('job', 'n')], [(T + 60000, 2.0)], [
        ([('trace_id', 'n1')], 1.0, T + 1),
        ([('trace_id', 'n3')], 3.0, T + 3),
    ]))
query('ts_normalized', {'query': 'normalized_metric'})

print('-- exemplar-only remote-write entries without samples')
S = [('__name__', 'requests'), ('job', 'a')]
F = [('__name__', 'refused'), ('job', 'f')]
sep_body = (
    series(S, [(T, 1.0), (T + 60000, 2.0)], [])
    + series(S, [], [([('trace_id', 'a2')], 2.0, T + 2)])
    + series(S, [], [([('trace_id', 'a1')], 1.0, T + 1)])
    + series(F, [], [([('trace_id', 'f1')], 1.0, 4102444800000)])
)
write('ts_separate', sep_body)
write('ts_separate_plain', sep_body)
query('ts_separate', {'query': 'requests'})
query('ts_separate', {'query': 'refused'})

print('-- timestamp overflow rejected')
write('ts_ns', series(N, [], [([('trace_id', 'min')], 1.0, -(1 << 63))]))
write('ts_ns', series(N, [(-(1 << 63), 1.0)], []))
query('ts_ns', {'query': 'normalized_metric'})

print('-- RBAC and row policy')
query('ts', {'query': 'test_exemplars{job="b"}'}, user_prefix + '_granted')
query('ts', {'query': 'test_exemplars{job="b"}'}, user_prefix + '_revoked')
query('ts_policy', {'query': 'test_exemplars{job="b"}'}, user_prefix + '_policy')
query('ts', {'query': '1 + 1'}, user_prefix + '_revoked')
print('-- grant checked before table lookup')
query('ts_missing', {'query': 'test_exemplars'}, user_prefix + '_none')
query('ts_missing', {'query': 'test_exemplars'}, user_prefix + '_granted')
PYTHON

AFTER=$($CLIENT -q "SELECT value FROM system.events WHERE event = 'PrometheusRemoteWriteOutOfOrderExemplars'")
echo "-- out-of-order exemplars counted: $(( ${AFTER:-0} - ${BEFORE:-0} ))"
DROPPED_AFTER=$($CLIENT -q "SELECT value FROM system.events WHERE event = 'PrometheusRemoteWriteDroppedExemplars'")
echo "-- exemplars counted as dropped: $(( ${DROPPED_AFTER:-0} - ${DROPPED_BEFORE:-0} ))"

echo "-- inner exemplars table keeps duplicate written by second request"
EXEMPLARS_TABLE=$($CLIENT -q "SELECT '.inner_id.exemplars.' || toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'ts'")
$CLIENT -q "SELECT timestamp, value, labels FROM \`$EXEMPLARS_TABLE\` ORDER BY timestamp, value, toString(labels)"

echo "-- exemplar-only remote-write series in tags and outer read"
$CLIENT -q "SELECT DISTINCT metric_name FROM timeSeriesTags(currentDatabase(), 'ts_separate') ORDER BY metric_name"
$CLIENT -q "SELECT metric_name, length(samples), exemplars FROM ts_separate FINAL ORDER BY metric_name FORMAT TSV"
$CLIENT -q "SELECT DISTINCT metric_name FROM timeSeriesTags(currentDatabase(), 'ts_separate_plain') ORDER BY metric_name"

$CLIENT -n -q "
DROP TABLE ts;
DROP TABLE ts_plain;
DROP TABLE ts_repeated;
DROP TABLE ts_normalized;
DROP TABLE ts_separate;
DROP TABLE ts_separate_plain;
DROP TABLE ts_ns;
DROP TABLE ts_policy;
DROP TABLE ts_copy;
DROP TABLE ts_v16;
DROP TABLE ts_v16_copy;
DROP ROW POLICY policy_06301 ON ${CLICKHOUSE_DATABASE}.ts_policy;
DROP USER ${USER_PREFIX}_granted, ${USER_PREFIX}_revoked, ${USER_PREFIX}_policy, ${USER_PREFIX}_none;
"
