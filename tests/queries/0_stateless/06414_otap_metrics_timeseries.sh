#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

OTAP_PORT=$($CLICKHOUSE_CLIENT -q "SELECT getServerPort('otap_port')")
if [[ -z "$OTAP_PORT" || "$OTAP_PORT" == "0" ]]; then
    echo "otap_port is not configured" >&2
    exit 1
fi

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS otap_test_ts"
$CLICKHOUSE_CLIENT --enable_time_series_table=1 -q "CREATE TABLE otap_test_ts ENGINE = TimeSeries"

BEFORE_BATCHES=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPReceivedBatches'")
BEFORE_EXEMPLARS=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPDroppedExemplars'")
BEFORE_DELTA=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPDroppedDeltaDataPoints'")

python3 - "$OTAP_PORT" "$CLICKHOUSE_DATABASE" "${CLICKHOUSE_USER:-default}" "${CLICKHOUSE_PASSWORD:-}" "$CLICKHOUSE_LOCAL" <<'PY'
import shlex
import socket
import struct
import subprocess
import sys
import zstandard

otap_port = int(sys.argv[1])
database = sys.argv[2]
user = sys.argv[3]
password = sys.argv[4]
ch_local = sys.argv[5]


def encode_varint(v):
    if v < 0:
        v &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = v & 0x7F
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def pb_varint(field, val):
    return encode_varint((field << 3) | 0) + encode_varint(val)


def pb_bytes(field, data):
    return encode_varint((field << 3) | 2) + encode_varint(len(data)) + data


def encode_batch_arrow_records(batch_id, payloads):
    msg = bytearray()
    msg += pb_varint(1, batch_id)
    for schema_id, payload_type, record_bytes in payloads:
        ap = pb_bytes(1, schema_id.encode()) + pb_varint(2, payload_type) + pb_bytes(3, record_bytes)
        msg += pb_bytes(2, ap)
    return bytes(msg)


def decode_batch_status(buf):
    pos = 0
    batch_id = 0
    status_code = 0
    status_msg = ""
    while pos < len(buf):
        tag = 0
        shift = 0
        while True:
            b = buf[pos]
            pos += 1
            tag |= (b & 0x7F) << shift
            if not (b & 0x80):
                break
            shift += 7
        field = tag >> 3
        wt = tag & 7
        if wt == 0:
            val = 0
            shift = 0
            while True:
                b = buf[pos]
                pos += 1
                val |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            if field == 1:
                batch_id = val
            elif field == 2:
                status_code = val
        elif wt == 2:
            ln = 0
            shift = 0
            while True:
                b = buf[pos]
                pos += 1
                ln |= (b & 0x7F) << shift
                if not (b & 0x80):
                    break
                shift += 7
            data = buf[pos:pos + ln]
            pos += ln
            if field == 3:
                status_msg = data.decode("utf-8", errors="replace")
        else:
            raise RuntimeError(f"Unexpected protobuf wire type {wt}")
    return batch_id, status_code, status_msg


def arrow_stream_from_sql(sql, compression="zstd", low_card_dict=True):
    cmd = shlex.split(ch_local) + [
        "--query",
        f"{sql} FORMAT ArrowStream SETTINGS "
        f"output_format_arrow_low_cardinality_as_dictionary={1 if low_card_dict else 0}, "
        f"output_format_arrow_compression_method='{compression}', "
        f"output_format_arrow_string_as_string=1",
    ]
    res = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return res.stdout


def split_arrow_ipc_messages(stream_bytes):
    msgs = []
    pos = 0
    while pos + 8 <= len(stream_bytes):
        cont, meta_len = struct.unpack_from("<II", stream_bytes, pos)
        if cont != 0xFFFFFFFF:
            raise RuntimeError(f"Unexpected Arrow IPC marker {cont:#x} at {pos}")
        if meta_len == 0:
            break
        start = pos
        meta_start = pos + 8
        meta = stream_bytes[meta_start:meta_start + meta_len]
        root = struct.unpack_from("<I", meta, 0)[0]
        voff = struct.unpack_from("<i", meta, root)[0]
        vt = root - voff
        vsize = struct.unpack_from("<H", meta, vt)[0]

        def foff(i):
            o = 4 + 2 * i
            return struct.unpack_from("<H", meta, vt + o)[0] if o < vsize else 0

        ht_off = foff(1)
        hdr_off = foff(2)
        bl_off = foff(3)
        ht = meta[root + ht_off] if ht_off else 0
        bl = struct.unpack_from("<q", meta, root + bl_off)[0] if bl_off else 0
        end = meta_start + meta_len + bl
        msgs.append((ht, stream_bytes[start:end], meta_len, hdr_off, root))
        pos = end
    return msgs


def build_delta_utf8_dict_batch_v5(dict_id, strings):
    # Forward-laid-out FlatBuffer (exact byte positions, zero ambiguity):
    offsets = [0]
    raw_bytes = bytearray()
    for s in strings:
        b = s.encode("utf-8")
        raw_bytes += b
        offsets.append(len(raw_bytes))
    offsets_buf = struct.pack(f"<{len(offsets)}i", *offsets)
    pad1 = (-len(offsets_buf)) & 7
    data_offset = len(offsets_buf) + pad1
    body = offsets_buf + (b"\x00" * pad1) + bytes(raw_bytes)
    body += b"\x00" * ((-len(body)) & 7)

    # Layout of FlatBuffer metadata (all 8-byte fields 8-byte aligned for strict FlatBuffer Verifier):
    #   0: root uoffset -> Message table at 40
    #   4: Message vtable (12 bytes): vsize=12, tsize=24, f0_ver=4, f1_htype=6, f2_hdr=8, f3_bodylen=16
    #  16: DictionaryBatch vtable (10 bytes): vsize=10, tsize=20, f0_id=8, f1_data=4, f2_isDelta=16
    #  26: RecordBatch vtable (10 bytes): vsize=10, tsize=20, f0_len=8, f1_nodes=4, f2_buffers=16
    #  40: Message table (24 bytes, 40..63):
    #      +0: soffset=36, +4: version=4, +6: header_type=2, +8: header -> 64 (rel 16), +16: bodyLength(i64 @ 56)
    #  64: DictionaryBatch table (20 bytes, 64..83):
    #      +0: soffset=48, +4: data -> 88 (rel 20), +8: id(i64 @ 72), +16: isDelta=1
    #  88: RecordBatch table (20 bytes, 88..107):
    #      +0: soffset=62, +4: nodes -> 116 (rel 24), +8: length(i64 @ 96), +16: buffers -> 140 (rel 36)
    # 116: nodes_vec (len @ 116, FieldNode @ 120..135 — 8-byte aligned!)
    # 140: buffers_vec (len @ 140, 3 Buffers @ 144..191 — 8-byte aligned!)
    meta = bytearray(192)
    struct.pack_into("<I", meta, 0, 40)
    struct.pack_into("<HHHHHH", meta, 4, 12, 24, 4, 6, 8, 16)
    struct.pack_into("<HHHHH", meta, 16, 10, 20, 8, 4, 16)
    struct.pack_into("<HHHHH", meta, 26, 10, 20, 8, 4, 16)

    # Message at 40
    struct.pack_into("<ihBxI4xq", meta, 40, 40 - 4, 4, 2, 64 - 48, len(body))
    # DictionaryBatch at 64 (+4 data->88, +8 id, +16 isDelta=1)
    struct.pack_into("<iIqB", meta, 64, 64 - 16, 88 - 68, dict_id, 1)
    # RecordBatch at 88 (+4 nodes->116, +8 length, +16 buffers->140)
    struct.pack_into("<iIqI", meta, 88, 88 - 26, 116 - 92, len(strings), 140 - 104)
    # nodes_vec at 116
    struct.pack_into("<Iqq", meta, 116, 1, len(strings), 0)
    # buffers_vec at 140
    struct.pack_into(
        "<Iqqqqqq",
        meta,
        140,
        3,
        0, 0,
        0, len(offsets_buf),
        data_offset, len(raw_bytes),
    )

    return struct.pack("<II", 0xFFFFFFFF, len(meta)) + bytes(meta) + body


def read_dict_batch_id(raw_msg):
    meta_len = struct.unpack_from("<I", raw_msg, 4)[0]
    meta = raw_msg[8:8 + meta_len]
    root = struct.unpack_from("<I", meta, 0)[0]
    voff = struct.unpack_from("<i", meta, root)[0]
    vt = root - voff
    hdr_off_slot = struct.unpack_from("<H", meta, vt + 4 + 2 * 2)[0]
    dict_rel = struct.unpack_from("<I", meta, root + hdr_off_slot)[0]
    dict_tbl = root + hdr_off_slot + dict_rel
    d_voff = struct.unpack_from("<i", meta, dict_tbl)[0]
    d_vt = dict_tbl - d_voff
    d_vsize = struct.unpack_from("<H", meta, d_vt)[0]
    id_off = struct.unpack_from("<H", meta, d_vt + 4)[0] if d_vsize > 4 else 0
    return struct.unpack_from("<q", meta, dict_tbl + id_off)[0] if id_off else 0


def hpack_int(prefix_bits, first_byte_mask, val):
    max_prefix = (1 << prefix_bits) - 1
    if val < max_prefix:
        return bytes([first_byte_mask | val])
    out = bytearray([first_byte_mask | max_prefix])
    val -= max_prefix
    while val >= 128:
        out.append((val & 0x7F) | 0x80)
        val >>= 7
    out.append(val)
    return bytes(out)


def hpack_str(s):
    b = s.encode("utf-8")
    return hpack_int(7, 0x00, len(b)) + b


def hpack_encode_headers(headers):
    out = bytearray()
    for k, v in headers:
        out.append(0x00)  # literal without indexing, new name
        out += hpack_str(k)
        out += hpack_str(v)
    return bytes(out)


def h2_frame(ftype, flags, stream_id, payload):
    ln = len(payload)
    return bytes([(ln >> 16) & 0xFF, (ln >> 8) & 0xFF, ln & 0xFF, ftype, flags]) + struct.pack(">I", stream_id & 0x7FFFFFFF) + payload


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise RuntimeError("Unexpected EOF on HTTP/2 connection")
        buf += chunk
    return bytes(buf)


def run_otap_stream(encoding, batches, extra_headers=None):
    sock = socket.create_connection(("127.0.0.1", otap_port), timeout=30.0)
    try:
        sock.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        sock.sendall(h2_frame(0x04, 0x00, 0, b""))  # SETTINGS
        sock.sendall(h2_frame(0x08, 0x00, 0, struct.pack(">I", 16 * 1024 * 1024)))  # WINDOW_UPDATE

        hdrs = [
            (":method", "POST"),
            (":scheme", "http"),
            (":path", "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics"),
            (":authority", f"127.0.0.1:{otap_port}"),
            ("content-type", "application/grpc"),
            ("te", "trailers"),
            ("grpc-accept-encoding", "identity,gzip,deflate,zstd,zstdarrow2"),
            ("x-clickhouse-user", user),
            ("x-clickhouse-database", database),
            ("x-clickhouse-table", "otap_test_ts"),
        ]
        if password:
            hdrs.append(("x-clickhouse-key", password))
        if encoding != "identity":
            hdrs.append(("grpc-encoding", encoding))
        if extra_headers:
            hdrs.extend(extra_headers)

        sock.sendall(h2_frame(0x01, 0x04, 1, hpack_encode_headers(hdrs)))  # HEADERS END_HEADERS

        cctx = zstandard.ZstdCompressor(level=2)
        dctx = zstandard.ZstdDecompressor()

        for batch_bytes in batches:
            if encoding == "identity":
                frame = struct.pack(">BI", 0, len(batch_bytes)) + batch_bytes
            else:
                comp = cctx.compress(batch_bytes)
                frame = struct.pack(">BI", 1, len(comp)) + comp
            off = 0
            while off < len(frame):
                chunk = frame[off:off + 16384]
                sock.sendall(h2_frame(0x00, 0x00, 1, chunk))
                off += len(chunk)

        # Half-close request stream after queuing all batches.
        sock.sendall(h2_frame(0x00, 0x01, 1, b""))

        recv_buf = bytearray()
        statuses = []
        stream_ended = False
        while not stream_ended:
            fhdr = recv_exact(sock, 9)
            ln = (fhdr[0] << 16) | (fhdr[1] << 8) | fhdr[2]
            ftype = fhdr[3]
            flags = fhdr[4]
            sid = struct.unpack(">I", fhdr[5:9])[0] & 0x7FFFFFFF
            payload = recv_exact(sock, ln) if ln else b""

            if ftype == 0x04 and not (flags & 0x01):  # server SETTINGS
                sock.sendall(h2_frame(0x04, 0x01, 0, b""))  # SETTINGS ACK
            elif ftype == 0x06 and not (flags & 0x01):  # PING
                sock.sendall(h2_frame(0x06, 0x01, 0, payload))
            elif ftype == 0x00 and sid == 1:  # DATA
                data = payload
                if flags & 0x08:
                    pad_len = data[0]
                    data = data[1:len(data) - pad_len]
                recv_buf += data
                while len(recv_buf) >= 5:
                    cflag, mlen = struct.unpack_from(">BI", recv_buf, 0)
                    if len(recv_buf) < 5 + mlen:
                        break
                    body = bytes(recv_buf[5:5 + mlen])
                    del recv_buf[:5 + mlen]
                    if cflag == 1:
                        body = dctx.decompress(body)
                    statuses.append(decode_batch_status(body))
                if flags & 0x01:
                    stream_ended = True
            elif ftype == 0x01 and sid == 1:  # HEADERS / trailers
                if flags & 0x01:
                    stream_ended = True
            elif ftype == 0x03 and sid == 1:  # RST_STREAM
                err = struct.unpack(">I", payload[:4])[0]
                raise RuntimeError(f"Received RST_STREAM error_code={err}")
            elif ftype == 0x07:  # GOAWAY
                err = struct.unpack(">I", payload[4:8])[0]
                if err != 0:
                    raise RuntimeError(f"Received GOAWAY error_code={err} debug={payload[8:]}")
                break

        return statuses
    finally:
        sock.close()


# ---- Stream 1: grpc-encoding=zstdarrow2, Arrow IPC ZSTD ----
# Metrics 1..6 (delta-encoded id = 1,1,1,1,1,1 -> 1,2,3,4,5,6):
# 1: Gauge 'http.req.active'
# 2: Cumulative monotonic Sum 'http.req.count'
# 3: Delta monotonic Sum 'http.delta.dropped' (must be dropped)
# 4: Explicit Histogram 'http.req.latency' unit 's' -> NHCB schema=-53
# 5: Exponential Histogram 'http.exp.latency' unit 's' scale=10 -> downscaled schema=8
# 6: Summary 'http.summary.bytes' unit 'By'
ts_base_ns = 1700000000_000_000_000

univariate_1 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, resource Tuple(id UInt16, schema_url LowCardinality(String)), scope Tuple(id UInt16, name LowCardinality(String), version LowCardinality(String)), metric_type UInt8, name LowCardinality(String), unit LowCardinality(String), aggregation_temporality Int32, is_monotonic Bool',
    (1, (1, 'https://otel.test/1'), (1, 'checkout.scope', '1.2'), 1, 'http.req.active', '',   0, false),
    (1, (0, 'https://otel.test/1'), (0, 'checkout.scope', '1.2'), 2, 'http.req.count',  '1',  2, true),
    (1, (0, 'https://otel.test/1'), (0, 'checkout.scope', '1.2'), 2, 'http.delta.drop', '1',  1, true),
    (1, (0, 'https://otel.test/1'), (0, 'checkout.scope', '1.2'), 3, 'http.req.latency','s',  2, false),
    (1, (0, 'https://otel.test/1'), (0, 'checkout.scope', '1.2'), 4, 'http.exp.latency','s',  2, false),
    (1, (0, 'https://otel.test/1'), (0, 'checkout.scope', '1.2'), 5, 'http.summary.sz', 'By', 2, false)
)
""", compression="zstd")

res_attrs_1 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'parent_id UInt16, key LowCardinality(String), type UInt8, str LowCardinality(String)',
    (1, 'service.name',           1, 'checkout'),
    (1, 'service.namespace',      1, 'shop'),
    (1, 'service.instance.id',    1, 'pod-1'),
    (1, 'deployment.environment', 1, 'staging'),
    (1, 'host.arch',              1, 'amd64')
)
""", compression="zstd")

scope_attrs_1 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'parent_id UInt16, key LowCardinality(String), type UInt8, str LowCardinality(String)',
    (1, 'scope.team', 1, 'payments')
)
""", compression="zstd")

# Number data points (delta id=1,1,1,1 -> 1,2,3,4; delta parent_id=1,0,1,1 -> 1,1,2,3):
# dp 1 (metric 1, gauge): double=42.5 at t=0
# dp 2 (metric 1, gauge): flags=1 (staleness marker) at t=+60s
# dp 3 (metric 2, cumulative sum): int=100 at t=0
# dp 4 (metric 3, delta sum): int=999 at t=0 (must be dropped)
num_dps_1 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Nullable(Float64), int_value Nullable(Int64), flags UInt32',
    (1, 1, {ts_base_ns},                42.5, NULL, 0),
    (1, 0, {ts_base_ns + 60_000_000_000}, 0.0, NULL, 1),
    (1, 1, {ts_base_ns},                NULL, 100,  0),
    (1, 1, {ts_base_ns},                NULL, 999,  0)
)
""", compression="zstd")

# Number DP attrs:
# Rows 1 & 2 share (key='method', type=1, str='GET') with parent_id=[1, 1] -> quasi-delta decodes to [1, 2]!
# Row 3: parent_id=3, CBOR Map {"a":1} (0xa1616101)
# Row 4: parent_id=3, CBOR Slice [1,"x"] (0x82016178)
num_dp_attrs_1 = arrow_stream_from_sql("""
SELECT
    parent_id,
    key,
    type,
    str,
    unhex(ser_hex) AS ser
FROM VALUES(
    'parent_id UInt32, key LowCardinality(String), type UInt8, str LowCardinality(String), ser_hex String',
    (1, 'method',     1, 'GET', ''),
    (1, 'method',     1, 'GET', ''),
    (3, 'meta.map',   5, '',    'a1616101'),
    (3, 'meta.slice', 6, '',    '82016178')
)
""", compression="zstd")

# Explicit Histogram DP (parent_id=4 -> metric 4)
hist_dps_1 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, count UInt64, sum Float64, explicit_bounds Array(Float64), bucket_counts Array(UInt64), flags UInt32',
    (1, 4, {ts_base_ns}, 10, 5.5, [0.1, 0.5, 1.0], [2, 5, 2, 1], 0)
)
""", compression="zstd")

# Exponential Histogram DP (parent_id=5 -> metric 5, scale=10 -> downscales by factor 4 to schema=8)
exp_hist_dps_1 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, count UInt64, sum Float64, scale Int32, zero_count UInt64, zero_threshold Float64, positive Tuple(offset Int32, bucket_counts Array(UInt64)), negative Tuple(offset Int32, bucket_counts Array(UInt64)), flags UInt32',
    (1, 5, {ts_base_ns}, 6, 3.0, 10, 1, 0.001, (0, [1, 2, 1, 1]), (0, []), 0)
)
""", compression="zstd")

# Summary DP (parent_id=6 -> metric 6)
summary_dps_1 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, count UInt64, sum Float64, quantile Array(Tuple(quantile Float64, value Float64)), flags UInt32',
    (1, 6, {ts_base_ns}, 4, 1024.0, [(0.5, 200.0), (0.99, 500.0)], 0)
)
""", compression="zstd")

# Exemplars (payload type 21 = NUMBER_DP_EXEMPLARS, 3 rows -> skipped before IPC decode!)
exemplars_1 = arrow_stream_from_sql("""
SELECT * FROM VALUES('id UInt32, parent_id UInt32', (1, 1), (2, 1), (3, 3))
""", compression="none")

def strip_eos(stream_bytes):
    return b"".join(m[1] for m in split_arrow_ipc_messages(stream_bytes))

batch_1 = encode_batch_arrow_records(101, [
    ("u1", 10, strip_eos(univariate_1)),
    ("r1", 1, strip_eos(res_attrs_1)),
    ("s1", 2, strip_eos(scope_attrs_1)),
    ("n1", 11, strip_eos(num_dps_1)),
    ("na1", 15, strip_eos(num_dp_attrs_1)),
    ("h1", 13, strip_eos(hist_dps_1)),
    ("eh1", 14, strip_eos(exp_hist_dps_1)),
    ("sm1", 12, strip_eos(summary_dps_1)),
    ("ex1", 19, strip_eos(exemplars_1)),
])

st1 = run_otap_stream("zstdarrow2", [batch_1])
assert st1 == [(101, 0, "")], f"Stream 1 unexpected statuses: {st1}"

# ---- Stream 2: grpc-encoding=zstd, multi-batch with dictionary delta + schema reset ----
# Build a 2-batch persistent stream for UNIVARIATE_METRICS:
# First batch has dict ['otap.stream.gauge'] (idx 0).
# Second batch (same schema_id 'm1') sends a delta DictionaryBatch appending 'otap.delta.gauge' (idx 1)
# and a RecordBatch whose name index is 1 (we build a 2-row table where row 1 uses idx 0 and row 2 uses idx 1,
# then take only row 2 via LIMIT 1 OFFSET 1 on the dictionary-encoded stream or slice via two single-dict batches!).
# Even cleaner: generate stream A with single value 'otap.stream.gauge', stream B with two values
# ('otap.stream.gauge', 'otap.delta.gauge') where we patch DictionaryBatch of value 'otap.delta.gauge' to isDelta=true
# and build a RecordBatch referencing dict index 1!
u2_a = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String)',
    (1, 1, 'otap.stream.gauge')
)
""", compression="none")
n2_a = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 1, {ts_base_ns}, 10.0, 0)
)
""", compression="none")

# For delta dictionary: generate a single-entry dictionary batch with 'otap.delta.gauge' and patch isDelta=true,
# and generate a RecordBatch with 2 rows ('otap.stream.gauge', 'otap.delta.gauge') -> wait: its RecordBatch
# has indices [0, 1], which matches dict ['otap.stream.gauge', 'otap.delta.gauge'] after delta append!
u2_two_rows = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String)',
    (1, 1, 'otap.stream.gauge'),
    (1, 1, 'otap.delta.gauge')
)
""", compression="none")

orig_dict_msgs = [m[1] for m in split_arrow_ipc_messages(u2_a) if m[0] == 2]
assert len(orig_dict_msgs) == 1
name_dict_id = read_dict_batch_id(orig_dict_msgs[0])
delta_dict_msg = build_delta_utf8_dict_batch_v5(name_dict_id, ["otap.delta.gauge"])
two_row_rb_msgs = [m[1] for m in split_arrow_ipc_messages(u2_two_rows) if m[0] == 3]
assert len(two_row_rb_msgs) == 1
u2_b_continuation = delta_dict_msg + two_row_rb_msgs[0]

n2_b_src = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 2, {ts_base_ns + 10_000_000_000}, 20.0, 0)
)
""", compression="none")
n2_b_continuation = b"".join(m[1] for m in split_arrow_ipc_messages(n2_b_src) if m[0] == 3)

# Batch 3 on same stream: schema_id changes from 'm1' -> 'm2' (schema reset!)
u2_c = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String), unit LowCardinality(String)',
    (1, 1, 'otap.reset.gauge', 's')
)
""", compression="zstd")
n2_c = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 1, {ts_base_ns + 20_000_000_000}, 30.0, 0)
)
""", compression="zstd")

b2_1 = encode_batch_arrow_records(201, [("m1", 10, strip_eos(u2_a)), ("n2", 11, strip_eos(n2_a))])
b2_2 = encode_batch_arrow_records(202, [("m1", 10, u2_b_continuation), ("n2", 11, n2_b_continuation)])
b2_3 = encode_batch_arrow_records(203, [("m2", 10, strip_eos(u2_c)), ("n2_reset", 11, strip_eos(n2_c))])

st2 = run_otap_stream("zstd", [b2_1, b2_2, b2_3])
assert sorted(st2) == [(201, 0, ""), (202, 0, ""), (203, 0, "")], f"Stream 2 unexpected statuses: {st2}"

# ---- Stream 3: grpc-encoding=identity ----
u3 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String)',
    (1, 1, 'otap.identity.gauge')
)
""", compression="none")
n3 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 1, {ts_base_ns}, 7.0, 0)
)
""", compression="none")
b3 = encode_batch_arrow_records(301, [("m3", 10, strip_eos(u3)), ("n3", 11, strip_eos(n3))])
st3 = run_otap_stream("identity", [b3])
assert st3 == [(301, 0, "")], f"Stream 3 unexpected statuses: {st3}"

# ---- Stream 4: async_insert=1, wait_for_async_insert=0 with long timeout (flushed via SYSTEM FLUSH ASYNC INSERT QUEUE) ----
u4 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String)',
    (1, 1, 'otap.nowait.gauge')
)
""", compression="none")
n4 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 1, {ts_base_ns}, 19.0, 0)
)
""", compression="none")
b4 = encode_batch_arrow_records(401, [("m4", 10, strip_eos(u4)), ("n4", 11, strip_eos(n4))])
st4 = run_otap_stream(
    "identity",
    [b4],
    extra_headers=[
        ("x-clickhouse-setting-async_insert", "1"),
        ("x-clickhouse-setting-wait_for_async_insert", "0"),
        ("x-clickhouse-setting-async_insert_use_adaptive_busy_timeout", "0"),
        ("x-clickhouse-setting-async_insert_busy_timeout_max_ms", "600000"),
    ],
)
assert st4 == [(401, 0, "")], f"Stream 4 unexpected statuses: {st4}"

# ---- Stream 5: async_insert=0 synchronous insert ----
u5 = arrow_stream_from_sql("""
SELECT * FROM VALUES(
    'id UInt16, metric_type UInt8, name LowCardinality(String)',
    (1, 1, 'otap.sync.gauge')
)
""", compression="none")
n5 = arrow_stream_from_sql(f"""
SELECT * FROM VALUES(
    'id UInt32, parent_id UInt16, time_unix_nano Int64, double_value Float64, flags UInt32',
    (1, 1, {ts_base_ns}, 23.0, 0)
)
""", compression="none")
b5 = encode_batch_arrow_records(501, [("m5", 10, strip_eos(u5)), ("n5", 11, strip_eos(n5))])
st5 = run_otap_stream(
    "identity",
    [b5],
    extra_headers=[("x-clickhouse-setting-async_insert", "0")],
)
assert st5 == [(501, 0, "")], f"Stream 5 unexpected statuses: {st5}"

print("streams_ok")
PY

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE ${CLICKHOUSE_DATABASE}.otap_test_ts"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log, asynchronous_insert_log"

$CLICKHOUSE_CLIENT -q "
SELECT
    count() > 0 AS has_async_flush_query_log
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND query_kind = 'AsyncInsertFlush'
  AND has(tables, '${CLICKHOUSE_DATABASE}.otap_test_ts')
"

$CLICKHOUSE_CLIENT -q "
SELECT
    count() >= 6 AS has_async_insert_log
FROM system.asynchronous_insert_log
WHERE event_date >= yesterday()
  AND database = '${CLICKHOUSE_DATABASE}'
  AND table = 'otap_test_ts'
  AND status = 'Ok'
"

$CLICKHOUSE_CLIENT -q "
SELECT
    t.metric_name,
    t.tags,
    count() AS pts,
    arraySort(groupArray((toUnixTimestamp(s.timestamp), if(isNaN(s.value), -999999, s.value)))) AS samples
FROM timeSeriesSamples(otap_test_ts) AS d
ARRAY JOIN d.samples AS s
INNER JOIN (
    SELECT id, metric_name, tags
    FROM timeSeriesTags(otap_test_ts)
    GROUP BY id, metric_name, tags
) AS t USING (id)
GROUP BY t.metric_name, t.tags
ORDER BY t.metric_name, t.tags
"

$CLICKHOUSE_CLIENT -q "
SELECT
    t.metric_name,
    t.tags,
    h.count_int,
    h.sum,
    h.schema,
    h.zero_count_int,
    h.zero_threshold,
    h.positive_int,
    h.negative_int,
    h.custom_values
FROM timeSeriesSamples(otap_test_ts) AS s
ARRAY JOIN s.histograms AS h
INNER JOIN (
    SELECT id, metric_name, tags
    FROM timeSeriesTags(otap_test_ts)
    GROUP BY id, metric_name, tags
) AS t USING (id)
ORDER BY t.metric_name
"

$CLICKHOUSE_CLIENT --enable_time_series_aggregate_functions=1 -q "
SELECT
    tags,
    value
FROM prometheusQuery(otap_test_ts, 'http_req_active{job=\"shop/checkout\",method=\"GET\"}', 1700000000)
"

$CLICKHOUSE_CLIENT --enable_time_series_aggregate_functions=1 -q "
SELECT count()
FROM prometheusQuery(otap_test_ts, 'http_req_active{job=\"shop/checkout\",method=\"GET\"}', 1700000060)
"

$CLICKHOUSE_CLIENT -q "
INSERT INTO otap_test_ts (metric_name, tags, samples) VALUES
    ('otap_identity_gauge', {'__name__': 'otap_identity_gauge'}, [(toDateTime64(1700000030, 3), 8.0)]),
    ('http_req_active', {'__name__': 'http_req_active', 'deployment_environment': 'staging', 'instance': 'pod-1', 'job': 'shop/checkout', 'method': 'GET', 'otel_scope_name': 'checkout.scope', 'otel_scope_version': '1.2', 'scope_team': 'payments'}, [(toDateTime64(1700000030, 3), 50.0)])
"

$CLICKHOUSE_CLIENT -q "
SELECT metric_name, countDistinct(id)
FROM timeSeriesTags(otap_test_ts)
WHERE metric_name IN ('otap_identity_gauge', 'http_req_active')
GROUP BY metric_name
ORDER BY metric_name
"

AFTER_BATCHES=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPReceivedBatches'")
AFTER_EXEMPLARS=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPDroppedExemplars'")
AFTER_DELTA=$($CLICKHOUSE_CLIENT -q "SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'OTAPDroppedDeltaDataPoints'")

echo "events_ok $((AFTER_BATCHES - BEFORE_BATCHES >= 7)) $((AFTER_EXEMPLARS - BEFORE_EXEMPLARS >= 3)) $((AFTER_DELTA - BEFORE_DELTA >= 1))"

$CLICKHOUSE_CLIENT -q "DROP TABLE otap_test_ts"
