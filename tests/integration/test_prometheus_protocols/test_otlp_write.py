import gzip
import json
import struct
import zlib

import pytest
import requests
import zstandard

from helpers.cluster import ClickHouseCluster
from .prometheus_test_utils import (
    execute_query_via_http_api,
    send_protobuf_to_remote_write,
    convert_time_series_to_protobuf,
)


cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    main_configs=["configs/prometheus.xml"],
    user_configs=["configs/allow_experimental_time_series_table.xml"],
)


# Minimal wire-exact protobuf encoder/decoder for opentelemetry.proto.collector.metrics.v1
# and google.rpc.Status, avoiding runtime protobuf version coupling in tests.
def _encode_varint(value):
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _encode_sint32(value):
    return _encode_varint((value << 1) ^ (value >> 31))


def _field_varint(field_num, value):
    return _encode_varint((field_num << 3) | 0) + _encode_varint(value)


def _field_fixed64(field_num, value):
    return _encode_varint((field_num << 3) | 1) + struct.pack("<Q", value)


def _field_double(field_num, value):
    return _encode_varint((field_num << 3) | 1) + struct.pack("<d", value)


def _field_bytes(field_num, payload):
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(payload)) + payload


def _encode_kv(key, value):
    if isinstance(value, bool):
        any_val = _field_varint(2, 1 if value else 0)
    elif isinstance(value, int):
        any_val = _field_varint(3, value)
    elif isinstance(value, float):
        any_val = _field_double(4, value)
    else:
        any_val = _field_bytes(1, str(value))
    return _field_bytes(1, key) + _field_bytes(2, any_val)


def _encode_number_dp(ts_ns, value, attrs=None, start_ts_ns=0, flags=0):
    buf = bytearray()
    for k, v in (attrs or {}).items():
        buf += _field_bytes(7, _encode_kv(k, v))
    if start_ts_ns:
        buf += _field_fixed64(2, start_ts_ns)
    buf += _field_fixed64(3, ts_ns)
    if isinstance(value, int):
        buf += _field_fixed64(6, value & ((1 << 64) - 1))
    else:
        buf += _field_double(4, float(value))
    if flags:
        buf += _field_varint(8, flags)
    return bytes(buf)


def _encode_histogram_dp(ts_ns, count, bucket_counts, explicit_bounds, sum_val=None, attrs=None, flags=0):
    buf = bytearray()
    for k, v in (attrs or {}).items():
        buf += _field_bytes(9, _encode_kv(k, v))
    buf += _field_fixed64(3, ts_ns)
    buf += _field_fixed64(4, count)
    if sum_val is not None:
        buf += _field_double(5, float(sum_val))
    packed_counts = b"".join(struct.pack("<Q", c) for c in bucket_counts)
    if packed_counts:
        buf += _field_bytes(6, packed_counts)
    packed_bounds = b"".join(struct.pack("<d", float(b)) for b in explicit_bounds)
    if packed_bounds:
        buf += _field_bytes(7, packed_bounds)
    if flags:
        buf += _field_varint(10, flags)
    return bytes(buf)


def _encode_exp_buckets(offset, bucket_counts):
    buf = bytearray()
    if offset:
        buf += _encode_varint((1 << 3) | 0) + _encode_sint32(offset)
    packed = b"".join(_encode_varint(c) for c in bucket_counts)
    if packed:
        buf += _field_bytes(2, packed)
    return bytes(buf)


def _encode_exp_histogram_dp(
    ts_ns, scale, count, zero_count, positive=(0, []), negative=(0, []), sum_val=None, zero_threshold=0.0, attrs=None, flags=0
):
    buf = bytearray()
    for k, v in (attrs or {}).items():
        buf += _field_bytes(1, _encode_kv(k, v))
    buf += _field_fixed64(3, ts_ns)
    buf += _field_fixed64(4, count)
    if sum_val is not None:
        buf += _field_double(5, float(sum_val))
    if scale:
        buf += _encode_varint((6 << 3) | 0) + _encode_sint32(scale)
    if zero_count:
        buf += _field_fixed64(7, zero_count)
    if positive[1]:
        buf += _field_bytes(8, _encode_exp_buckets(*positive))
    if negative[1]:
        buf += _field_bytes(9, _encode_exp_buckets(*negative))
    if flags:
        buf += _field_varint(10, flags)
    if zero_threshold:
        buf += _field_double(12, zero_threshold)
    return bytes(buf)


def _encode_summary_dp(ts_ns, count, sum_val, quantiles, attrs=None, flags=0):
    buf = bytearray()
    for k, v in (attrs or {}).items():
        buf += _field_bytes(7, _encode_kv(k, v))
    buf += _field_fixed64(3, ts_ns)
    buf += _field_fixed64(4, count)
    buf += _field_double(5, float(sum_val))
    for q, v in quantiles:
        qv = _field_double(1, float(q)) + _field_double(2, float(v))
        buf += _field_bytes(6, qv)
    if flags:
        buf += _field_varint(8, flags)
    return bytes(buf)


def _encode_metric(name, description="", unit="", gauge=None, sum_data=None, histogram=None, exp_histogram=None, summary=None):
    buf = bytearray()
    buf += _field_bytes(1, name)
    if description:
        buf += _field_bytes(2, description)
    if unit:
        buf += _field_bytes(3, unit)
    if gauge is not None:
        g_buf = b"".join(_field_bytes(1, dp) for dp in gauge)
        buf += _field_bytes(5, g_buf)
    if sum_data is not None:
        dps, temporality, is_monotonic = sum_data
        s_buf = bytearray()
        for dp in dps:
            s_buf += _field_bytes(1, dp)
        s_buf += _field_varint(2, temporality)
        if is_monotonic:
            s_buf += _field_varint(3, 1)
        buf += _field_bytes(7, bytes(s_buf))
    if histogram is not None:
        dps, temporality = histogram
        h_buf = bytearray()
        for dp in dps:
            h_buf += _field_bytes(1, dp)
        h_buf += _field_varint(2, temporality)
        buf += _field_bytes(9, bytes(h_buf))
    if exp_histogram is not None:
        dps, temporality = exp_histogram
        eh_buf = bytearray()
        for dp in dps:
            eh_buf += _field_bytes(1, dp)
        eh_buf += _field_varint(2, temporality)
        buf += _field_bytes(10, bytes(eh_buf))
    if summary is not None:
        sm_buf = b"".join(_field_bytes(1, dp) for dp in summary)
        buf += _field_bytes(11, sm_buf)
    return bytes(buf)


def _encode_export_request(resource_metrics_list):
    buf = bytearray()
    for resource_attrs, scope_info, metrics in resource_metrics_list:
        res_buf = b"".join(_field_bytes(1, _encode_kv(k, v)) for k, v in (resource_attrs or {}).items())
        sm_buf = bytearray()
        if scope_info:
            s_name, s_ver, s_attrs, s_schema = scope_info
            sc_buf = bytearray()
            if s_name:
                sc_buf += _field_bytes(1, s_name)
            if s_ver:
                sc_buf += _field_bytes(2, s_ver)
            for k, v in (s_attrs or {}).items():
                sc_buf += _field_bytes(3, _encode_kv(k, v))
            sm_buf += _field_bytes(1, bytes(sc_buf))
            for m in metrics:
                sm_buf += _field_bytes(2, m)
            if s_schema:
                sm_buf += _field_bytes(3, s_schema)
        else:
            for m in metrics:
                sm_buf += _field_bytes(2, m)
        rm_buf = _field_bytes(1, res_buf) + _field_bytes(2, bytes(sm_buf))
        buf += _field_bytes(1, rm_buf)
    return bytes(buf)


def _decode_varint(data, pos):
    shift = 0
    val = 0
    while True:
        b = data[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7


def _decode_fields(data):
    fields = {}
    pos = 0
    while pos < len(data):
        tag, pos = _decode_varint(data, pos)
        field_num = tag >> 3
        wire_type = tag & 7
        if wire_type == 0:
            val, pos = _decode_varint(data, pos)
        elif wire_type == 2:
            length, pos = _decode_varint(data, pos)
            val = data[pos : pos + length]
            pos += length
        else:
            raise AssertionError(f"Unexpected wire type {wire_type}")
        fields[field_num] = val
    return fields


def query_promql(query, timestamp):
    return json.loads(
        execute_query_via_http_api(node.ip_address, 9093, "/api/v1/query", query, timestamp)
    )


def send_otlp(payload_bytes, path="/v1/metrics", encoding="", content_type="application/x-protobuf", params=None):
    headers = {"Content-Type": content_type}
    body = payload_bytes
    if encoding == "gzip":
        body = gzip.compress(payload_bytes)
        headers["Content-Encoding"] = "gzip"
    elif encoding == "deflate":
        body = zlib.compress(payload_bytes)
        headers["Content-Encoding"] = "deflate"
    elif encoding == "zstd":
        body = zstandard.compress(payload_bytes)
        headers["Content-Encoding"] = "zstd"
    elif encoding:
        headers["Content-Encoding"] = encoding

    url = f"http://{node.ip_address}:9093{path}"
    return requests.post(url, data=body, headers=headers, params=params)


@pytest.fixture(scope="module", autouse=True)
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(autouse=True)
def create_table():
    node.query("CREATE TABLE prometheus ENGINE=TimeSeries")
    try:
        yield
    finally:
        node.query("DROP TABLE IF EXISTS prometheus SYNC")


def test_otlp_gauge_and_target_info_parity():
    ts_s = 1724112000
    ts_ns = ts_s * 1_000_000_000
    req = _encode_export_request([
        (
            {
                "service.name": "checkout",
                "service.namespace": "shop",
                "service.instance.id": "pod-1",
                "k8s.cluster.name": "prod-us",
            },
            ("my.scope", "1.2.3", {"env": "prod"}, "https://opentelemetry.io/schemas/1.26.0"),
            [
                _encode_metric(
                    "example.request.latency",
                    description="Request latency",
                    unit="ms",
                    gauge=[
                        _encode_number_dp(
                            ts_ns,
                            42.5,
                            attrs={"http.method": "GET", "http.status_code": 200},
                            start_ts_ns=ts_ns - 60_000_000_000,
                        )
                    ],
                )
            ],
        )
    ])

    resp = send_otlp(req, path="/v1/metrics", encoding="gzip")
    assert resp.status_code == 200, resp.text
    assert resp.headers["Content-Type"].startswith("application/x-protobuf")
    assert resp.content == b""

    res = query_promql("example_request_latency_milliseconds", ts_s)
    assert res["result"] == [
        {
            "metric": {
                "__name__": "example_request_latency_milliseconds",
                "http_method": "GET",
                "http_status_code": "200",
                "instance": "pod-1",
                "job": "shop/checkout",
            },
            "value": [ts_s, "42.5"],
        }
    ]

    ti = query_promql("target_info", ts_s)
    assert ti["result"] == [
        {
            "metric": {
                "__name__": "target_info",
                "instance": "pod-1",
                "job": "shop/checkout",
                "k8s_cluster_name": "prod-us",
            },
            "value": [ts_s, "1"],
        }
    ]

    meta = requests.get(f"http://{node.ip_address}:9093/api/v1/metadata").json()
    assert meta["status"] == "success"
    assert meta["data"]["example_request_latency_milliseconds"] == [
        {"type": "gauge", "help": "Request latency", "unit": "milliseconds"}
    ]


def test_otlp_api_v1_route_and_encodings():
    ts_s = 1724112010
    for idx, encoding in enumerate(["", "gzip", "deflate", "zstd"]):
        ts = ts_s + idx
        req = _encode_export_request([
            (
                {"service.name": "api"},
                None,
                [_encode_metric("enc.test", gauge=[_encode_number_dp(ts * 1_000_000_000, float(idx + 1), {"enc": encoding or "raw"})])],
            )
        ])
        resp = send_otlp(req, path="/combined/otlp/v1/metrics", encoding=encoding)
        assert resp.status_code == 200, resp.text

    res = query_promql("count(enc_test)", ts_s + 3)
    assert res["result"][0]["value"][1] == "4"


def test_otlp_json_and_custom_translation_settings():
    ts_s = 1724112020
    payload = {
        "resourceMetrics": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "payments"}},
                        {"key": "k8s.pod.name", "value": {"stringValue": "pay-0"}},
                    ]
                },
                "scopeMetrics": [
                    {
                        "scope": {"name": "meter", "version": "1.0"},
                        "metrics": [
                            {
                                "name": "http.requests",
                                "unit": "1",
                                "sum": {
                                    "aggregationTemporality": 2,
                                    "isMonotonic": True,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": str(ts_s * 1_000_000_000),
                                            "asInt": "7",
                                            "attributes": [{"key": "code", "value": {"stringValue": "200"}}],
                                        }
                                    ],
                                },
                            }
                        ],
                    }
                ],
            }
        ]
    }
    resp = send_otlp(
        json.dumps(payload).encode("utf-8"),
        path="/otlp_custom/v1/metrics",
        content_type="application/json",
    )
    assert resp.status_code == 200, resp.text
    assert resp.headers["Content-Type"].startswith("application/json")

    res = query_promql("http_requests", ts_s)
    assert res["result"] == [
        {
            "metric": {
                "__name__": "http_requests",
                "code": "200",
                "job": "payments",
                "k8s_pod_name": "pay-0",
            },
            "value": [ts_s, "7"],
        }
    ]
    # target_info disabled on /otlp_custom/v1/metrics
    ti = query_promql("target_info", ts_s)
    assert ti["result"] == []


def test_otlp_explicit_histogram_classic_and_summary():
    ts_s = 1724112030
    ts_ns = ts_s * 1_000_000_000
    req = _encode_export_request([
        (
            {"service.name": "svc"},
            None,
            [
                _encode_metric(
                    "http.duration",
                    unit="s",
                    histogram=(
                        [
                            _encode_histogram_dp(
                                ts_ns,
                                count=5,
                                bucket_counts=[1, 2, 1, 1],
                                explicit_bounds=[0.1, 0.5, 1.0],
                                sum_val=2.3,
                                attrs={"route": "/pay"},
                            )
                        ],
                        2,
                    ),
                ),
                _encode_metric(
                    "rpc.size",
                    unit="By",
                    summary=[
                        _encode_summary_dp(
                            ts_ns, count=10, sum_val=1024.0, quantiles=[(0.5, 100.0), (0.99, 500.0)]
                        )
                    ],
                ),
            ],
        )
    ])
    resp = send_otlp(req, path="/v1/metrics")
    assert resp.status_code == 200, resp.text

    buckets = query_promql("http_duration_seconds_bucket", ts_s)["result"]
    by_le = {row["metric"]["le"]: row["value"][1] for row in buckets}
    assert by_le == {"0.1": "1", "0.5": "3", "1": "4", "+Inf": "5"}

    h_sum = query_promql("http_duration_seconds_sum", ts_s)
    assert h_sum["result"][0]["value"][1] == "2.3"

    quantiles = query_promql("rpc_size_bytes", ts_s)["result"]
    by_q = {row["metric"]["quantile"]: row["value"][1] for row in quantiles}
    assert by_q == {"0.5": "100", "0.99": "500"}


def test_otlp_exponential_histogram_and_nhcb():
    ts_s = 1724112040
    ts_ns = ts_s * 1_000_000_000
    req = _encode_export_request([
        (
            {"service.name": "svc"},
            None,
            [
                _encode_metric(
                    "exp.latency",
                    unit="s",
                    exp_histogram=(
                        [
                            _encode_exp_histogram_dp(
                                ts_ns,
                                scale=1,
                                count=6,
                                zero_count=1,
                                positive=(0, [2, 3]),
                                sum_val=4.5,
                            )
                        ],
                        2,
                    ),
                ),
                _encode_metric(
                    "nhcb.latency",
                    unit="s",
                    histogram=(
                        [
                            _encode_histogram_dp(
                                ts_ns,
                                count=4,
                                bucket_counts=[1, 2, 1],
                                explicit_bounds=[0.1, 1.0],
                                sum_val=1.5,
                            )
                        ],
                        2,
                    ),
                ),
            ],
        )
    ])
    resp = send_otlp(req, path="/v1/metrics", params={"convert_histograms_to_nhcb": "true"})
    assert resp.status_code == 200, resp.text

    rows = node.query(
        "SELECT metric_name, h.schema, h.count_int, h.zero_count_int, h.sum, h.positive_int, h.custom_values "
        "FROM timeSeriesSamples(prometheus) s "
        "INNER JOIN timeSeriesTags(prometheus) t USING (id) "
        "ARRAY JOIN s.histograms AS h "
        "ORDER BY metric_name FORMAT TSV"
    ).strip().splitlines()
    assert rows == [
        "exp_latency_seconds\t1\t6\t1\t4.5\t[(1,2),(2,3)]\t[]",
        "nhcb_latency_seconds\t-53\t4\t0\t1.5\t[(0,1),(1,2),(2,1)]\t[0.1,1]",
    ]


def test_otlp_delta_partial_success_and_errors():
    ts_s = 1724112050
    ts_ns = ts_s * 1_000_000_000
    req = _encode_export_request([
        (
            {"service.name": "svc"},
            None,
            [
                _encode_metric("good.gauge", gauge=[_encode_number_dp(ts_ns, 9.0)]),
                _encode_metric(
                    "delta.sum",
                    sum_data=([_encode_number_dp(ts_ns, 1), _encode_number_dp(ts_ns + 1_000_000_000, 2)], 1, True),
                ),
            ],
        )
    ])
    resp = send_otlp(req, path="/v1/metrics")
    assert resp.status_code == 200, resp.text
    fields = _decode_fields(resp.content)
    assert 1 in fields
    partial = _decode_fields(fields[1])
    assert partial[1] == 2
    assert b"CUMULATIVE" in partial[2]

    # Good gauge was still written
    res = query_promql("good_gauge", ts_s)
    assert res["result"][0]["value"][1] == "9"

    # Corrupt gzip returns 400 with binary google.rpc.Status
    bad_gzip = requests.post(
        f"http://{node.ip_address}:9093/v1/metrics",
        data=b"not-valid-gzip",
        headers={"Content-Type": "application/x-protobuf", "Content-Encoding": "gzip"},
    )
    assert bad_gzip.status_code == 400
    assert bad_gzip.headers["Content-Type"].startswith("application/x-protobuf")
    status_fields = _decode_fields(bad_gzip.content)
    assert status_fields[1] == 3  # INVALID_ARGUMENT
    assert len(status_fields[2]) > 0

    # Unsupported media type returns 415
    bad_ct = requests.post(
        f"http://{node.ip_address}:9093/v1/metrics",
        data=b"{}",
        headers={"Content-Type": "text/plain"},
    )
    assert bad_ct.status_code == 415

    # Non-POST returns 405
    get_resp = requests.get(f"http://{node.ip_address}:9093/v1/metrics")
    assert get_resp.status_code == 405


def test_otlp_scope_collision_utf8_and_stale_marker():
    ts_s = 1724112060
    ts_ns = ts_s * 1_000_000_000
    req = _encode_export_request([
        (
            {"service.name": "svc"},
            ("my.meter", "2.0", {"lib": "otel"}, "https://opentelemetry.io/schemas/1.26.0"),
            [
                _encode_metric(
                    "collision.gauge",
                    gauge=[
                        _encode_number_dp(ts_ns, 1.0, attrs={"a-b": "first", "a.b": "second"}),
                        _encode_number_dp(ts_ns + 10_000_000_000, 0.0, attrs={"a-b": "first", "a.b": "second"}, flags=1),
                    ],
                )
            ],
        )
    ])
    resp = send_otlp(req, path="/v1/metrics", params={"promote_scope_metadata": "true"})
    assert resp.status_code == 200, resp.text

    res = query_promql("collision_gauge", ts_s)
    assert res["result"] == [
        {
            "metric": {
                "__name__": "collision_gauge",
                "a_b": "first;second",
                "job": "svc",
                "otel_scope_lib": "otel",
                "otel_scope_name": "my.meter",
                "otel_scope_schema_url": "https://opentelemetry.io/schemas/1.26.0",
                "otel_scope_version": "2.0",
            },
            "value": [ts_s, "1"],
        }
    ]
    # After the stale marker at ts_s + 10, the series disappears from PromQL reads
    stale_res = query_promql("collision_gauge", ts_s + 15)
    assert stale_res["result"] == []

    # NoTranslation preserves UTF-8 dots in metric and label names
    utf8_req = _encode_export_request([
        (
            {"service.name": "utf8svc"},
            None,
            [_encode_metric("http.server.duration", unit="s", gauge=[_encode_number_dp(ts_ns, 3.5, attrs={"http.route": "/v1"})])],
        )
    ])
    utf8_resp = send_otlp(utf8_req, path="/v1/metrics", params={"translation_strategy": "NoTranslation"})
    assert utf8_resp.status_code == 200, utf8_resp.text
    utf8_res = query_promql('{"http.server.duration"}', ts_s)
    assert utf8_res["result"] == [
        {
            "metric": {
                "__name__": "http.server.duration",
                "http.route": "/v1",
                "job": "utf8svc",
            },
            "value": [ts_s, "3.5"],
        }
    ]


def test_otlp_pre_v12_drops_histograms_with_partial_success():
    ts_s = 1724112070
    ts_ns = ts_s * 1_000_000_000
    node.query("CREATE TABLE prometheus_v11 ENGINE=TimeSeries SETTINGS version = 11")
    try:
        req = _encode_export_request([
            (
                {"service.name": "legacy"},
                None,
                [
                    _encode_metric("legacy.gauge", gauge=[_encode_number_dp(ts_ns, 5.0)]),
                    _encode_metric(
                        "legacy.exp",
                        exp_histogram=([_encode_exp_histogram_dp(ts_ns, scale=0, count=2, zero_count=2)], 2),
                    ),
                ],
            )
        ])
        resp = send_otlp(req, path="/otlp_dynamic/v1/metrics", params={"table": "default.prometheus_v11"})
        assert resp.status_code == 200, resp.text
        fields = _decode_fields(resp.content)
        assert 1 in fields
        partial = _decode_fields(fields[1])
        assert partial[1] == 1
        assert b"version 11" in partial[2]

        gauge_rows = node.query("SELECT count() FROM timeSeriesData(prometheus_v11)").strip()
        assert gauge_rows == "1"
    finally:
        node.query("DROP TABLE IF EXISTS prometheus_v11 SYNC")


def test_otlp_wire_encodings_multimember_gzip_and_malformed():
    ts_s = 1724112080
    ts_ns = ts_s * 1_000_000_000

    # 1. Multi-member concatenated gzip and multi-frame zstd fallback paths
    req1 = _encode_export_request([
        ({"service.name": "multi"}, None, [_encode_metric("multi.gz.one", gauge=[_encode_number_dp(ts_ns, 11.0)])])
    ])
    req2 = _encode_export_request([
        ({"service.name": "multi"}, None, [_encode_metric("multi.gz.two", gauge=[_encode_number_dp(ts_ns, 22.0)])])
    ])
    concat_gz = gzip.compress(req1) + gzip.compress(req2)
    resp_gz = requests.post(
        f"http://{node.ip_address}:9093/v1/metrics",
        data=concat_gz,
        headers={"Content-Type": "application/x-protobuf", "Content-Encoding": "gzip"},
    )
    assert resp_gz.status_code == 200, resp_gz.text
    assert query_promql("multi_gz_one", ts_s)["result"][0]["value"][1] == "11"
    assert query_promql("multi_gz_two", ts_s)["result"][0]["value"][1] == "22"

    cctx = zstandard.ZstdCompressor()
    req3 = _encode_export_request([
        ({"service.name": "multi"}, None, [_encode_metric("multi.zst.one", gauge=[_encode_number_dp(ts_ns, 33.0)])])
    ])
    req4 = _encode_export_request([
        ({"service.name": "multi"}, None, [_encode_metric("multi.zst.two", gauge=[_encode_number_dp(ts_ns, 44.0)])])
    ])
    resp_zst = requests.post(
        f"http://{node.ip_address}:9093/v1/metrics",
        data=cctx.compress(req3) + cctx.compress(req4),
        headers={"Content-Type": "application/x-protobuf", "Content-Encoding": "zstd"},
    )
    assert resp_zst.status_code == 200, resp_zst.text
    assert query_promql("multi_zst_one", ts_s)["result"][0]["value"][1] == "33"
    assert query_promql("multi_zst_two", ts_s)["result"][0]["value"][1] == "44"

    # 2. Unpacked Histogram (WT 1 fixed64/double) + unpacked ExponentialHistogram Buckets (WT 0 varint)
    unpacked_hdp = bytearray()
    unpacked_hdp += _field_fixed64(3, ts_ns)
    unpacked_hdp += _field_fixed64(4, 5)
    unpacked_hdp += _field_double(5, 12.5)
    for bc in (2, 2, 1):
        unpacked_hdp += _field_fixed64(6, bc)
    for b in (0.5, 2.0):
        unpacked_hdp += _field_double(7, b)
    hist_msg = _field_bytes(1, bytes(unpacked_hdp)) + _field_varint(2, 2)

    unpacked_pos = _encode_varint((1 << 3) | 0) + _encode_sint32(0) + _field_varint(2, 3) + _field_varint(2, 4)
    unpacked_ehdp = (
        _field_fixed64(3, ts_ns)
        + _field_fixed64(4, 8)
        + _field_double(5, 20.0)
        + _encode_varint((6 << 3) | 0) + _encode_sint32(1)
        + _field_fixed64(7, 1)
        + _field_bytes(8, unpacked_pos)
    )
    exp_msg = _field_bytes(1, unpacked_ehdp) + _field_varint(2, 2)

    # 3. Adjacent multi-sample coalescing + out-of-order protobuf fields (Resource after ScopeMetrics, Sum flags after data_points)
    sum_ooo = (
        _field_bytes(1, _encode_number_dp(ts_ns, 10.0))
        + _field_bytes(1, _encode_number_dp(ts_ns + 15_000_000_000, 25.0))
        + _field_bytes(1, _encode_number_dp(ts_ns, 3.0, attrs={"k": "v"}))
        + _field_bytes(1, _encode_number_dp(ts_ns + 15_000_000_000, 7.0, attrs={"k": "v"}))
        + _field_varint(2, 2)
        + _field_varint(3, 1)
    )
    sm_ooo = (
        _field_bytes(2, _field_bytes(1, "unpacked.hist") + _field_bytes(9, hist_msg))
        + _field_bytes(2, _field_bytes(1, "unpacked.exp") + _field_bytes(10, exp_msg))
        + _field_bytes(2, _field_bytes(1, "ooo.counter") + _field_bytes(7, sum_ooo))
    )
    res_ooo = _field_bytes(1, _encode_kv("service.name", "wiretest"))
    # Put scope_metrics (field 2) BEFORE resource (field 1)
    rm_ooo = _field_bytes(2, sm_ooo) + _field_bytes(1, res_ooo)
    resp_ooo = send_otlp(_field_bytes(1, rm_ooo), path="/v1/metrics")
    assert resp_ooo.status_code == 200, resp_ooo.text

    assert query_promql('unpacked_hist_bucket{le="0.5"}', ts_s)["result"][0]["value"][1] == "2"
    assert query_promql('unpacked_hist_bucket{le="2"}', ts_s)["result"][0]["value"][1] == "4"
    assert query_promql('unpacked_hist_bucket{le="+Inf"}', ts_s)["result"][0]["value"][1] == "5"
    exp_rows = node.query(
        "SELECT metric_name, h.schema, h.count_int, h.zero_count_int, h.sum, h.positive_int "
        "FROM timeSeriesSamples(prometheus) s "
        "INNER JOIN timeSeriesTags(prometheus) t USING (id) "
        "ARRAY JOIN s.histograms AS h "
        "WHERE metric_name = 'unpacked_exp' FORMAT TSV"
    ).strip().splitlines()
    assert exp_rows == ["unpacked_exp\t1\t8\t1\t20\t[(1,3),(2,4)]"]
    assert query_promql('ooo_counter_total{job="wiretest",k=""}', ts_s + 15)["result"][0]["value"][1] == "25"
    assert query_promql('ooo_counter_total{job="wiretest",k="v"}', ts_s + 15)["result"][0]["value"][1] == "7"

    # 4. Malformed wire payloads return HTTP 400 INVALID_ARGUMENT
    bad_utf8_metric = _field_bytes(1, _field_bytes(2, _field_bytes(2, _field_bytes(1, b"\xff\xfe"))))
    for bad_payload in (
        b"\x00",            # field number 0
        b"\x08\x80",        # truncated varint
        b"\x0a\x10abc",     # truncated length-delimited slice
        b"\x0e",            # invalid wire type 6
        bad_utf8_metric,    # invalid UTF-8 in proto3 string field
    ):
        bad_resp = send_otlp(bad_payload, path="/v1/metrics")
        assert bad_resp.status_code == 400, f"Expected 400 for {bad_payload!r}, got {bad_resp.status_code}"
        status_fields = _decode_fields(bad_resp.content)
        assert status_fields[1] == 3

