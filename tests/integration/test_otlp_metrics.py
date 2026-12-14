import json
from datetime import datetime, timezone, timedelta

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceResponse,
)
from sentry_relay.consts import DataCategory

from .test_spansv2_otel import parse_google_rpc_status
from .asserts import matches_any, time_within_delta, only_items
from .consts import Outcome

GRPC_INVALID_ARGUMENT = 3
GRPC_RESOURCE_EXHAUSTED = 8
GRPC_UNAUTHENTICATED = 16


def test_otlp_metrics_protobuf_success_response(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry)

    response = relay.send_otel_metrics(
        project_id,
        headers={"Content-Type": "application/x-protobuf"},
        bytes=b"",
    )

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/x-protobuf"
    assert ExportMetricsServiceResponse.FromString(response.content) == (
        ExportMetricsServiceResponse()
    )


def test_otlp_metrics_unsupported_media_type_returns_status(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry)

    response = relay.send_otel_metrics(
        project_id,
        headers={"Content-Type": "text/plain"},
        bytes=b"",
        raise_for_status=False,
    )

    assert response.status_code == 415
    assert response.headers["content-type"] == "application/json"
    assert response.json()["code"] == GRPC_INVALID_ARGUMENT


def test_otlp_metrics_missing_auth_returns_status(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry)

    response = relay.post(
        f"/api/{project_id}/integration/otlp/v1/metrics",
        headers={"Content-Type": "application/x-protobuf"},
        json={"resourceMetrics": []},
    )

    assert response.status_code == 401
    assert response.headers["content-type"] == "application/x-protobuf"
    status = parse_google_rpc_status(response.content)
    assert status.code == GRPC_UNAUTHENTICATED
    assert status.message == "missing authorization information"


def test_otlp_metrics_json_success_response_with_content_type_parameters(
    mini_sentry, relay
):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    relay = relay(mini_sentry)

    response = relay.send_otel_metrics(
        project_id,
        headers={"Content-Type": "application/json; charset=utf-8"},
        json={"resourceMetrics": []},
    )

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {}


def test_otlp_metrics_rate_limit_returns_status_and_retry_headers(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    project_config["config"]["quotas"] = [
        {
            "id": "test_otlp_metrics_rate_limit",
            "categories": ["trace_metric"],
            "limit": 0,
            "window": 60,
            "reasonCode": "otlp_rate_limited",
        }
    ]
    relay = relay(mini_sentry)

    # Make sure project config is available.
    relay.send_event(project_id, {"message": "warm project cache"})
    _ = mini_sentry.get_captured_envelope().get_event()

    response = relay.send_otel_metrics(
        project_id,
        headers={"Content-Type": "application/json"},
        json={"resourceMetrics": []},
        raise_for_status=False,
    )

    assert response.status_code == 429
    assert response.headers["retry-after"]
    assert response.headers["x-sentry-rate-limits"]
    assert response.headers["content-type"] == "application/json"
    assert response.json()["code"] == GRPC_RESOURCE_EXHAUSTED


def test_otlp_metrics_oversized_body_returns_status(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry, options={"limits": {"max_container_size": 1}})

    response = relay.send_otel_metrics(
        project_id,
        headers={"Content-Type": "application/json"},
        bytes=b"{}",
        raise_for_status=False,
    )

    assert response.status_code == 413
    assert response.headers["content-type"] == "application/json"
    assert response.json()["code"] == GRPC_RESOURCE_EXHAUSTED


def test_otlp_metrics_requires_feature(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
    ]
    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)
    ts_nanos = str(int(ts.timestamp() * 1e6) * 1000)

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            {
                                "name": "queue.size",
                                "gauge": {
                                    "dataPoints": [
                                        {"timeUnixNano": ts_nanos, "asDouble": 1.5}
                                    ]
                                },
                            }
                        ]
                    }
                ]
            }
        ]
    }

    response = relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    assert mini_sentry.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.TRACE_METRIC,
            "outcome": Outcome.INVALID,
            "reason": "feature_disabled",
            "quantity": 1,
        },
        {
            "category": DataCategory.TRACE_METRIC_BYTE,
            "outcome": Outcome.INVALID,
            "reason": "feature_disabled",
            "quantity": len(response.request.body),
        },
    ]
    assert mini_sentry.captured_envelopes.empty()


def test_otlp_metrics_expanded_size_limit(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(
        mini_sentry, options={"limits": {"max_expanded_trace_metrics_size": 1}}
    )

    ts = datetime.now(timezone.utc)
    ts_nanos = str(int(ts.timestamp() * 1e6) * 1000)

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            {
                                "name": "queue.size",
                                "gauge": {
                                    "dataPoints": [
                                        {"timeUnixNano": ts_nanos, "asDouble": 1.5}
                                    ]
                                },
                            }
                        ]
                    }
                ]
            }
        ]
    }

    response = relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    assert mini_sentry.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.TRACE_METRIC,
            "outcome": Outcome.INVALID,
            "reason": "request_too_large",
            "quantity": 1,
        },
        {
            "category": DataCategory.TRACE_METRIC_BYTE,
            "outcome": Outcome.INVALID,
            "reason": "request_too_large",
            "quantity": len(response.request.body),
        },
    ]
    assert mini_sentry.captured_envelopes.empty()


def test_otlp_metrics_conversion(
    mini_sentry, relay, relay_with_processing, relay_credentials, items_consumer
):
    """Test OTLP metrics conversion through an internal Relay."""
    items_consumer = items_consumer()
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    project_config["config"]["retentions"] = {
        "traceMetric": {"standard": 30, "downsampled": 13 * 30},
    }

    # Histograms are only accepted from internal Relays.
    credentials = relay_credentials()
    relay = relay(
        relay_with_processing(static_credentials=credentials),
        credentials=credentials,
    )

    ts = datetime.now(timezone.utc)
    ts_nanos = str(int(ts.timestamp() * 1e6) * 1000)

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            {
                                "name": "http.requests",
                                "sum": {
                                    "aggregationTemporality": 1,
                                    "isMonotonic": True,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "asInt": "3",
                                            "exemplars": [
                                                {
                                                    "timeUnixNano": ts_nanos,
                                                    "asInt": "1",
                                                    "traceId": "6c9f0aa809149214e37ac744924ad71d",
                                                }
                                            ],
                                        }
                                    ],
                                },
                            },
                            {
                                "name": "queue.size",
                                "gauge": {
                                    "dataPoints": [
                                        {"timeUnixNano": ts_nanos, "asDouble": 1.5}
                                    ]
                                },
                            },
                            {
                                "name": "http.server.duration",
                                "unit": "ms",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "3",
                                            "sum": 30.0,
                                            "min": 5.0,
                                            "max": 15.0,
                                            "bucketCounts": ["1", "2"],
                                            "explicitBounds": [10.0],
                                            "exemplars": [
                                                {
                                                    "timeUnixNano": ts_nanos,
                                                    "asDouble": 12.0,
                                                    "traceId": "5b8efff798038103d269b633813fc60c",
                                                }
                                            ],
                                        }
                                    ],
                                },
                            },
                        ]
                    }
                ]
            }
        ]
    }

    relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    def item(name, metric_type, value, size, attributes, trace_id=matches_any()):
        return {
            "attributes": {
                f"sentry._internal.cooccuring.name.{name}": {"boolValue": True},
                "sentry._internal.point_id": {"stringValue": matches_any()},
                "sentry.metric_name": {"stringValue": name},
                "sentry.metric_type": {"stringValue": metric_type},
                "sentry.origin": {"stringValue": "auto.otlp.metrics"},
                "sentry.payload_size_bytes": {"intValue": str(size)},
                "sentry.timestamp_precise": {
                    "intValue": time_within_delta(
                        ts,
                        delta=timedelta(seconds=0),
                        expect_resolution="ns",
                        precision="us",
                    )
                },
                "sentry.value": {"doubleValue": value},
                **attributes,
            },
            "clientSampleRate": 1.0,
            "downsampledRetentionDays": 390,
            "itemId": matches_any(),
            "itemType": "TRACE_ITEM_TYPE_METRIC",
            "organizationId": "1",
            "outcomes": {
                "categoryCount": [
                    {"dataCategory": DataCategory.TRACE_METRIC, "quantity": "1"},
                    {
                        "dataCategory": DataCategory.TRACE_METRIC_BYTE,
                        "quantity": str(size),
                    },
                ],
                "keyId": "123",
            },
            "projectId": "42",
            "received": time_within_delta(),
            "retentionDays": 30,
            "serverSampleRate": 1.0,
            "timestamp": time_within_delta(ts, delta=timedelta(seconds=1)),
            "traceId": trace_id,
        }

    items = items_consumer.get_items(n=5)
    items.sort(
        key=lambda item: (
            item["attributes"]["sentry.metric_name"]["stringValue"],
            item["attributes"]["sentry.metric_type"]["stringValue"],
        )
    )
    assert items == [
        item(
            "http.requests",
            "counter",
            3.0,
            108,
            {"sentry.metric_unit": {"stringValue": "none"}},
        ),
        item(
            "http.requests",
            "exemplar",
            1.0,
            108,
            {"sentry.metric_unit": {"stringValue": "none"}},
            trace_id="6c9f0aa809149214e37ac744924ad71d",
        ),
        item(
            "http.server.duration",
            "exemplar",
            12.0,
            115,
            {"sentry.metric_unit": {"stringValue": "millisecond"}},
            trace_id="5b8efff798038103d269b633813fc60c",
        ),
        item(
            "http.server.duration",
            "histogram",
            30.0,
            454,
            {
                "sentry.metric_unit": {"stringValue": "millisecond"},
                "sentry._internal.bucket_counts": {
                    "arrayValue": {"values": [{"intValue": "1"}, {"intValue": "2"}]}
                },
                "sentry._internal.bucket_lowers": {
                    "arrayValue": {
                        "values": [{"doubleValue": 5.0}, {"doubleValue": 10.0}]
                    }
                },
                "sentry._internal.bucket_uppers": {
                    "arrayValue": {
                        "values": [{"doubleValue": 10.0}, {"doubleValue": 15.0}]
                    }
                },
                "sentry._internal.histogram_count": {"intValue": "3"},
                "sentry._internal.histogram_min": {"doubleValue": 5.0},
                "sentry._internal.histogram_max": {"doubleValue": 15.0},
                "sentry._internal.histogram_kind": {"stringValue": "explicit"},
                "sentry._internal.histogram_merge_shift": {"intValue": "0"},
            },
        ),
        item(
            "queue.size",
            "gauge",
            1.5,
            105,
            {"sentry.metric_unit": {"stringValue": "none"}},
        ),
    ]

    # Every exemplar belongs to its data point.
    point_ids = [item["attributes"]["sentry._internal.point_id"] for item in items]
    assert point_ids[0] == point_ids[1]
    assert point_ids[2] == point_ids[3]


def test_otlp_metrics_downscaled_histogram(
    mini_sentry, relay_with_processing, items_consumer
):
    """Histograms with more than 32 non-empty buckets merge neighbouring buckets."""
    items_consumer = items_consumer()
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    project_config["config"]["retentions"] = {
        "traceMetric": {"standard": 30, "downsampled": 13 * 30},
    }

    relay = relay_with_processing()

    ts = datetime.now(timezone.utc)
    ts_nanos = str(int(ts.timestamp() * 1e6) * 1000)

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            {
                                "name": "http.server.duration",
                                "unit": "ms",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "41",
                                            "sum": 840.75,
                                            "min": 0.5,
                                            "max": 40.5,
                                            "bucketCounts": ["1"] * 41,
                                            "explicitBounds": [
                                                float(i) for i in range(1, 41)
                                            ],
                                        }
                                    ],
                                },
                            }
                        ]
                    }
                ]
            }
        ]
    }

    relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    # The 41 buckets are merged in pairs into 21 buckets.
    lowers = [0.5] + [float(i) for i in range(2, 41, 2)]
    uppers = [float(i) for i in range(2, 41, 2)] + [40.5]
    counts = [2] * 20 + [1]

    def array(value_type, values):
        return {"arrayValue": {"values": [{value_type: value} for value in values]}}

    assert items_consumer.get_items(n=1) == [
        {
            "attributes": {
                "sentry._internal.cooccuring.name.http.server.duration": {
                    "boolValue": True
                },
                "sentry._internal.point_id": {"stringValue": matches_any()},
                "sentry._internal.bucket_counts": array(
                    "intValue", [str(count) for count in counts]
                ),
                "sentry._internal.bucket_lowers": array("doubleValue", lowers),
                "sentry._internal.bucket_uppers": array("doubleValue", uppers),
                "sentry._internal.histogram_count": {"intValue": "41"},
                "sentry._internal.histogram_min": {"doubleValue": 0.5},
                "sentry._internal.histogram_max": {"doubleValue": 40.5},
                "sentry._internal.histogram_kind": {"stringValue": "explicit"},
                "sentry._internal.histogram_merge_shift": {"intValue": "1"},
                "sentry.metric_name": {"stringValue": "http.server.duration"},
                "sentry.metric_type": {"stringValue": "histogram"},
                "sentry.metric_unit": {"stringValue": "millisecond"},
                "sentry.origin": {"stringValue": "auto.otlp.metrics"},
                "sentry.payload_size_bytes": {"intValue": "910"},
                "sentry.timestamp_precise": {
                    "intValue": time_within_delta(
                        ts,
                        delta=timedelta(seconds=0),
                        expect_resolution="ns",
                        precision="us",
                    )
                },
                "sentry.value": {"doubleValue": 840.75},
            },
            "clientSampleRate": 1.0,
            "downsampledRetentionDays": 390,
            "itemId": matches_any(),
            "itemType": "TRACE_ITEM_TYPE_METRIC",
            "organizationId": "1",
            "outcomes": {
                "categoryCount": [
                    {"dataCategory": DataCategory.TRACE_METRIC, "quantity": "1"},
                    {
                        "dataCategory": DataCategory.TRACE_METRIC_BYTE,
                        "quantity": "910",
                    },
                ],
                "keyId": "123",
            },
            "projectId": "42",
            "received": time_within_delta(),
            "retentionDays": 30,
            "serverSampleRate": 1.0,
            "timestamp": time_within_delta(ts, delta=timedelta(seconds=1)),
            "traceId": matches_any(),
        }
    ]


def test_otlp_metrics_max_histogram_buckets_option(mini_sentry, relay):
    """The global config limits the amount of stored histogram buckets."""
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    mini_sentry.global_config["options"]["relay.otel-metrics.max-histogram-buckets"] = 4
    relay = relay(mini_sentry)

    ts_nanos = str(int(datetime.now(timezone.utc).timestamp() * 1e6) * 1000)

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "8",
                                            "bucketCounts": ["1"] * 8,
                                            "explicitBounds": [
                                                float(i) for i in range(1, 8)
                                            ],
                                        }
                                    ],
                                },
                            }
                        ]
                    }
                ]
            }
        ]
    }

    relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    envelope = mini_sentry.get_captured_envelope()
    value = json.loads(envelope.items[0].payload.bytes.decode())["items"][0]["value"]

    # The 8 buckets are merged in pairs into 4 buckets.
    assert value["bucket_counts"] == [2, 2, 2, 2]
    assert value["merge_shift"] == 1


def test_otlp_metrics_invalid(mini_sentry, relay):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)
    ts_nanos = str(int(ts.timestamp() * 1e6) * 1000)

    exemplar = {
        "timeUnixNano": ts_nanos,
        "asDouble": 1.0,
        "traceId": "5b8efff798038103d269b633813fc60c",
    }
    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            # Cumulative sums are not supported, the exemplar is dropped too.
                            {
                                "name": "http.requests",
                                "sum": {
                                    "aggregationTemporality": 2,
                                    "isMonotonic": True,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "asInt": "3",
                                            "exemplars": [exemplar],
                                        }
                                    ],
                                },
                            },
                            # Delta non-monotonic sums are not supported.
                            {
                                "name": "queue.delta",
                                "sum": {
                                    "aggregationTemporality": 1,
                                    "isMonotonic": False,
                                    "dataPoints": [
                                        {"timeUnixNano": ts_nanos, "asInt": "-1"}
                                    ],
                                },
                            },
                            # Summaries are not supported.
                            {
                                "name": "rpc.duration",
                                "summary": {
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "1",
                                            "sum": 1.0,
                                        }
                                    ]
                                },
                            },
                            # Cumulative histograms are not supported, the exemplar is dropped too.
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 2,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "1",
                                            "sum": 1.0,
                                            "bucketCounts": ["1", "0"],
                                            "explicitBounds": [10.0],
                                            "exemplars": [exemplar],
                                        }
                                    ],
                                },
                            },
                            # Histograms without observations are invalid.
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "0",
                                            "sum": 0.0,
                                            "bucketCounts": ["0", "0"],
                                            "explicitBounds": [10.0],
                                            "exemplars": [exemplar],
                                        }
                                    ],
                                },
                            },
                            # Histograms with more than 160 buckets are rejected.
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "161",
                                            "bucketCounts": ["1"] * 161,
                                            "explicitBounds": [
                                                float(i) for i in range(160)
                                            ],
                                        }
                                    ],
                                },
                            },
                            # Histograms with unsorted bounds are invalid.
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "3",
                                            "bucketCounts": ["0", "3", "0"],
                                            "explicitBounds": [10.0, 5.0],
                                        }
                                    ],
                                },
                            },
                            # Histograms whose count differs from their buckets are invalid.
                            {
                                "name": "http.server.duration",
                                "histogram": {
                                    "aggregationTemporality": 1,
                                    "dataPoints": [
                                        {
                                            "timeUnixNano": ts_nanos,
                                            "count": "1000",
                                            "sum": 1000.0,
                                            "bucketCounts": ["1", "1"],
                                            "explicitBounds": [10.0],
                                        }
                                    ],
                                },
                            },
                            {
                                "name": "queue.size",
                                "gauge": {
                                    "dataPoints": [
                                        {"timeUnixNano": ts_nanos, "asDouble": 1.5}
                                    ]
                                },
                            },
                        ]
                    }
                ]
            }
        ]
    }

    relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    assert mini_sentry.get_captured_envelope() == only_items("trace_metric")
    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.TRACE_METRIC,
            "outcome": Outcome.INVALID,
            "quantity": 4,
            "reason": "cumulative_otlp_invalid",
        },
        {
            "category": DataCategory.TRACE_METRIC,
            "outcome": Outcome.INVALID,
            "quantity": 7,
            "reason": "invalid_trace_metric",
        },
    ]


def test_otlp_metrics_ucum_units(mini_sentry, relay_with_processing, items_consumer):
    """UCUM units are converted to Sentry metric units."""
    items_consumer = items_consumer()
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]

    relay = relay_with_processing()

    ts_nanos = str(int(datetime.now(timezone.utc).timestamp() * 1e6) * 1000)

    # UCUM unit -> expected Sentry unit. Metric names are indexed because
    # characters like `%` and `{}` are not valid in metric names.
    units = {
        "us": "microsecond",
        "min": "minute",
        "h": "hour",
        "d": "day",
        "By": "byte",
        "KiBy": "kibibyte",
        "MBy": "megabyte",
        "1": "ratio",
        "%": "percent",
        "{request}": "none",
        "ms": "millisecond",
    }

    def gauge(i, unit):
        return {
            "name": f"gauge.{i}",
            "unit": unit,
            "gauge": {"dataPoints": [{"timeUnixNano": ts_nanos, "asDouble": 1.0}]},
        }

    relay.send_otel_metrics(
        project_id,
        json={
            "resourceMetrics": [
                {
                    "scopeMetrics": [
                        {"metrics": [gauge(i, unit) for i, unit in enumerate(units)]}
                    ]
                }
            ]
        },
    )

    items = items_consumer.get_items(n=len(units))
    assert {
        item["attributes"]["sentry.metric_name"]["stringValue"]: item["attributes"][
            "sentry.metric_unit"
        ]["stringValue"]
        for item in items
    } == {f"gauge.{i}": unit for i, unit in enumerate(units.values())}


def test_otlp_metrics_invalid_aggregates(mini_sentry, relay):
    """Histograms whose sum, min or max contradict their buckets get their own outcome."""
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = [
        "organizations:tracemetrics-ingestion",
        "organizations:relay-otel-metrics-endpoint",
    ]
    relay = relay(mini_sentry)

    ts_nanos = str(int(datetime.now(timezone.utc).timestamp() * 1e6) * 1000)

    def histogram(**point):
        return {
            "name": "http.server.duration",
            "histogram": {
                "aggregationTemporality": 1,
                "dataPoints": [
                    {
                        "timeUnixNano": ts_nanos,
                        "count": "2",
                        "bucketCounts": ["0", "2", "0"],
                        "explicitBounds": [1.0, 5.0],
                        **point,
                    }
                ],
            },
        }

    otel_metrics_payload = {
        "resourceMetrics": [
            {
                "scopeMetrics": [
                    {
                        "metrics": [
                            # The minimum is below the lowest bucket, the exemplar is dropped too.
                            histogram(
                                min=0.5,
                                exemplars=[{"timeUnixNano": ts_nanos, "asDouble": 2.0}],
                            ),
                            # The maximum is above the highest bucket.
                            histogram(max=10.0),
                            # The sum is above the upper bounds of the buckets.
                            histogram(sum=100.0),
                            histogram(sum=6.0, min=2.0, max=4.0),
                        ]
                    }
                ]
            }
        ]
    }

    relay.send_otel_metrics(project_id, json=otel_metrics_payload)

    assert mini_sentry.get_captured_envelope() == only_items("trace_metric")
    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.TRACE_METRIC,
            "outcome": Outcome.INVALID,
            "quantity": 4,
            "reason": "invalid_otlp_aggregates",
        },
    ]
