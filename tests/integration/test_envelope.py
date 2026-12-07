import pytest
import queue
from unittest import mock

from requests.exceptions import HTTPError
from sentry_sdk.envelope import Envelope, Item, PayloadRef


def test_envelope(mini_sentry, relay_chain):
    relay = relay_chain()
    project_id = 42
    mini_sentry.add_basic_project_config(project_id)

    envelope = Envelope()
    envelope.add_event({"message": "Hello, World!"})
    response = relay.send_envelope(
        project_id, envelope, headers={"Accept-Encoding": "gzip"}
    )

    event = mini_sentry.get_captured_envelope().get_event()
    assert event["logentry"] == {"formatted": "Hello, World!"}
    # The response should not be compressed
    assert "content-encoding" not in response.headers


def test_envelope_close_connection(mini_sentry, relay):
    """Prematurely closing the TCP connection on the client side does not drop the envelope"""
    import socket
    import time

    mini_sentry.add_basic_project_config(42)
    dsn_key = mini_sentry.get_dsn_public_key(42, 0)
    relay = relay(mini_sentry)

    # Prepare POST data:
    body_template = """{"event_id": "9ec79c33ec9942ab8353589fcb2e04dc","dsn": "https://%s:@sentry.io/42"}
{"type":"attachment","length":11,"content_type":"text/plain","filename":"hello.txt"}
Hello World
"""

    # Run multiple times to cover potential test flakiness.
    num_iterations = 10
    for _ in range(num_iterations):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(relay.server_address)

        body = body_template % dsn_key
        req = f"""POST /api/42/envelope/ HTTP/1.1\r\nContent-Length: {len(body)}\r\n\r\n{body}""".encode()
        sock.send(req)

        time.sleep(0.0001)  # Give relay time to start processing event

        sock.close()  # Close the connection

    for _ in range(num_iterations):
        envelope = mini_sentry.get_captured_envelope()
        assert envelope
    assert mini_sentry.captured_envelopes.empty()


def test_envelope_empty(mini_sentry, relay):
    relay = relay(mini_sentry)
    PROJECT_ID = 42
    mini_sentry.add_basic_project_config(PROJECT_ID)

    envelope = Envelope()
    relay.send_envelope(PROJECT_ID, envelope)

    # there is nothing sent to the upstream
    with pytest.raises(queue.Empty):
        mini_sentry.get_captured_envelope(timeout=1)


def test_envelope_without_header(mini_sentry, relay):
    relay = relay(mini_sentry)
    PROJECT_ID = 42
    mini_sentry.add_basic_project_config(PROJECT_ID)

    envelope = Envelope(headers={"dsn": relay.get_dsn(PROJECT_ID)})
    envelope.add_event({"message": "Hello, World!"})
    relay.send_envelope(
        PROJECT_ID,
        envelope,
        headers={"X-Sentry-Auth": ""},  # Empty auth header is ignored by Relay
    )

    event = mini_sentry.get_captured_envelope().get_event()
    assert event["logentry"] == {"formatted": "Hello, World!"}


@pytest.mark.parametrize(
    "header,max_size", [("envelope", 7 * 1024 * 1024), ("item", 10 * 1024)]
)
def test_header_too_large(mini_sentry, relay, header, max_size):
    relay = relay(mini_sentry)
    PROJECT_ID = 42
    mini_sentry.add_basic_project_config(PROJECT_ID)

    envelope = Envelope()
    envelope.add_event({"message": "Hello, World!"})
    headers = envelope.headers if header == "envelope" else envelope.items[0].headers
    headers["padding"] = "x" * max_size

    with pytest.raises(HTTPError, match="413 Client Error"):
        relay.send_envelope(PROJECT_ID, envelope)

    with pytest.raises(queue.Empty):
        mini_sentry.get_captured_envelope(timeout=1)


def test_unknown_item(mini_sentry, relay):
    relay = relay(mini_sentry)
    PROJECT_ID = 42
    mini_sentry.add_basic_project_config(PROJECT_ID)

    envelope = Envelope(headers={"event_id": "d2132d31b39445f1938d7e21b6bf0ec4"})
    envelope.add_item(
        Item(payload=PayloadRef(bytes=b"something"), type="invalid_unknown")
    )
    attachment = Item(payload=PayloadRef(bytes=b"something"), type="attachment")
    attachment.headers["attachment_type"] = "attachment_unknown"
    envelope.add_item(attachment)
    relay.send_envelope(PROJECT_ID, envelope)

    envelopes = [  # non-event items are split into separate envelopes, so fetch 2x here
        mini_sentry.get_captured_envelope(),
        mini_sentry.get_captured_envelope(),
    ]

    types = {
        (item.type, item.headers.get("attachment_type"))
        for envelope in envelopes
        for item in envelope.items
    }

    assert types == {("invalid_unknown", None), ("attachment", "attachment_unknown")}


def test_drop_unknown_item(mini_sentry, relay):
    relay = relay(mini_sentry, {"routing": {"accept_unknown_items": False}})
    PROJECT_ID = 42
    mini_sentry.add_basic_project_config(PROJECT_ID)

    envelope = Envelope(headers={"event_id": "d2132d31b39445f1938d7e21b6bf0ec4"})
    envelope.add_item(Item(payload=PayloadRef(bytes=b"something"), type="attachment"))
    envelope.add_item(
        Item(payload=PayloadRef(bytes=b"something"), type="invalid_unknown")
    )
    attachment = Item(payload=PayloadRef(bytes=b"something"), type="attachment")
    attachment.headers["attachment_type"] = "attachment_unknown"
    envelope.add_item(attachment)
    relay.send_envelope(PROJECT_ID, envelope)

    envelope = mini_sentry.get_captured_envelope()
    assert len(envelope.items) == 1
    assert envelope.items[0].type == "attachment"

    assert mini_sentry.captured_envelopes.empty()


def generate_transaction_item():
    return {
        "event_id": "d2132d31b39445f1938d7e21b6bf0ec4",
        "type": "transaction",
        "transaction": "/organizations/:orgId/performance/:eventSlug/",
        "transaction_info": {"source": "route"},
        "start_timestamp": 1597976392.6542819,
        "timestamp": 1597976400.6189718,
        "contexts": {
            "trace": {
                "trace_id": "4C79F60C11214EB38604F4AE0781BFB2",
                "span_id": "FA90FDEAD5F74052",
                "type": "trace",
            }
        },
        "spans": [
            {
                "description": "<OrganizationContext>",
                "op": "react.mount",
                "parent_span_id": "8f5a2b8768cafb4e",
                "span_id": "bd429c44b67a3eb4",
                "start_timestamp": 1597976393.4619668,
                "timestamp": 1597976393.4718769,
                "trace_id": "ff62a8b040f340bda5d830223def1d81",
            }
        ],
    }


def test_normalize_measurement_interface(
    mini_sentry, relay_with_processing, transactions_consumer
):
    relay = relay_with_processing()
    mini_sentry.add_basic_project_config(42)

    events_consumer = transactions_consumer()

    transaction_item = generate_transaction_item()
    transaction_item.update(
        {
            "measurements": {
                "LCP": {"value": 420.69},
                "   lcp_final.element-Size123  ": {"value": 1},
                "fid": {"value": 2020},
                "inp": {"value": 100.14},
                "cls": {"value": None},
                "fp": {"value": "im a first paint"},
                "Total Blocking Time": {"value": 3.14159},
                "missing_value": "string",
            }
        }
    )

    envelope = Envelope()
    envelope.add_transaction(transaction_item)
    relay.send_envelope(42, envelope)

    event, _ = events_consumer.get_event()
    assert event["transaction"] == "/organizations/:orgId/performance/:eventSlug/"
    assert "trace" in event["contexts"]
    assert "measurements" in event, event
    assert event["measurements"] == {
        "cls": {"unit": "none", "value": None},
        "fid": {"unit": "millisecond", "value": 2020.0},
        "inp": {"unit": "millisecond", "value": 100.14},
        "fp": {"unit": "millisecond", "value": None},
        "lcp": {"unit": "millisecond", "value": 420.69},
    }


def test_empty_measurement_interface(mini_sentry, relay_chain):
    relay = relay_chain(min_relay_version="20.10.0")
    mini_sentry.add_basic_project_config(42)

    transaction_item = generate_transaction_item()
    transaction_item.update({"measurements": {}})

    envelope = Envelope()
    envelope.add_transaction(transaction_item)
    relay.send_envelope(42, envelope)

    event = mini_sentry.get_captured_envelope().get_transaction_event()

    assert event["transaction"] == "/organizations/:orgId/performance/:eventSlug/"
    assert "measurements" not in event, event


def test_strip_measurement_interface(
    mini_sentry, relay_with_processing, events_consumer
):
    events_consumer = events_consumer()

    relay = relay_with_processing()
    mini_sentry.add_basic_project_config(42)

    envelope = Envelope()
    envelope.add_event(
        {
            "message": "Hello, World!",
            "measurements": {
                "LCP": {"value": 420.69},
                "fid": {"value": 2020},
                "inp": {"value": 100.14},
                "cls": {"value": None},
            },
        }
    )
    relay.send_envelope(42, envelope)

    event, _ = events_consumer.get_event()
    assert event["logentry"] == {"formatted": "Hello, World!"}
    # expect measurements interface object to be stripped out since it's attached to a non-transaction event
    assert "measurements" not in event, event


def test_ops_breakdowns(mini_sentry, relay_with_processing, transactions_consumer):
    events_consumer = transactions_consumer()

    relay = relay_with_processing()
    config = mini_sentry.add_basic_project_config(42)

    config["config"].setdefault(
        "breakdownsV2",
        {
            "span_ops": {
                "type": "span_operations",
                "matches": ["http", "db", "browser", "resource"],
            },
            "span_ops_2": {
                "type": "spanOperations",
                "matches": ["http", "db", "browser", "resource"],
            },
            "span_ops_3": {
                "type": "whatever",
                "matches": ["http", "db", "browser", "resource"],
            },
        },
    )

    config["config"].setdefault(
        # old name of span operation breakdown key. we expect these to not generate anything at all
        "breakdowns",
        {
            "span_ops_4": {
                "type": "span_operations",
                "matches": ["http", "db", "browser", "resource"],
            },
            "span_ops_5": {
                "type": "spanOperations",
                "matches": ["http", "db", "browser", "resource"],
            },
            "span_ops_6": {
                "type": "whatever",
                "matches": ["http", "db", "browser", "resource"],
            },
        },
    )

    transaction_item = generate_transaction_item()
    transaction_item.update(
        {
            "start_timestamp": 0,
            "timestamp": 4000,
            "spans": [
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "8f5a2b8768cafb4e",
                    "span_id": "bd429c44b67a3eb4",
                    "start_timestamp": 1000.5,
                    "timestamp": 2000.5,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "8f5a2b8768cafb4e",
                    "span_id": "bd429c44b67a3eb5",
                    "start_timestamp": 1500.5,
                    "timestamp": 2500.5,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http.secure",
                    "parent_span_id": "8f5a2b8768cafb4e",
                    "span_id": "bd429c44b67a3eb6",
                    "start_timestamp": 3500,
                    "timestamp": 4000,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "sentry-cdn.com/dist.js",
                    "op": "resource.link",
                    "parent_span_id": "8f5a2b8768cafb4f",
                    "span_id": "bd429c44b67a3eb7",
                    "start_timestamp": 500.001,
                    "timestamp": 600.002003,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "sentry.middleware.env.SentryEnvMiddleware.process_request",
                    "op": "django.middleware",
                    "parent_span_id": "8f5a2b8768cafb4e",
                    "span_id": "bd429c44b67a3eb8",
                    "start_timestamp": 100,
                    "timestamp": 200,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
            ],
        }
    )

    envelope = Envelope()
    envelope.add_transaction(transaction_item)
    relay.send_envelope(42, envelope)

    event, _ = events_consumer.get_event()
    assert event["transaction"] == "/organizations/:orgId/performance/:eventSlug/"
    assert "trace" in event["contexts"]
    assert "breakdowns" in event, event
    assert event["breakdowns"] == {
        "span_ops": {
            "ops.http": {"value": 2000000.0, "unit": "millisecond"},
            "ops.resource": {"value": 100001.003, "unit": "millisecond"},
            "total.time": {"value": 2200001.003, "unit": "millisecond"},
        },
        "span_ops_2": {
            "ops.http": {"value": 2000000.0, "unit": "millisecond"},
            "ops.resource": {"value": 100001.003, "unit": "millisecond"},
            "total.time": {"value": 2200001.003, "unit": "millisecond"},
        },
    }


@pytest.mark.parametrize("offset", (900, -320000000))
def test_transaction_with_invalid_span_timestamps(mini_sentry, relay, offset):
    relay = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})
    mini_sentry.add_basic_project_config(42)

    transaction_item = generate_transaction_item()
    transaction_item.update(
        {
            "spans": [
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "aaaaaaaaaaaaaaaa",
                    "span_id": "bbbbbbbbbbbbbbbb",
                    "start_timestamp": transaction_item["start_timestamp"] + offset,
                    "timestamp": transaction_item["timestamp"] + offset,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
            ],
        }
    )
    transaction_item["contexts"]["trace"].update({"span_id": "aaaaaaaaaaaaaaaa"})

    envelope = Envelope()
    envelope.add_transaction(transaction_item)
    relay.send_envelope(42, envelope)

    transaction = mini_sentry.get_captured_envelope().get_transaction_event()
    assert transaction is not None

    span = transaction["spans"][0]
    assert span["start_timestamp"] == transaction["start_timestamp"]
    assert span["timestamp"] == transaction["timestamp"]

    assert transaction["_meta"] == {
        "spans": {
            "0": {
                "start_timestamp": {
                    "": {
                        "err": ["invalid_data"],
                        "val": mock.ANY,
                    }
                },
                "timestamp": {
                    "": {
                        "err": ["invalid_data"],
                        "val": mock.ANY,
                    }
                },
            }
        },
        "timestamp": {
            "": {
                "err": [
                    [
                        "past_timestamp",
                        {
                            "sdk_time": mock.ANY,
                            "server_time": mock.ANY,
                        },
                    ]
                ]
            }
        },
    }


def test_span_exclusive_time(mini_sentry, relay_with_processing, transactions_consumer):
    events_consumer = transactions_consumer()

    relay = relay_with_processing()
    mini_sentry.add_basic_project_config(42)

    transaction_item = generate_transaction_item()
    transaction_item.update(
        {
            "start_timestamp": 0,
            "timestamp": 4000,
            "spans": [
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "aaaaaaaaaaaaaaaa",
                    "span_id": "bbbbbbbbbbbbbbbb",
                    "start_timestamp": 1000,
                    "timestamp": 3000,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "bbbbbbbbbbbbbbbb",
                    "span_id": "cccccccccccccccc",
                    "start_timestamp": 1400,
                    "timestamp": 2600,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
                {
                    "description": "GET /api/0/organizations/?member=1",
                    "op": "http",
                    "parent_span_id": "cccccccccccccccc",
                    "span_id": "dddddddddddddddd",
                    "start_timestamp": 1700,
                    "timestamp": 2300,
                    "trace_id": "ff62a8b040f340bda5d830223def1d81",
                },
            ],
        }
    )
    transaction_item["contexts"]["trace"].update({"span_id": "aaaaaaaaaaaaaaaa"})

    envelope = Envelope()
    envelope.add_transaction(transaction_item)
    relay.send_envelope(42, envelope)

    event, _ = events_consumer.get_event()
    assert event["transaction"] == "/organizations/:orgId/performance/:eventSlug/"
    assert "trace" in event["contexts"]
    assert event["contexts"]["trace"]["exclusive_time"] == 2000000
    assert [span["exclusive_time"] for span in event["spans"]] == [
        800000,
        600000,
        600000,
    ]


def test_buffer_envelopes_without_global_config(
    mini_sentry, relay_with_processing, events_consumer
):
    """
    Checks that we buffer envelopes until we have a global config in processing mode.
    """

    include_global = False
    original_endpoint = mini_sentry.app.view_functions["get_project_config"]

    @mini_sentry.app.endpoint("get_project_config")
    def get_project_config():
        res = original_endpoint().get_json()
        if not include_global:
            res.pop("global")
        return res

    mini_sentry.add_basic_project_config(42)
    events_consumer = events_consumer()
    options = {"cache": {"global_config_fetch_interval": 1}}
    relay = relay_with_processing(options=options)

    try:
        envelope_qty = 5
        for _ in range(envelope_qty):
            envelope = Envelope()
            envelope.add_event({"message": "hello, world!"})
            relay.send_envelope(42, envelope)

        events_consumer.assert_empty(timeout=2)

        include_global = True
        # Clear errors because we log error when we request global config yet we dont receive it.
        assert not mini_sentry.test_failures.empty()
        assert {str(e) for _, e in mini_sentry.current_test_failures()} == {
            "Relay sent us event: global config missing in upstream response"
        }
    finally:
        mini_sentry.clear_test_failures()

    envelopes = []
    # Check that we received exactly {envelope_qty} envelopes.
    for _ in range(envelope_qty):
        envelopes.append(events_consumer.get_event(timeout=2))
    events_consumer.assert_empty()
    assert len(envelopes) == envelope_qty


def test_sample_rate_propagates_across_orgs(
    mini_sentry,
    relay,
):
    relay = relay(mini_sentry)

    upstream_project_config = mini_sentry.add_full_project_config(
        43, extra={"organizationId": 2}
    )
    upstream_public_key = upstream_project_config["publicKeys"][0]["publicKey"]

    downstream_project_id = 42
    downstream_project_config = mini_sentry.add_full_project_config(
        downstream_project_id
    )
    downstream_public_key = downstream_project_config["publicKeys"][0]["publicKey"]

    transaction_item = generate_transaction_item()
    dsc = {
        "trace_id": transaction_item["contexts"]["trace"]["trace_id"],
        "public_key": upstream_public_key,
        "sample_rate": 0.1,
        "transaction": "upstream_transaction_name",
        "environment": "production",
    }
    envelope = Envelope(headers={"trace": dsc})
    envelope.add_transaction(transaction_item)
    relay.send_envelope(downstream_project_id, envelope)

    dsc = mini_sentry.get_captured_envelope().headers["trace"]

    # Because the organization IDs mismatch, the DSC should be regenerated
    assert dsc["public_key"] == downstream_public_key
    assert dsc["transaction"] == transaction_item["transaction"]
    # But, the given sample rate should be respected
    assert dsc["sample_rate"] == "0.1"
