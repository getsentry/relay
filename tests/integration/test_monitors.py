import base64
import json

import pytest
from requests.exceptions import HTTPError
from sentry_relay.consts import DataCategory
from sentry_sdk.envelope import Envelope, Item, PayloadRef

from .consts import Outcome


def test_monitor_ingest(mini_sentry, relay):
    relay = relay(mini_sentry)
    mini_sentry.add_basic_project_config(42)

    relay.send_check_in(42, "my-monitor")

    envelope = mini_sentry.get_captured_envelope()
    assert len(envelope.items) == 1
    item = envelope.items[0]
    assert item.headers["type"] == "check_in"

    check_in = json.loads(item.get_bytes().decode())
    assert check_in == {
        "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
        "monitor_slug": "my-monitor",
        "status": "in_progress",
        "duration": 21.0,
    }


def test_monitors_with_processing(
    mini_sentry, relay_with_processing, monitors_consumer
):
    relay = relay_with_processing()
    mini_sentry.add_basic_project_config(42)
    monitors_consumer = monitors_consumer()

    relay.send_check_in(42, "my-monitor")

    check_in, message = monitors_consumer.get_check_in()
    assert message["message_type"] == "check_in"
    assert message["start_time"] is not None
    assert message["project_id"] == 42
    assert check_in == {
        "check_in_id": "a460c25ff2554577b920fcfacae4e5eb",
        "monitor_slug": "my-monitor",
        "status": "in_progress",
        "duration": 21.0,
    }


def test_monitor_endpoint_get_with_processing(
    mini_sentry, relay_with_processing, monitors_consumer
):
    project_id = 42
    options = {"processing": {}}
    relay = relay_with_processing(options)
    monitors_consumer = monitors_consumer()

    mini_sentry.add_full_project_config(project_id)

    monitor_slug = "my-monitor"
    public_key = relay.get_dsn_public_key(project_id)
    response = relay.get(
        f"/api/{project_id}/cron/{monitor_slug}/{public_key}?status=ok"
    )

    assert response.status_code == 202

    check_in, message = monitors_consumer.get_check_in()
    assert message["message_type"] == "check_in"
    assert message["start_time"] is not None
    assert message["project_id"] == project_id
    assert check_in == {
        "check_in_id": "00000000000000000000000000000000",
        "monitor_slug": "my-monitor",
        "status": "ok",
    }


def test_monitor_endpoint_post_auth_basic_with_processing(
    mini_sentry, relay_with_processing, monitors_consumer
):
    project_id = 42
    options = {"processing": {}}
    relay = relay_with_processing(options)
    monitors_consumer = monitors_consumer()

    mini_sentry.add_full_project_config(project_id)

    monitor_slug = "my-monitor"
    public_key = relay.get_dsn_public_key(project_id)
    basic_auth = base64.b64encode((public_key + ":").encode("utf-8")).decode("utf-8")
    response = relay.post(
        f"/api/{project_id}/cron/{monitor_slug}?status=ok",
        headers={"Authorization": "Basic " + basic_auth},
    )

    assert response.status_code == 202

    check_in, message = monitors_consumer.get_check_in()
    assert message["message_type"] == "check_in"
    assert message["start_time"] is not None
    assert message["project_id"] == project_id
    assert check_in == {
        "check_in_id": "00000000000000000000000000000000",
        "monitor_slug": "my-monitor",
        "status": "ok",
    }


def test_monitor_endpoint_embedded_auth_with_processing(
    mini_sentry, relay_with_processing, monitors_consumer
):
    project_id = 42
    options = {"processing": {}}
    relay = relay_with_processing(options)
    monitors_consumer = monitors_consumer()

    mini_sentry.add_full_project_config(project_id)

    monitor_slug = "my-monitor"
    public_key = relay.get_dsn_public_key(project_id)
    response = relay.post(
        f"/api/{project_id}/cron/{monitor_slug}/{public_key}?status=ok",
    )

    assert response.status_code == 202

    check_in, message = monitors_consumer.get_check_in()
    assert message["message_type"] == "check_in"
    assert message["start_time"] is not None
    assert message["project_id"] == project_id
    assert message["sdk"] == "relay-http"
    assert check_in == {
        "check_in_id": "00000000000000000000000000000000",
        "monitor_slug": "my-monitor",
        "status": "ok",
    }


def test_monitor_post_json_body(mini_sentry, relay):
    relay = relay(mini_sentry)
    mini_sentry.add_basic_project_config(42)

    check_in = {
        "status": "in_progress",
        "duration": 21,
        "monitor_config": {
            "schedule": {"type": "crontab", "value": "0 * * * *"},
            "checkin_margin": 5,
            "max_runtime": 10,
            "timezone": "America/Los_Angles",
        },
    }

    public_key = relay.get_dsn_public_key(42)
    response = relay.post(f"/api/42/cron/my-monitor/{public_key}", json=check_in)
    assert response.status_code == 202, response.text

    envelope = mini_sentry.get_captured_envelope()
    assert len(envelope.items) == 1
    item = envelope.items[0]
    assert item.headers["type"] == "check_in"

    check_in = json.loads(item.get_bytes().decode())
    assert check_in == {
        "check_in_id": "00000000000000000000000000000000",
        "monitor_slug": "my-monitor",
        "status": "in_progress",
        "duration": 21.0,
        "monitor_config": {
            "schedule": {"type": "crontab", "value": "0 * * * *"},
            "checkin_margin": 5,
            "max_runtime": 10,
            "timezone": "America/Los_Angles",
        },
    }


def test_monitor_forwards_dimensions_header(mini_sentry, relay):
    relay = relay(mini_sentry)
    mini_sentry.add_basic_project_config(42)

    relay.send_check_in(42, "My Monitor", environment="production")

    envelope = mini_sentry.get_captured_envelope()
    assert len(envelope.items) == 1
    item = envelope.items[0]
    assert item.headers["type"] == "check_in"

    assert item.headers["environment"] == "production"
    assert item.headers["slug"] == "My Monitor"


@pytest.mark.parametrize("with_header", [True, False])
def test_monitor_fast_path_uses_dimensions_header(mini_sentry, relay, with_header):
    """
    The fast path must enforce dimensioned quotas using the slug and environment headers.

    The payload is invalid JSON, so the two paths are distinguishable by outcome: the fast path
    never parses the payload and rate limits the check-in, while the processor rejects it as
    invalid. Without the header, the fast path cannot match the grouped quota and the processor
    has to handle it.
    """
    relay = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})
    project_config = mini_sentry.add_basic_project_config(42)
    project_config["config"]["quotas"] = [
        {
            "categories": ["monitor"],
            "limit": 0,
            "reasonCode": "slug_quota",
            "groupBy": {"maxCardinality": 100, "dimensions": ["checkInSlug"]},
        }
    ]

    headers = {"type": "check_in"}
    if with_header:
        headers["environment"] = ""
        headers["slug"] = "limited"

    envelope = Envelope()
    envelope.add_item(Item(payload=PayloadRef(bytes=b"not json"), headers=headers))
    relay.send_envelope(42, envelope)

    (outcome,) = mini_sentry.get_outcomes(n=1)
    assert outcome["category"] == DataCategory.MONITOR
    assert outcome["quantity"] == 1
    if with_header:
        assert outcome["outcome"] == Outcome.RATE_LIMITED
        assert outcome["reason"] == "slug_quota"
    else:
        assert outcome["outcome"] == Outcome.INVALID
        assert outcome["reason"] == "invalid_json"

    assert mini_sentry.captured_envelopes.empty()


def test_dimensionless_rate_limit_header(mini_sentry, relay):
    relay = relay(mini_sentry)
    project = mini_sentry.add_basic_project_config(42)
    project["config"]["quotas"] = [
        {
            "categories": ["monitor"],
            "limit": 0,
            "reasonCode": "monitor_limit",
        },
    ]

    # Wait until the project config is available for synchronous quota checks.
    relay.send_event(42, {"message": "warm up"})
    mini_sentry.get_captured_envelope()

    with pytest.raises(HTTPError) as e:
        relay.send_check_in(42, "cron1")

    rate_limit_header = e.value.response.headers["x-sentry-rate-limits"]
    assert rate_limit_header == "60:monitor:organization:monitor_limit"


def test_dimensioned_rate_limit_header(mini_sentry, relay):
    relay = relay(mini_sentry)
    project = mini_sentry.add_basic_project_config(42)
    project["config"]["quotas"] = [
        {
            "categories": ["monitor"],
            # dimensioned rate limits with a limit of 0 do not make sense, but are useful for testing.
            "limit": 0,
            "reasonCode": "monitor_limit",
            "groupBy": {
                "maxCardinality": 100,
                "dimensions": ["checkInSlug", "checkInEnvironment"],
            },
        },
    ]

    # No 429 is returned when the cache is cold:
    response = relay.send_check_in(42, "cron1", environment="My Environment", version=8)
    assert "x-sentry-rate-limits" not in response.headers

    # No 429 is returned for old SDKs:
    relay.send_check_in(42, "cron1", environment="My Environment", version=7)
    assert "x-sentry-rate-limits" not in response.headers

    # 429 is returned for new SDKs (protocol version 8):
    with pytest.raises(HTTPError) as e:
        relay.send_check_in(42, "cron1", environment="My Environment", version=8)

    assert e.value.response.status_code == 429
    rate_limit_header = e.value.response.headers["x-sentry-rate-limits"]
    assert rate_limit_header == (
        "60:monitor:organization:monitor_limit::environment=My+Environment&slug=cron1"
    )


# def test_dimensioned_rate_limit_header(mini_sentry, relay):
#     relay = relay(mini_sentry)
#     project = mini_sentry.add_basic_project_config(42)
#     project["config"]["quotas"] = [
#         {
#             "categories": ["monitor"],
#             "limit": 0,
#             "reasonCode": "monitor_limit",
#             "groupBy": {
#                 "maxCardinality": 100,
#                 "dimensions": ["checkInSlug", "checkInEnvironment"],
#             },
#         },
#     ]

#     # Wait until the project config is available for synchronous quota checks.
#     relay.send_event(42, {"message": "warm up"})
#     mini_sentry.get_captured_envelope()

#     envelope = Envelope()
#     if with_transaction:
#         envelope.add_transaction({"type": "transaction", "transaction": "test"})
#     elif not slugs:
#         envelope.add_event({"message": "unlimited"})
#     for slug in slugs:
#         check_in = generate_check_in(slug)
#         check_in["environment"] = "prod:eu"
#         envelope.add_item(
#             Item(
#                 type="check_in",
#                 headers={"slug": slug, "environment": check_in["environment"]},
#                 payload=PayloadRef(json=check_in),
#             )
#         )

#     plain = ["60:transaction:organization:plain"] if with_transaction else []
#     dimensioned = [
#         f"60:monitor:organization:monitor_limit::environment=prod%3Aeu&slug={slug}"
#         for slug in set(slugs)
#     ]
#     # None sends a request without an explicit protocol version.
#     for version, expected in [
#         (None, plain),
#         (5, plain),
#         (7, plain),
#         (8, plain + dimensioned),
#     ]:
#         response = relay.post(
#             "/api/42/envelope/",
#             params={
#                 "sentry_key": relay.get_dsn_public_key(42),
#                 "sentry_version": version,
#             },
#             headers={"Content-Type": "application/x-sentry-envelope"},
#             data=envelope.serialize(),
#         )
#         assert response.status_code == (429 if expected else 200), version
#         if expected:
#             assert response.headers["retry-after"] == "60"
#             limits = response.headers["x-sentry-rate-limits"].split(", ")
#             assert sorted(limits) == sorted(expected), version
#         else:
#             assert "x-sentry-rate-limits" not in response.headers
#             assert "retry-after" not in response.headers
