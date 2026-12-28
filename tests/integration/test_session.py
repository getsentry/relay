from datetime import datetime, timedelta, timezone
import json
import uuid

import pytest
from sentry_relay.consts import DataCategory

from .test_metrics import metrics_without_keys
from .asserts.time import time_within_delta


@pytest.mark.parametrize("metric_extraction", [False, True])
def test_sessions(mini_sentry, relay_chain, metric_extraction):
    relay = relay_chain()

    project_id = 42
    project_config = mini_sentry.add_basic_project_config(project_id)
    if metric_extraction:
        project_config["config"]["sessionMetrics"] = {"version": 3}

    timestamp = datetime.now(tz=timezone.utc)
    started = timestamp - timedelta(hours=1)

    session_payload = {
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
        "did": "foobarbaz",
        "seq": 42,
        "init": True,
        "timestamp": timestamp.isoformat(),
        "started": started.isoformat(),
        "duration": 1947.49,
        "status": "exited",
        "errors": 0,
        "attrs": {
            "release": "sentry-test@1.0.0",
            "environment": "production",
        },
    }

    relay.send_session(project_id, session_payload)

    envelope = mini_sentry.get_captured_envelope()
    assert len(envelope.items) == 1

    if metric_extraction:
        metrics = envelope.items[0]
        assert metrics.type == "metric_buckets"

        received_metrics = metrics_without_keys(
            json.loads(metrics.get_bytes().decode()), keys={"metadata"}
        )
        assert received_metrics == [
            {
                "timestamp": time_within_delta(started),
                "width": 1,
                "name": "c:sessions/session@none",
                "type": "c",
                "value": 1.0,
                "tags": {
                    "environment": "production",
                    "release": "sentry-test@1.0.0",
                    "sdk": "raven-node/2.6.3",
                    "session.status": "init",
                },
            },
            {
                "timestamp": time_within_delta(started),
                "width": 1,
                "name": "s:sessions/user@none",
                "type": "s",
                "value": [1617781333],
                "tags": {
                    "environment": "production",
                    "release": "sentry-test@1.0.0",
                    "sdk": "raven-node/2.6.3",
                },
            },
        ]
    else:
        session_item = envelope.items[0]
        assert session_item.type == "session"

        session = json.loads(session_item.get_bytes())
        assert session == session_payload


def test_session_age_discard(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17

    timestamp = datetime.now(tz=timezone.utc)
    started = timestamp - timedelta(days=5, hours=1)

    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "timestamp": timestamp.isoformat(),
            "started": started.isoformat(),
            "attrs": {"release": "sentry-test@1.0.0"},
        },
    )

    metrics_consumer.assert_empty()


def test_session_age_discard_aggregates(
    mini_sentry, relay_with_processing, metrics_consumer
):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17

    timestamp = datetime.now(tz=timezone.utc)
    started = timestamp - timedelta(days=5, hours=1)

    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": started.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {
                "release": "sentry-test@1.0.0",
                "environment": "production",
            },
        },
    )

    metrics_consumer.assert_empty()


def test_session_release_required(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17

    timestamp = datetime.now(tz=timezone.utc)
    started = timestamp - timedelta(days=5, hours=1)

    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "timestamp": timestamp.isoformat(),
            "started": started.isoformat(),
        },
    )

    metrics_consumer.assert_empty()


def test_session_aggregates_release_required(
    mini_sentry, relay_with_processing, metrics_consumer
):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17

    started = datetime.now(tz=timezone.utc)

    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": started.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {
                "environment": "production",
            },
        },
    )

    metrics_consumer.assert_empty()


def test_session_disabled(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17
    project_config["config"]["quotas"] = [
        {
            "categories": ["session"],
            "scope": "key",
            "scopeId": str(project_config["publicKeys"][0]["numericId"]),
            "limit": 0,
            "reasonCode": "sessions_exceeded",
        }
    ]

    timestamp = datetime.now(tz=timezone.utc)
    started = timestamp - timedelta(hours=1)

    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "timestamp": timestamp.isoformat(),
            "started": started.isoformat(),
            "attrs": {"release": "sentry-test@1.0.0"},
        },
    )

    metrics_consumer.assert_empty()


def test_session_invalid_release(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    PROJECT_ID = 42
    project_config = mini_sentry.add_full_project_config(PROJECT_ID)
    project_config["config"]["eventRetention"] = 17

    timestamp = datetime.now(tz=timezone.utc)
    relay.send_session(
        PROJECT_ID,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"release": "latest"},
        },
    )

    metrics_consumer.assert_empty()


def test_session_aggregates_invalid_release(
    mini_sentry, relay_with_processing, metrics_consumer
):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 17

    timestamp = datetime.now(tz=timezone.utc)
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": timestamp.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {"release": "latest"},
        },
    )

    metrics_consumer.assert_empty()


def test_session_filtering(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    filter_settings = project_config["config"]["filterSettings"]
    filter_settings["webCrawlers"] = {"isEnabled": True}
    filter_settings["localhost"] = {"isEnabled": True}
    filter_settings["clientIps"] = {"blacklistedIps": ["1.2.3.0/24"]}
    filter_settings["releases"] = {"releases": ["sentry-bad*"]}

    timestamp = datetime.now(tz=timezone.utc)
    # should get filtered because web crawler filtering is enabled.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"user_agent": "BingBot"},
        },
    )

    # should get filtered because localhost filtering is enabled.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"ip_address": "127.0.0.1"},
        },
    )

    # should get filtered because client IP filtering is enabled.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {},
        },
        headers={"X-Forwarded-For": "1.2.3.4"},
    )

    # should get filtered because release filtering is enabled.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"release": "sentry-bad@1.0.0"},
        },
    )

    # should get filtered because web crawler filtering is enabled.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": timestamp.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {"user_agent": "BingBot"},
        },
    )

    # should get filtered because localhost filtering is enabled.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": timestamp.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {"ip_address": "127.0.0.1"},
        },
    )

    # should get filtered because client IP filtering is enabled.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": timestamp.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {},
        },
        headers={"X-Forwarded-For": "1.2.3.4"},
    )

    # should get filtered because release filtering is enabled.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {
                    "started": timestamp.isoformat(),
                    "did": "foobarbaz",
                    "exited": 2,
                    "errored": 3,
                },
            ],
            "attrs": {"release": "sentry-bad@1.0.0"},
        },
    )

    metrics_consumer.assert_empty()


def test_session_filtering_by_geo(mini_sentry, relay_with_processing, metrics_consumer):
    relay = relay_with_processing(
        options={"geoip": {"path": "tests/fixtures/GeoIP2-Enterprise-Test.mmdb"}}
    )
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["filterSettings"]["generic"] = {
        "version": 1,
        "filters": [
            {
                "id": "geo",
                "isEnabled": True,
                "condition": {
                    "op": "glob",
                    "name": "event.user.geo.country_code",
                    "value": ["GB"],
                },
            }
        ],
    }

    timestamp = datetime.now(tz=timezone.utc)
    gb_ip = "2.125.160.216"

    # Filtered, the IP address of the session is in the country.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
            "init": True,
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"release": "sentry-test@1.0.0", "ip_address": gb_ip},
        },
    )

    # Filtered, the IP address is inferred from the client address.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [{"started": timestamp.isoformat(), "exited": 2}],
            "attrs": {"release": "sentry-test@1.0.0", "ip_address": "{{auto}}"},
        },
        headers={"X-Forwarded-For": gb_ip},
    )

    metrics_consumer.assert_empty()

    # Kept, a session without an IP address has no country.
    relay.send_session(
        project_id,
        {
            "sid": "8333339f-5675-4f89-a9a0-1c935255ab59",
            "init": True,
            "timestamp": timestamp.isoformat(),
            "started": timestamp.isoformat(),
            "attrs": {"release": "sentry-test@1.0.0"},
        },
        headers={"X-Forwarded-For": gb_ip},
    )

    assert metrics_consumer.get_metrics()


def _session_v2_payload(timestamp, sid, status="ok", errors=0):
    # The shape sentry-python sends with `_experiments={"sessions_v2": True}`.
    return {
        "sid": sid,
        "did": "installation-1",
        "seq": 2,
        "init": True,
        "timestamp": timestamp.isoformat(),
        "started": (timestamp - timedelta(seconds=30)).isoformat(),
        "status": status,
        "errors": errors,
        "attrs": {
            "release": "sentry-test@1.0.0",
            "environment": "production",
            "user_agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        },
        "attributes": {
            "user.id": {"type": "string", "value": "cust-4217"},
            "session.lifecycle": {"type": "string", "value": "conversation"},
            "flags.new_checkout": {"type": "boolean", "value": True},
            "cart.items": {"type": "integer", "value": 3},
            "password": {"type": "string", "value": "hunter2"},
        },
    }


@pytest.mark.parametrize("sessions_v2", [False, True])
def test_session_items(
    mini_sentry, relay_with_processing, metrics_consumer, items_consumer, sessions_v2
):
    relay = relay_with_processing()
    metrics_consumer = metrics_consumer()
    items_consumer = items_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["datascrubbingSettings"] = {
        "scrubData": True,
        "scrubDefaults": True,
    }
    if sessions_v2:
        project_config["config"]["features"] = ["organizations:sessions-v2-ingest"]

    timestamp = datetime.now(tz=timezone.utc)
    sid = "8333339f-5675-4f89-a9a0-1c935255ab58"
    relay.send_session(
        project_id, _session_v2_payload(timestamp, sid, status="unhandled", errors=1)
    )
    # Aggregates are unchanged and never become session items.
    relay.send_session_aggregates(
        project_id,
        {
            "aggregates": [
                {"started": timestamp.isoformat(), "exited": 2},
                {
                    "started": (timestamp - timedelta(minutes=1)).isoformat(),
                    "errored": 1,
                },
            ],
            "attrs": {"release": "sentry-test@1.0.0"},
        },
    )

    # Metrics are extracted either way.
    assert metrics_consumer.get_metrics()

    if not sessions_v2:
        items_consumer.assert_empty()
        return

    item = items_consumer.get_item()
    items_consumer.assert_empty()

    assert item["itemType"] == "TRACE_ITEM_TYPE_USER_SESSION"
    assert item["sessionId"] == sid
    assert item["traceId"] == sid.replace("-", "")

    attributes = item["attributes"]
    assert attributes["user.id"] == {"stringValue": "cust-4217"}
    assert attributes["session.status"] == {"stringValue": "unhandled"}
    assert attributes["session.errors"] == {"intValue": "1"}
    assert attributes["session.sequence"] == {"intValue": "2"}
    assert attributes["session.init"] == {"boolValue": True}
    assert attributes["session.duration"] == {"doubleValue": 30.0}
    assert attributes["session.lifecycle"] == {"stringValue": "conversation"}
    assert attributes["flags.new_checkout"] == {"boolValue": True}
    assert attributes["cart.items"] == {"intValue": "3"}
    assert attributes["password"] == {"stringValue": "[Filtered]"}
    assert attributes["sentry.release"] == {"stringValue": "sentry-test@1.0.0"}
    assert attributes["sentry.environment"] == {"stringValue": "production"}
    assert attributes["browser.name"] == {"stringValue": "Chrome"}
    assert attributes["os.name"] == {"stringValue": "Windows"}


def _billing_relay(mini_sentry, relay_with_processing, quotas=None, filters=None):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["features"] = ["organizations:sessions-v2-ingest"]
    project_config["config"]["retentions"] = {
        "session": {"standard": 30, "downsampled": 13 * 30},
    }
    if quotas is not None:
        project_config["config"]["quotas"] = quotas
    if filters is not None:
        project_config["config"]["filterSettings"] = filters
    return relay_with_processing(), project_id


def _session_update(timestamp, seq, init, status, release="sentry-test@1.0.0"):
    return {
        "sid": "8333339f-5675-4f89-a9a0-1c935255ab58",
        "seq": seq,
        "init": init,
        "timestamp": timestamp.isoformat(),
        "started": timestamp.isoformat(),
        "status": status,
        "attrs": {"release": release},
    }


def test_session_items_accepted(
    mini_sentry, relay_with_processing, items_consumer, outcomes_consumer
):
    """Session items carry their quantity on the Kafka item, and intermediate `ok` updates are not
    written. Accepted outcomes are emitted by Snuba from the item, not by Relay."""
    items_consumer = items_consumer()
    outcomes_consumer = outcomes_consumer()
    relay, project_id = _billing_relay(mini_sentry, relay_with_processing)

    timestamp = datetime.now(tz=timezone.utc)
    for seq, init, status in [(0, True, "ok"), (1, False, "ok"), (2, False, "exited")]:
        relay.send_session(project_id, _session_update(timestamp, seq, init, status))

    items = items_consumer.get_items(n=2)
    items_consumer.assert_empty()

    statuses = sorted(
        item["attributes"]["session.status"]["stringValue"] for item in items
    )
    assert statuses == ["exited", "ok"]
    for item in items:
        assert item["retentionDays"] == 30
        assert item["downsampledRetentionDays"] == 390
        assert item["outcomes"] == {
            "categoryCount": [
                {"dataCategory": DataCategory.SESSION_ITEM, "quantity": "1"}
            ],
            "keyId": "123",
        }

    # Neither the dropped intermediate update nor the legacy sessions emit outcomes.
    outcomes_consumer.assert_empty()


def test_session_items_rate_limited(
    mini_sentry,
    relay_with_processing,
    items_consumer,
    outcomes_consumer,
    metrics_consumer,
):
    items_consumer = items_consumer()
    outcomes_consumer = outcomes_consumer()
    metrics_consumer = metrics_consumer()
    relay, project_id = _billing_relay(
        mini_sentry,
        relay_with_processing,
        quotas=[
            {
                "id": f"test_session_items_{uuid.uuid4().hex}",
                "categories": ["session_item"],
                "limit": 0,
                "reasonCode": "session_items_exceeded",
            }
        ],
    )

    timestamp = datetime.now(tz=timezone.utc)
    relay.send_session(project_id, _session_update(timestamp, 0, True, "ok"))

    assert outcomes_consumer.get_aggregated_outcomes(n=1) == [
        {
            "category": DataCategory.SESSION_ITEM,
            "key_id": 123,
            "org_id": 1,
            "outcome": 2,  # rate limited
            "project_id": 42,
            "quantity": 1,
            "reason": "session_items_exceeded",
        }
    ]
    items_consumer.assert_empty()
    # Release health keeps the session.
    assert metrics_consumer.get_metrics()


def test_session_items_filtered_and_invalid(
    mini_sentry, relay_with_processing, items_consumer, outcomes_consumer
):
    items_consumer = items_consumer()
    outcomes_consumer = outcomes_consumer()
    relay, project_id = _billing_relay(
        mini_sentry,
        relay_with_processing,
        filters={"releases": {"releases": ["filtered@*"]}},
    )

    timestamp = datetime.now(tz=timezone.utc)
    relay.send_session(
        project_id, _session_update(timestamp, 0, True, "ok", release="filtered@1.0")
    )
    too_old = timestamp - timedelta(days=30)
    relay.send_session(project_id, _session_update(too_old, 0, True, "ok"))

    assert outcomes_consumer.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.SESSION_ITEM,
            "key_id": 123,
            "org_id": 1,
            "outcome": 1,  # filtered
            "project_id": 42,
            "quantity": 1,
            "reason": "release-version",
        },
        {
            "category": DataCategory.SESSION_ITEM,
            "key_id": 123,
            "org_id": 1,
            "outcome": 3,  # invalid
            "project_id": 42,
            "quantity": 1,
            "reason": "invalid_session",
        },
    ]
    items_consumer.assert_empty()


@pytest.mark.parametrize("drop", ["filtered", "rate_limited"])
def test_legacy_session_outcomes_unchanged(
    mini_sentry,
    relay_with_processing,
    outcomes_consumer,
    metrics_consumer,
    items_consumer,
    drop,
):
    """Without Sessions v2, filtered or rate limited sessions still emit no outcomes, and no
    session items are written."""
    outcomes_consumer = outcomes_consumer()
    metrics_consumer = metrics_consumer()
    items_consumer = items_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["filterSettings"] = {
        "releases": {"releases": ["filtered@*"]}
    }
    if drop == "rate_limited":
        project_config["config"]["quotas"] = [
            {
                "id": f"test_sessions_{uuid.uuid4().hex}",
                "categories": ["session"],
                "limit": 0,
                "reasonCode": "sessions_exceeded",
            }
        ]
    relay = relay_with_processing()

    timestamp = datetime.now(tz=timezone.utc)
    relay.send_session(
        project_id, _session_update(timestamp, 0, True, "ok", release="filtered@1.0")
    )
    # An init update, which always produces release health metrics.
    kept = _session_update(timestamp, 0, True, "exited")
    kept["sid"] = "8333339f-5675-4f89-a9a0-1c935255ab59"
    relay.send_session(project_id, kept)

    if drop == "filtered":
        # The kept session still feeds release health.
        assert metrics_consumer.get_metrics()
    else:
        metrics_consumer.assert_empty()

    items_consumer.assert_empty()
    outcomes_consumer.assert_empty()
