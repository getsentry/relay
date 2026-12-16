import hmac
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta

from requests import HTTPError
from sentry_sdk.envelope import Envelope, Item, PayloadRef
from sentry_relay.consts import DataCategory

from .asserts import matches_any, time_within_delta, time_within, time_is

from .test_dynamic_sampling import add_sampling_config

import uuid
import json
import pytest
from .consts import Outcome


def envelope_with_spans(*payloads: dict, trace_info=None, metadata=None) -> Envelope:
    envelope = Envelope()
    envelope.add_item(
        Item(
            type="span",
            payload=PayloadRef(json={"items": payloads, **(metadata or {})}),
            content_type="application/vnd.sentry.items.span.v2+json",
            headers={"item_count": len(payloads)},
        )
    )
    envelope.headers["trace"] = trace_info
    return envelope


def test_spansv2_broken_segment_id(mini_sentry, relay):
    """Verify the outcome emitted for a malformed segment ID."""
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    relay = relay(mini_sentry)

    trace_id = uuid.uuid4().hex
    ts = datetime.now(timezone.utc).timestamp()
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts,
            "end_timestamp": ts + 0.5,
            "trace_id": trace_id,
            "span_id": uuid.uuid4().hex[:16],
            "is_segment": True,
            "name": "broken segment ID",
            "status": "ok",
            "attributes": {
                "sentry.segment.id": {"type": "string", "value": "[phone]bf9"},
            },
        },
        trace_info={
            "trace_id": trace_id,
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    assert mini_sentry.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.SPAN,
            "outcome": Outcome.INVALID,
            "quantity": 1,
            "reason": "invalid_span",
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.INVALID,
            "quantity": 1,
            "reason": "invalid_span",
        },
    ]

    assert mini_sentry.captured_envelopes.empty()


def test_spansv2_basic(
    mini_sentry,
    relay,
    relay_with_processing,
    spans_consumer,
    metrics_consumer,
    outcomes_consumer,
):
    """
    A basic test making sure spans can be ingested and have basic normalizations applied.
    """
    spans_consumer = spans_consumer()
    metrics_consumer = metrics_consumer()
    outcomes_consumer = outcomes_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].update(
        {"retentions": {"span": {"standard": 42, "downsampled": 1337}}}
    )
    project_config["config"].setdefault("features", []).extend(
        ["organizations:relay-generate-billing-outcome"]
    )

    relay = relay(relay_with_processing())

    ts = datetime.now(timezone.utc)
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
            "retention_days": 666,  # Ensure that clients cannot overwrite trusted relay fields
            "attributes": {
                "foo": {"value": "bar", "type": "string"},
                "array": {"value": ["foo", "bar"], "type": "array"},
                "valid_int": {"value": 9223372036854775807, "type": "integer"},
                "invalid_int": {"value": 9223372036854775808, "type": "integer"},
                "invalid": {"value": True, "type": "string"},
                "http.response_content_length": {"value": 17, "type": "integer"},
            },
        },
        metadata={
            "version": 2,
            "ingest_settings": {
                "infer_ip": "auto",
                "infer_user_agent": "auto",
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "release": "foo@1.0",
            "environment": "prod",
            "transaction": "/my/fancy/endpoint",
        },
    )

    relay.send_envelope(project_id, envelope)

    assert spans_consumer.get_span() == {
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b175",
        "attributes": {
            "array": {"type": "array", "value": ["foo", "bar"]},
            "client.address": {
                "type": "string",
                "value": "127.0.0.1",
            },
            "foo": {"type": "string", "value": "bar"},
            "http.response_content_length": {"value": 17, "type": "integer"},
            "http.response.body.size": {"value": 17, "type": "integer"},
            "valid_int": {"value": 9223372036854775807, "type": "integer"},
            "invalid_int": None,
            "invalid": None,
            "browser.name": {"type": "string", "value": "Firefox"},
            "browser.version": {"type": "string", "value": "42.0"},
            "user_agent.original": {
                "type": "string",
                "value": "RelayIntegrationTests/1.0.0 Firefox/42.0",
            },
            "sentry.dsc.environment": {"type": "string", "value": "prod"},
            "sentry.dsc.public_key": {
                "type": "string",
                "value": project_config["publicKeys"][0]["publicKey"],
            },
            "sentry.dsc.release": {"type": "string", "value": "foo@1.0"},
            "sentry.dsc.transaction": {"type": "string", "value": "/my/fancy/endpoint"},
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.op": {"type": "string", "value": "default"},
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "sentry.trace.status": {"type": "string", "value": "ok"},
        },
        "_meta": {
            "attributes": {
                "invalid_int": {
                    "": {
                        "err": ["invalid_data"],
                        "val": {"type": "integer", "value": 9223372036854775808},
                    }
                },
                "invalid": {
                    "": {
                        "err": ["invalid_data"],
                        "val": {"type": "string", "value": True},
                    }
                },
            }
        },
        "name": "some op",
        "received": time_within(ts),
        "start_timestamp": time_is(ts),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "is_segment": True,
        "status": "ok",
        "retention_days": 42,
        "downsampled_retention_days": 1337,
        "key_id": 123,
        "organization_id": 1,
        "project_id": 42,
    }

    assert outcomes_consumer.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.TRANSACTION,
            "key_id": 123,
            "org_id": 1,
            "outcome": Outcome.ACCEPTED,
            "project_id": 42,
            "quantity": 1,
        },
        {
            "category": DataCategory.SPAN,
            "key_id": 123,
            "org_id": 1,
            "outcome": Outcome.ACCEPTED,
            "project_id": 42,
            "quantity": 1,
        },
    ]


def test_spansv2_trimming_basic(
    mini_sentry,
    relay,
    relay_with_processing,
    spans_consumer,
    metrics_consumer,
):
    """
    An adaptation of `test_spansv2_basic` that has a size limit for spans and attributes large enough
    to demonstrate that trimming works.
    """
    spans_consumer = spans_consumer()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).append(
        "organizations:relay-generate-billing-outcome"
    )
    project_config["config"].update(
        {
            "retentions": {"span": {"standard": 42, "downsampled": 1337}},
            # This is sufficient for all builtin attributes not
            # to be trimmed. The span fields that aren't trimmed
            # also still count for the size limit.
            "trimming": {"span": {"maxSize": 603}},
        }
    )

    config = {
        "limits": {
            "max_removed_attribute_key_size": 30,
        },
    }

    relay = relay(relay_with_processing(options=config), options=config)

    ts = datetime.now(timezone.utc)
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
            "attributes": {
                "custom.string.attribute": {
                    "value": "This is actually a pretty long string",
                    "type": "string",
                },
                # This attribute will get trimmed in the middle of the third string.
                "custom.array.attribute": {
                    "value": [
                        "A string",
                        "Another longer string",
                        "Yet another string",
                    ],
                    "type": "array",
                },
                "custom.invalid.attribute": {"value": True, "type": "string"},
                # This attribute will be removed because the `max_removed_attribute_key_bytes` (30B)
                # is already consumed by the previous invalid attribute
                "second.custom.invalid.attribute": {"value": None, "type": "integer"},
            },
        },
        metadata={
            "version": 2,
            "ingest_settings": {
                "infer_user_agent": "auto",
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "release": "foo@1.0",
            "environment": "prod",
            "transaction": "/my/fancy/endpoint",
        },
    )

    relay.send_envelope(project_id, envelope)

    span = spans_consumer.get_span()

    assert span == {
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b175",
        "attributes": {
            "custom.array.attribute": {
                "type": "array",
                "value": ["A string", "Another lo...", None],
            },
            "custom.string.attribute": {
                "type": "string",
                "value": "This is actually a pretty long string",
            },
            "custom.invalid.attribute": None,
            "browser.name": {"type": "string", "value": "Firefox"},
            "browser.version": {"type": "string", "value": "42.0"},
            "user_agent.original": {
                "type": "string",
                "value": "RelayIntegrationTests/1.0.0 Firefox/42.0",
            },
            "sentry.dsc.environment": {"type": "string", "value": "prod"},
            "sentry.dsc.public_key": {
                "type": "string",
                "value": project_config["publicKeys"][0]["publicKey"],
            },
            "sentry.dsc.release": {"type": "string", "value": "foo@1.0"},
            "sentry.dsc.transaction": {"type": "string", "value": "/my/fancy/endpoint"},
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.op": {"type": "string", "value": "default"},
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "sentry.trace.status": {"type": "string", "value": "ok"},
        },
        "_meta": {
            "attributes": {
                "": {"len": 676},
                "custom.array.attribute": {
                    "value": {
                        "1": {
                            "": {
                                "len": 21,
                                "rem": [
                                    [
                                        "!limit",
                                        "s",
                                        10,
                                        13,
                                    ],
                                ],
                            },
                        },
                        "2": {
                            "": {
                                "rem": [
                                    [
                                        "trimmed",
                                        "x",
                                    ],
                                ],
                            },
                        },
                    },
                },
                "custom.invalid.attribute": {
                    "": {
                        "err": ["invalid_data"],
                        "val": {"type": "string", "value": True},
                    }
                },
            }
        },
        "name": "some op",
        "received": time_within(ts),
        "start_timestamp": time_is(ts),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "is_segment": True,
        "status": "ok",
        "retention_days": 42,
        "downsampled_retention_days": 1337,
        "key_id": 123,
        "organization_id": 1,
        "project_id": 42,
    }


@pytest.mark.parametrize(
    "span",
    ["v2", "legacy"],
)
@pytest.mark.parametrize(
    "rule_type",
    ["project", "trace"],
)
def test_spansv2_ds_drop(mini_sentry, relay, span, rule_type):
    """
    The test asserts that dynamic sampling correctly drops items, based on different rule types
    and makes sure the correct outcomes and metrics are emitted.
    """
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    # A transaction rule should never apply.
    add_sampling_config(project_config, sample_rate=1, rule_type="transaction")
    # Setup the actual rule we want to test against.
    add_sampling_config(project_config, sample_rate=0, rule_type=rule_type)

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": False,
            "name": "some op",
            "attributes": {"foo": {"value": "bar", "type": "string"}},
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "transaction": "tx_from_root",
        },
    )

    if span == "legacy":
        envelope.items = []
        envelope.add_item(
            Item(
                type="span",
                payload=PayloadRef(
                    json={
                        "start_timestamp": ts.timestamp(),
                        "timestamp": ts.timestamp() + 0.5,
                        "trace_id": "5b8efff798038103d269b633813fc60c",
                        "span_id": "eee19b7ec3c1b176",
                        "op": "some op",
                        "description": "some description",
                        "data": {"foo": "bar"},
                    }
                ),
                content_type="application/json",
            )
        )

    relay.send_envelope(project_id, envelope)

    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.FILTERED,
            "quantity": 1,
            "reason": "Sampled:0",
        },
    ]

    assert mini_sentry.get_metrics() == [
        {
            "metadata": matches_any(),
            "name": "c:spans/usage@none",
            "tags": {
                "is_segment": "false",
            },
            "timestamp": time_within_delta(),
            "type": "c",
            "value": 1.0,
            "width": 1,
        },
    ]

    assert mini_sentry.captured_envelopes.empty()
    assert mini_sentry.captured_outcomes.empty()


@pytest.mark.parametrize("rate_limit", [DataCategory.SPAN, DataCategory.SPAN_INDEXED])
def test_spansv2_rate_limits(mini_sentry, relay, rate_limit):
    """
    The test asserts that dynamic sampling correctly drops items, based on different rule types
    and makes sure the correct outcomes and metrics are emitted.
    """
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    ts = datetime.now(timezone.utc)

    project_config["config"]["quotas"] = [
        {
            "categories": [rate_limit.name.lower()],
            "limit": 0,
            "window": int(ts.timestamp()),
            "id": uuid.uuid4(),
            "reasonCode": "rate_limit_exceeded",
        }
    ]

    relay = relay(mini_sentry)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    assert mini_sentry.get_aggregated_outcomes() == [
        *(
            [
                {
                    "category": DataCategory.SPAN,
                    "outcome": Outcome.RATE_LIMITED,
                    "quantity": 1,
                    "reason": "rate_limit_exceeded",
                }
            ]
            if rate_limit == DataCategory.SPAN
            else []
        ),
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.RATE_LIMITED,
            "quantity": 1,
            "reason": "rate_limit_exceeded",
        },
    ]

    if rate_limit == DataCategory.SPAN_INDEXED:
        assert mini_sentry.get_metrics() == [
            {
                "metadata": matches_any(),
                "name": "c:spans/usage@none",
                "tags": {
                    "was_transaction": "false",
                    "is_segment": "true",
                },
                "timestamp": time_within_delta(),
                "type": "c",
                "value": 1.0,
                "width": 1,
            },
        ]

    assert mini_sentry.captured_envelopes.empty()
    assert mini_sentry.captured_outcomes.empty()


def test_spansv2_client_sample_rate(
    mini_sentry,
    relay,
    relay_with_processing,
    spans_consumer,
):
    """
    The client sample rate is always set on stored spans:

    - an SDK-provided `sentry.client_sample_rate` attribute takes precedence over the DSC,
    - the DSC `sample_rate` is used when the attribute is absent,
    - it falls back to 1.0 when neither is present.
    """
    spans_consumer = spans_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).extend(
        ["organizations:relay-generate-billing-outcome"]
    )

    trace_id = "5b8efff798038103d269b633813fc60c"
    public_key = project_config["publicKeys"][0]["publicKey"]

    relay = relay(relay_with_processing())

    ts = datetime.now(timezone.utc)

    def span(span_id, **attributes):
        return {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": trace_id,
            "span_id": span_id,
            "is_segment": False,
            "name": "some op",
            "status": "ok",
            "attributes": {
                name: {"value": value, "type": "double"}
                for name, value in attributes.items()
            },
        }

    # The SDK-provided attribute wins over the DSC sample_rate.
    envelope = envelope_with_spans(
        span("aaaaaaaaaaaaaaaa", **{"sentry.client_sample_rate": 0.1}),
        # No attribute: the DSC sample_rate is used.
        span("bbbbbbbbbbbbbbbb"),
        trace_info={
            "trace_id": trace_id,
            "public_key": public_key,
            "sample_rate": "0.5",
        },
    )
    relay.send_envelope(project_id, envelope)

    # No DSC sample_rate and no attribute: falls back to 1.0.
    envelope = envelope_with_spans(
        span("cccccccccccccccc"),
        trace_info={
            "trace_id": trace_id,
            "public_key": public_key,
        },
    )
    relay.send_envelope(project_id, envelope)

    client_sample_rates = {
        span["span_id"]: span["attributes"]["sentry.client_sample_rate"]["value"]
        for span in spans_consumer.get_spans(n=3)
    }
    assert client_sample_rates == {
        "aaaaaaaaaaaaaaaa": 0.1,
        "bbbbbbbbbbbbbbbb": 0.5,
        "cccccccccccccccc": 1.0,
    }

    spans_consumer.assert_empty()


def test_spansv2_ds_sampled(
    mini_sentry,
    relay,
    relay_with_processing,
    outcomes_consumer,
    spans_consumer,
    metrics_consumer,
):
    """
    The test asserts, that dynamic sampling correctly samples spans with the trace rules
    of the trace root's project.
    """
    outcomes_consumer = outcomes_consumer()
    spans_consumer = spans_consumer()
    metrics_consumer = metrics_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).extend(
        ["organizations:relay-generate-billing-outcome"]
    )
    add_sampling_config(project_config, sample_rate=0.0, rule_type="trace")

    sampling_project_id = 43
    sampling_config = mini_sentry.add_basic_project_config(sampling_project_id)
    sampling_config["config"].setdefault("features", []).extend(
        ["organizations:relay-generate-billing-outcome"]
    )
    sampling_config["organizationId"] = project_config["organizationId"]
    add_sampling_config(sampling_config, sample_rate=0.9, rule_type="trace")

    trace_id = "5b8efff798038103d269b633813fc60c"

    relay = relay(relay_with_processing())

    ts = datetime.now(timezone.utc)
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": trace_id,
            "span_id": "aaaaaaaaaaaaaaaa",
            "is_segment": False,
            "name": "some op",
            "attributes": {"foo": {"value": "bar", "type": "string"}},
            "status": "ok",
        },
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": trace_id,
            "span_id": "bbbbbbbbbbbbbbbb",
            "is_segment": True,
            "name": "some other op",
            "status": "ok",
        },
        trace_info={
            "trace_id": trace_id,
            "public_key": sampling_config["publicKeys"][0]["publicKey"],
            "transaction": "tx_from_root",
            "sample_rate": "0.5",
        },
    )

    relay.send_envelope(project_id, envelope)

    for span in spans_consumer.get_spans(n=2):
        assert span["span_id"] in ("aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb")
        assert span["attributes"]["sentry.server_sample_rate"]["value"] == 0.9
        assert span["attributes"]["sentry.client_sample_rate"]["value"] == 0.5
        assert span["attributes"]["sentry.dsc.trace_id"]["value"] == trace_id
        assert span["attributes"]["sentry.dsc.transaction"]["value"] == "tx_from_root"
        assert span["attributes"]["sentry.dsc.project_id"]["value"] == "43"

    assert outcomes_consumer.get_aggregated_outcomes(n=2) == [
        {
            "category": DataCategory.TRANSACTION,
            "key_id": 123,
            "org_id": 1,
            "outcome": Outcome.ACCEPTED,
            "project_id": 42,
            "quantity": 1,
        },
        {
            "category": DataCategory.SPAN,
            "key_id": 123,
            "org_id": 1,
            "outcome": Outcome.ACCEPTED,
            "project_id": 42,
            "quantity": 2,
        },
    ]


def test_spansv2_ds_root_in_different_org(mini_sentry, relay):
    """A trace root in another org uses the current project's sampling rules and metrics."""
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    add_sampling_config(project_config, sample_rate=0.0, rule_type="trace")

    sampling_project_id = 43
    sampling_config = mini_sentry.add_basic_project_config(sampling_project_id)
    sampling_config["organizationId"] = 99
    add_sampling_config(sampling_config, sample_rate=1.0, rule_type="trace")

    relay = relay(
        mini_sentry,
        options={
            "cache": {"project_request_full_config": True},
            "http": {"global_metrics": True},
        },
    )

    ts = datetime.now(timezone.utc)
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": False,
            "name": "some op",
            "status": "ok",
            "attributes": {"foo": {"value": "bar", "type": "string"}},
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": sampling_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    public_key = project_config["publicKeys"][0]["publicKey"]
    assert mini_sentry.get_aggregated_outcomes(n=1) == [
        {
            "category": DataCategory.SPAN_INDEXED,
            "public_key": public_key,
            "outcome": Outcome.FILTERED,
            "quantity": 1,
            "reason": "Sampled:0",
        },
    ]

    metrics = mini_sentry.get_global_metrics()
    assert set(metrics) == {public_key}
    assert {bucket["name"]: bucket["value"] for bucket in metrics[public_key]} == {
        "c:spans/usage@none": 1,
    }
    assert mini_sentry.captured_envelopes.empty()


@pytest.mark.parametrize(
    "filter_name,filter_config,args",
    [
        pytest.param(
            "release-version",
            {"releases": {"releases": ["foobar@1.0"]}},
            {},
            id="release",
        ),
        pytest.param(
            "filtered-transaction",
            {"ignoreTransactions": {"isEnabled": True, "patterns": ["*health*"]}},
            {},
            id="transaction",
        ),
        pytest.param(
            "localhost",
            {"localhost": {"isEnabled": True}},
            {
                "attributes": {
                    "client.address": {"value": "127.0.0.1", "type": "string"}
                }
            },
            id="localhost-ip",
        ),
        pytest.param(
            "localhost",
            {"localhost": {"isEnabled": True}},
            {
                "attributes": {
                    "url.full": {
                        "value": "http://localhost:8000/foo",
                        "type": "string",
                    }
                }
            },
            id="localhost-url",
        ),
        pytest.param(
            "legacy-browsers",
            {"legacyBrowsers": {"isEnabled": True, "options": ["ie9"]}},
            {
                "user-agent": "Mozilla/4.0 (compatible; MSIE 9.0; Windows NT 6.0; Trident/5.0)"
            },
            id="legacy-browsers",
        ),
        pytest.param(
            "web-crawlers",
            {"webCrawlers": {"isEnabled": True}},
            {
                "user-agent": "Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; PerplexityBot/1.0; +https://perplexity.ai/perplexitybot)"
            },
            id="web-crawlers",
        ),
        pytest.param(
            "gen_name",
            {
                "op": "glob",
                "name": "span.name",
                "value": ["so*op"],
            },
            {},
            id="gen_name",
        ),
        pytest.param(
            "gen_attr",
            {
                "op": "gte",
                "name": "span.attributes.some_integer.value",
                "value": 123,
            },
            {},
            id="gen_attr",
        ),
    ],
)
def test_spanv2_inbound_filters(
    mini_sentry,
    relay,
    filter_name,
    filter_config,
    args,
):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    if filter_name.startswith("gen_"):
        filter_config = {
            "generic": {
                "version": 1,
                "filters": [
                    {
                        "id": filter_name,
                        "isEnabled": True,
                        "condition": filter_config,
                    }
                ],
            }
        }

    project_config["config"]["filterSettings"] = filter_config

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": False,
            "name": "some op",
            "status": "ok",
            "attributes": {
                "some_integer": {"value": 123, "type": "integer"},
                "sentry.release": {"value": "foobar@1.0", "type": "string"},
                "sentry.segment.name": {"value": "/foo/healthz", "type": "string"},
                **args.get("attributes", {}),
            },
        },
        metadata={
            "version": 2,
            "ingest_settings": {
                "infer_ip": "never",
                "infer_user_agent": "auto",
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    headers = None
    if user_agent := args.get("user-agent"):
        headers = {"User-Agent": user_agent}

    relay.send_envelope(project_id, envelope, headers=headers)

    assert mini_sentry.get_outcomes(n=2) == [
        {
            "category": DataCategory.SPAN,
            "outcome": Outcome.FILTERED,
            "reason": filter_name,
            "quantity": 1,
            "timestamp": time_within_delta(ts),
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.FILTERED,
            "quantity": 1,
            "reason": filter_name,
            "timestamp": time_within_delta(ts),
        },
    ]

    assert mini_sentry.captured_envelopes.empty()


def test_spans_v2_multiple_containers_not_allowed(
    mini_sentry,
    relay,
):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)

    relay = relay(mini_sentry)
    start = datetime.now(timezone.utc)
    envelope = Envelope()

    payload = {
        "start_timestamp": start.timestamp(),
        "end_timestamp": start.timestamp() + 0.500,
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b175",
        "name": "some op",
        "is_segment": False,
        "status": "ok",
    }
    envelope.add_item(
        Item(
            type="span",
            payload=PayloadRef(json={"items": [payload]}),
            content_type="application/vnd.sentry.items.span.v2+json",
            headers={"item_count": 1},
        )
    )
    envelope.add_item(
        Item(
            type="span",
            payload=PayloadRef(json={"items": [payload, payload]}),
            content_type="application/vnd.sentry.items.span.v2+json",
            headers={"item_count": 2},
        )
    )

    with pytest.raises(HTTPError, match="413 Client Error"):
        relay.send_envelope(project_id, envelope)

    assert mini_sentry.get_outcomes(n=2) == [
        {
            "category": DataCategory.SPAN,
            "timestamp": time_within_delta(),
            "outcome": Outcome.INVALID,
            "quantity": 3,
            "reason": "too_large:span",
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "timestamp": time_within_delta(),
            "outcome": Outcome.INVALID,
            "quantity": 3,
            "reason": "too_large:span",
        },
    ]

    assert mini_sentry.captured_envelopes.empty()
    assert mini_sentry.captured_outcomes.empty()


@pytest.mark.parametrize("validation", ["missing_dsc", "invalid_dsc"])
def test_spans_v2_dsc_validations(
    mini_sentry,
    relay,
    validation,
):
    """
    Test verifies envelopes with invalid or misconfigured DSCs
    are rejected by Relay with an appropriate reason.
    """
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)
    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": False,
            "name": "some op",
            "status": "ok",
        },
        # Note: even this 'correct' span is rejected, as the entire envelope
        # is considered invalid.
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "33333333333333333333333333333333",
            "span_id": "eee19b7ec3c1b176",
            "is_segment": False,
            "name": "some op",
            "status": "ok",
        },
        trace_info=(
            None
            if validation == "missing_dsc"
            else {
                "trace_id": "33333333333333333333333333333333",
                "public_key": project_config["publicKeys"][0]["publicKey"],
            }
        ),
    )

    relay.send_envelope(project_id, envelope)

    assert mini_sentry.get_outcomes(n=2) == [
        {
            "category": DataCategory.SPAN,
            "timestamp": time_within_delta(),
            "outcome": Outcome.INVALID,
            "quantity": 2,
            "reason": validation,
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "timestamp": time_within_delta(),
            "outcome": Outcome.INVALID,
            "quantity": 2,
            "reason": validation,
        },
    ]


def test_spanv2_with_string_pii_scrubbing(
    mini_sentry,
    relay,
    scrubbing_rule,
):
    rule_type, test_value, expected_scrubbed = scrubbing_rule
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    project_config["config"]["piiConfig"]["applications"] = {"$string": [rule_type]}

    relay = relay(mini_sentry)
    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
            "name": "Test span",
            "status": "ok",
            "is_segment": False,
            "attributes": {
                "test_pii": {"value": test_value, "type": "string"},
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    envelope = mini_sentry.get_captured_envelope()
    item_payload = json.loads(envelope.items[0].payload.bytes.decode())
    item = item_payload["items"][0]

    assert item == {
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b174",
        "attributes": {
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "test_pii": {"type": "string", "value": expected_scrubbed},
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.op": {"type": "string", "value": "default"},
        },
        "_meta": {
            "attributes": {
                "test_pii": {
                    "value": {
                        "": {
                            "len": matches_any(),
                            "rem": [
                                [rule_type, matches_any(), matches_any(), matches_any()]
                            ],
                        }
                    }
                }
            },
        },
        "name": "Test span",
        "start_timestamp": time_is(ts),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "is_segment": False,
        "status": "ok",
    }


def test_spanv2_default_pii_scrubbing_attributes(
    mini_sentry,
    relay,
    secret_attribute,
):
    attribute_key, attribute_value, expected_value, rule_type = secret_attribute
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault(
        "datascrubbingSettings",
        {
            "scrubData": True,
            "scrubDefaults": True,
            "scrubIpAddresses": True,
        },
    )

    relay_instance = relay(mini_sentry)
    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
            "name": "Test span",
            "status": "ok",
            "is_segment": False,
            "attributes": {
                attribute_key: {"value": attribute_value, "type": "string"},
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay_instance.send_envelope(project_id, envelope)

    envelope = mini_sentry.get_captured_envelope()
    item_payload = json.loads(envelope.items[0].payload.bytes.decode())
    item = item_payload["items"][0]
    attributes = item["attributes"]

    assert attribute_key in attributes
    assert attributes[attribute_key]["value"] == expected_value
    assert "_meta" in item
    meta = item["_meta"]["attributes"][attribute_key]["value"][""]
    assert "rem" in meta
    rem_info = meta["rem"]
    assert len(rem_info) == 1
    assert rem_info[0][0] == rule_type


def test_spanv2_meta_pii_scrubbing_complex_attribute(mini_sentry, relay):
    """
    Tests PII scrubbing works as expected for arrays and in the future objects.
    """
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["datascrubbingSettings"] = {
        "scrubData": True,
        "scrubDefaults": True,
    }

    relay = relay(mini_sentry)
    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
            "name": "Test span",
            "status": "ok",
            "is_segment": False,
            "attributes": {
                "pii_array": {
                    "value": ["normal", "4242424242424242", "other"],
                    "type": "array",
                },
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    envelope = mini_sentry.get_captured_envelope()
    item_payload = json.loads(envelope.items[0].payload.bytes.decode())
    item = item_payload["items"][0]

    assert item == {
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b174",
        "attributes": {
            "pii_array": {
                "type": "array",
                "value": ["normal", "[creditcard]", "other"],
            },
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.op": {"type": "string", "value": "default"},
        },
        "_meta": {
            "attributes": {
                "pii_array": {
                    "value": {
                        "1": {
                            "": {
                                "len": matches_any(),
                                "rem": [
                                    [
                                        "@creditcard",
                                        matches_any(),
                                        matches_any(),
                                        matches_any(),
                                    ]
                                ],
                            }
                        }
                    }
                }
            },
        },
        "name": "Test span",
        "start_timestamp": time_is(ts),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "is_segment": False,
        "status": "ok",
    }


SCRUB_EMAIL = {"piiConfig": {"applications": {"$string": ["@email:replace"]}}}
HASH_EMAIL = {"piiConfig": {"applications": {"$string": ["@email:hash"]}}}
SCRUB_IP = {
    "datascrubbingSettings": {
        "scrubData": False,
        "scrubDefaults": False,
        "scrubIpAddresses": True,
    }
}


def test_spansv2_sentry_user(mini_sentry, relay):
    @dataclass(kw_only=True)
    class Case:
        name: str
        attributes: dict[str, str]
        expected: str | None

    ingress = relay(mini_sentry)

    def check_project(project_id, *, config, cases: list[Case]):
        project = mini_sentry.add_full_project_config(project_id)
        project["config"].update(config)
        trace_id = uuid.uuid4().hex
        ts = datetime.now(timezone.utc).timestamp()

        # Send one batch per project and match by span ID in case Relay reorders it.
        by_id = {f"{i:016x}": case for i, case in enumerate(cases, 1)}
        envelope = envelope_with_spans(
            *(
                {
                    "start_timestamp": ts,
                    "end_timestamp": ts + 0.5,
                    "trace_id": trace_id,
                    "span_id": span_id,
                    "name": case.name,
                    "status": "ok",
                    "is_segment": False,
                    "attributes": {
                        key: {"value": value, "type": "string"}
                        for key, value in case.attributes.items()
                    },
                }
                for span_id, case in by_id.items()
            ),
            trace_info={
                "trace_id": trace_id,
                "public_key": project["publicKeys"][0]["publicKey"],
            },
        )
        ingress.send_envelope(project_id, envelope)
        received = mini_sentry.get_captured_envelope()
        spans = json.loads(received.items[0].payload.bytes)["items"]
        assert len(spans) == len(cases)
        for span in spans:
            case = by_id.pop(span["span_id"])
            actual = span["attributes"].get("sentry.user", {}).get("value")
            assert actual == case.expected, case.name

    ip = "127.0.0.1"
    email = "jane@example.com"
    check_project(
        42,
        config={},
        cases=[
            Case(
                name="ID before name and IP",
                attributes={
                    "user.id": "abc123",
                    "user.name": "jane",
                    "user.ip_address": ip,
                },
                expected="id:abc123",
            ),
            Case(
                name="name before email",
                attributes={"user.name": "jane", "user.email": email},
                expected="username:jane",
            ),
            Case(
                name="IP only", attributes={"user.ip_address": ip}, expected=f"ip:{ip}"
            ),
            Case(
                name="empty ID falls back to name",
                attributes={"user.id": "", "user.name": "jane"},
                expected="username:jane",
            ),
            Case(
                name="empty name falls back to IP",
                attributes={"user.name": "", "user.ip_address": ip},
                expected=f"ip:{ip}",
            ),
            Case(
                name="empty email falls back to IP",
                attributes={"user.email": "", "user.ip_address": ip},
                expected=f"ip:{ip}",
            ),
            Case(name="empty IP", attributes={"user.ip_address": ""}, expected=None),
            Case(
                name="empty sentry.user", attributes={"sentry.user": ""}, expected=None
            ),
            Case(
                name="empty sentry.user falls back to ID",
                attributes={"sentry.user": "", "user.id": "alice"},
                expected="id:alice",
            ),
            Case(
                name="infer IP from connection",
                attributes={"user.ip_address": "{{auto}}"},
                expected=f"ip:{ip}",
            ),
            Case(
                name="auto is literal in an ID",
                attributes={"user.id": "{{auto}}"},
                expected="id:{{auto}}",
            ),
            Case(name="no identifiers", attributes={}, expected=None),
        ],
    )
    check_project(
        43,
        config=SCRUB_EMAIL,
        cases=[
            Case(
                name="redacted sentry.user blocks fallback",
                attributes={"sentry.user": f"email:{email}", "user.id": "alice"},
                expected=None,
            ),
            Case(
                name="replaced email", attributes={"user.email": email}, expected=None
            ),
            Case(
                name="replaced email falls back to IP",
                attributes={"user.email": email, "user.ip_address": ip},
                expected=f"ip:{ip}",
            ),
        ],
    )
    check_project(
        44,
        config=SCRUB_IP,
        cases=[
            Case(
                name="scrub IP in sentry.user",
                attributes={"sentry.user": f"ip:{ip}"},
                expected=None,
            ),
            Case(
                name="scrub explicit IP",
                attributes={"user.ip_address": ip},
                expected=None,
            ),
            Case(
                name="scrub inferred IP",
                attributes={"user.ip_address": "{{auto}}"},
                expected=None,
            ),
            Case(
                name="retain ID when IP is scrubbed",
                attributes={"user.id": "abc123", "user.ip_address": ip},
                expected="id:abc123",
            ),
        ],
    )

    def hashed_email(value):
        return "email:" + hmac.digest(b"", value.encode(), "sha1").hex().upper()

    check_project(
        45,
        config=HASH_EMAIL,
        cases=[
            Case(
                name="hashed email",
                attributes={"user.email": email},
                expected=hashed_email(email),
            ),
            Case(
                name="different email has a different hash",
                attributes={"user.email": "john@example.com"},
                expected=hashed_email("john@example.com"),
            ),
            Case(
                name="hash an existing sentry.user identically",
                attributes={"sentry.user": f"email:{email}"},
                expected=hashed_email(email),
            ),
        ],
    )


def test_spansv2_attribute_normalization(
    mini_sentry,
    relay,
    relay_with_processing,
    spans_consumer,
):
    """
    A test making sure spans undergo attribute normalization after ingestion.
    """
    spans_consumer = spans_consumer()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].update(
        {"retentions": {"span": {"standard": 42, "downsampled": 1337}}}
    )

    relay = relay(relay_with_processing())

    ts = datetime.now(timezone.utc)

    db_span_id = "eee19b7ec3c1b174"
    db_span = {
        "start_timestamp": ts.timestamp(),
        "end_timestamp": ts.timestamp() + 0.5,
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": db_span_id,
        "is_segment": False,
        "name": "Test span",
        "status": "ok",
        "attributes": {
            "db.system.name": {"value": "mysql", "type": "string"},
            "db.operation.name": {"value": "SELECT", "type": "string"},
            "db.query.text": {
                "value": "SELECT id FROM users WHERE id = 1 AND name = 'Test'",
                "type": "string",
            },
            "db.collection.name": {"value": "users", "type": "string"},
        },
    }

    http_span_id = "eee19b7ec3c1b175"
    http_span = {
        "start_timestamp": ts.timestamp(),
        "end_timestamp": ts.timestamp() + 0.5,
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": http_span_id,
        "is_segment": False,
        "name": "Test span",
        "status": "ok",
        "attributes": {
            "sentry.op": {"value": "http.client", "type": "string"},
            "http.request.method": {"value": "get", "type": "string"},
            "url.full": {
                "value": "https://www.service.io/users/01234-qwerty/settings/98765-adfghj",
                "type": "string",
            },
        },
    }

    envelope = envelope_with_spans(
        db_span,
        http_span,
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "release": "foo@1.0",
            "environment": "prod",
            "transaction": "/my/fancy/endpoint",
        },
    )

    relay.send_envelope(project_id, envelope)

    spans = [spans_consumer.get_span(), spans_consumer.get_span()]
    spans_by_id = {s["span_id"]: s for s in spans}

    common = {
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "name": "Test span",
        "is_segment": False,
        "received": time_within(ts),
        "start_timestamp": time_is(ts),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "status": "ok",
        "retention_days": 42,
        "downsampled_retention_days": 1337,
        "key_id": 123,
        "organization_id": 1,
        "project_id": 42,
    }

    # Verify DB attribute normalization
    db_result = spans_by_id[db_span_id]
    assert db_result == {
        **common,
        "span_id": db_span_id,
        "attributes": {
            "sentry.category": {"type": "string", "value": "db"},
            "sentry.op": {"type": "string", "value": "db"},
            "db.system.name": {"type": "string", "value": "mysql"},
            "db.operation.name": {"type": "string", "value": "SELECT"},
            "sentry.action": {"type": "string", "value": "SELECT"},
            "db.query.text": {
                "type": "string",
                "value": "SELECT id FROM users WHERE id = 1 AND name = 'Test'",
            },
            "db.collection.name": {"type": "string", "value": "users"},
            "sentry.description": {
                "type": "string",
                "value": "SELECT id FROM users WHERE id = 1 AND name = 'Test'",
            },
            "sentry.domain": {"type": "string", "value": ",users,"},
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "sentry.dsc.transaction": {"type": "string", "value": "/my/fancy/endpoint"},
            "sentry.normalized_db_query": {
                "type": "string",
                "value": "SELECT id FROM users WHERE id = %s AND name = %s",
            },
            "sentry.normalized_description": {
                "type": "string",
                "value": "SELECT id FROM users WHERE id = %s AND name = %s",
            },
            "sentry.normalized_db_query.hash": {
                "type": "string",
                "value": "f79af0ba3d26284c",
            },
            "sentry.group": {"type": "string", "value": "f79af0ba3d26284c"},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
        },
    }

    # Verify HTTP attribute normalization
    http_result = spans_by_id[http_span_id]
    assert http_result == {
        **common,
        "_meta": {
            "attributes": {
                "url.full": {
                    "value": {"": {"len": 63, "rem": [["@userpath", "s", 29, 35]]}}
                }
            }
        },
        "span_id": http_span_id,
        "attributes": {
            "sentry.category": {"type": "string", "value": "http"},
            "sentry.description": {
                "type": "string",
                "value": "GET https://www.service.io/users/[user]/settings/98765-adfghj",
            },
            "sentry.op": {"type": "string", "value": "http.client"},
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "http.request.method": {"type": "string", "value": "GET"},
            "sentry.action": {"type": "string", "value": "GET"},
            "server.address": {"type": "string", "value": "*.service.io"},
            "sentry.domain": {"type": "string", "value": "*.service.io"},
            "sentry.dsc.project_id": {"type": "string", "value": "42"},
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "5b8efff798038103d269b633813fc60c",
            },
            "sentry.dsc.transaction": {"type": "string", "value": "/my/fancy/endpoint"},
            "url.full": {
                "type": "string",
                "value": "https://www.service.io/users/[user]/settings/98765-adfghj",
            },
        },
    }


def test_spansv2_description_inference_array_attribute(
    mini_sentry,
    relay,
):
    """
    A test asserting that description inference works with array attributes.
    """

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].update(
        {"retentions": {"span": {"standard": 42, "downsampled": 1337}}}
    )

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)

    span = {
        "start_timestamp": ts.timestamp(),
        "end_timestamp": ts.timestamp() + 0.5,
        "trace_id": "5b8efff798038103d269b633813fc60c",
        "span_id": "eee19b7ec3c1b174",
        "is_segment": False,
        "name": "Test span",
        "status": "ok",
        "attributes": {
            "sentry.op": {"type": "string", "value": "cache.get"},
            "cache.key": {"type": "array", "value": ["posts:123", "posts:456"]},
        },
    }

    envelope = envelope_with_spans(
        span,
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "release": "foo@1.0",
            "environment": "prod",
            "transaction": "/my/fancy/endpoint",
        },
    )

    relay.send_envelope(project_id, envelope)

    envelope = mini_sentry.get_captured_envelope()
    item_payload = json.loads(envelope.items[0].payload.bytes.decode())
    item = item_payload["items"][0]

    assert item["attributes"] == {
        "cache.key": {"type": "array", "value": ["posts:123", "posts:456"]},
        "sentry.op": {"type": "string", "value": "cache.get"},
        "sentry.category": {"type": "string", "value": "cache"},
        "sentry.description": {
            "type": "string",
            "value": "posts:123, posts:456",
        },
        "sentry.dsc.project_id": {"type": "string", "value": "42"},
        "sentry.dsc.trace_id": {
            "type": "string",
            "value": "5b8efff798038103d269b633813fc60c",
        },
        "sentry.dsc.transaction": {"type": "string", "value": "/my/fancy/endpoint"},
        "sentry.observed_timestamp_nanos": {
            "type": "string",
            "value": time_within(ts, expect_resolution="ns"),
        },
        "sentry.relay.ingress": {"type": "string", "value": "container"},
        "sentry.client_sample_rate": {"type": "double", "value": 1.0},
        "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
    }


def test_invalid_spans(mini_sentry, relay):

    def span_id():
        counter = 1
        while True:
            yield f"{counter:016x}"
            counter += 1

    span_id = span_id()

    """
    A test asserting proper outcomes are emitted for invalid spans missing required attributes.
    """
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)

    valid_span = {
        "end_timestamp": ts.timestamp() + 0.5,
        "name": "some op",
        "span_id": "eee19b7ec3c1b174",
        "start_timestamp": ts.timestamp(),
        "status": "ok",
        "trace_id": "5b8efff798038103d269b633813fc60c",
    }

    # Need to exclude the `trace_id`, since this one is fundamentally required
    # for DSC validations. Envelopes with mismatching DSCs are entirely rejected.
    required_keys = valid_span.keys() - {"trace_id"}
    nonempty_keys = valid_span.keys() - {"trace_id", "name", "status"}

    invalid_spans = []
    for key in required_keys:
        invalid_span = valid_span.copy()
        invalid_span["span_id"] = next(span_id)
        del invalid_span[key]
        invalid_spans.append(invalid_span)

    for key in required_keys:
        invalid_span = valid_span.copy()
        invalid_span["span_id"] = next(span_id)
        invalid_span[key] = None
        invalid_spans.append(invalid_span)

    for key in nonempty_keys:
        invalid_span = valid_span.copy()
        invalid_span["span_id"] = next(span_id)
        invalid_span[key] = ""
        invalid_spans.append(invalid_span)

    envelope = envelope_with_spans(
        *(invalid_spans + [valid_span]),
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )
    relay.send_envelope(project_id, envelope)

    # Wait for the surviving span to arrive.
    envelope = mini_sentry.get_captured_envelope()
    spans = json.loads(envelope.items[0].payload.bytes.decode())["items"]

    assert len(spans) == 1
    spans[0].pop("attributes")  # irrelevant for this test
    assert spans[0] == valid_span

    # Rejections can arrive in separate outcome flushes.
    outcomes = mini_sentry.get_aggregated_outcomes(n=6)
    assert outcomes == [
        {
            "category": DataCategory.SPAN,
            "outcome": Outcome.INVALID,
            "quantity": 3,
            "reason": "invalid_span",
        },
        {
            "category": DataCategory.SPAN,
            "outcome": Outcome.INVALID,
            "reason": "no_data",
            "quantity": 4,
        },
        {
            "category": DataCategory.SPAN,
            "outcome": Outcome.INVALID,
            "reason": "timestamp",
            "quantity": 6,
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.INVALID,
            "quantity": 3,
            "reason": "invalid_span",
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.INVALID,
            "reason": "no_data",
            "quantity": 4,
        },
        {
            "category": DataCategory.SPAN_INDEXED,
            "outcome": Outcome.INVALID,
            "reason": "timestamp",
            "quantity": 6,
        },
    ]

    assert mini_sentry.captured_envelopes.empty()


@pytest.mark.parametrize(
    "delta,error",
    [
        (-timedelta(days=2), "past_timestamp"),
        (timedelta(days=2), "future_timestamp"),
    ],
)
def test_time_corrections(mini_sentry, relay, delta, error):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["retentions"] = {
        "span": {"standard": 1, "downsampled": 100},
    }

    relay = relay(mini_sentry)

    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": (ts + delta).timestamp(),
            "end_timestamp": (ts + delta).timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
        },
    )

    relay.send_envelope(project_id, envelope)

    if error == "past_timestamp":
        assert mini_sentry.get_aggregated_outcomes() == [
            {
                "category": DataCategory.SPAN,
                "outcome": Outcome.INVALID,
                "quantity": 1,
                "reason": "timestamp",
            },
            {
                "category": DataCategory.SPAN_INDEXED,
                "outcome": Outcome.INVALID,
                "quantity": 1,
                "reason": "timestamp",
            },
        ]
        assert mini_sentry.captured_envelopes.empty()
    else:
        envelope = mini_sentry.get_captured_envelope()
        item_payload = json.loads(envelope.items[0].payload.bytes.decode())
        assert item_payload["items"][0] == {
            "_meta": {
                "start_timestamp": {
                    "": {
                        "err": [
                            [
                                error,
                                {
                                    "sdk_time": time_within_delta(ts + delta),
                                    "server_time": time_within_delta(ts),
                                },
                            ]
                        ]
                    }
                }
            },
            "attributes": matches_any(),
            "status": "ok",
            "is_segment": True,
            "name": "some op",
            "start_timestamp": time_within_delta(ts),
            "end_timestamp": time_within_delta(ts),
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
        }


# This test's performance score logic has been ported
# from test_spans.py::test_span_ingestion_with_performance_scores
def test_spansv2_ingestion_with_performance_scores(
    mini_sentry, relay_with_processing, spans_consumer
):
    spans_consumer = spans_consumer()
    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["performanceScore"] = {
        "profiles": [
            {
                "name": "Desktop",
                "scoreComponents": [
                    {"measurement": "fcp", "weight": 0.15, "p10": 900, "p50": 1600},
                    {"measurement": "lcp", "weight": 0.30, "p10": 1200, "p50": 2400},
                    {"measurement": "fid", "weight": 0.30, "p10": 100, "p50": 300},
                    {"measurement": "cls", "weight": 0.25, "p10": 0.1, "p50": 0.25},
                    {"measurement": "ttfb", "weight": 0.0, "p10": 0.2, "p50": 0.4},
                ],
                "condition": {
                    "op": "or",
                    "inner": [
                        {
                            "op": "eq",
                            "name": "event.contexts.browser.name",
                            "value": "Firefox",
                        },
                        {
                            "op": "eq",
                            "name": "span.attributes.browser.name.value",
                            "value": "Firefox",
                        },
                    ],
                },
            },
            {
                "name": "Desktop INP",
                "scoreComponents": [
                    {"measurement": "inp", "weight": 1.0, "p10": 200, "p50": 400},
                ],
                "condition": {
                    "op": "or",
                    "inner": [
                        {
                            "op": "eq",
                            "name": "event.contexts.browser.name",
                            "value": "Firefox",
                        },
                        {
                            "op": "eq",
                            "name": "span.attributes.browser.name.value",
                            "value": "Firefox",
                        },
                    ],
                },
            },
        ],
    }

    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b175",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
            "attributes": {
                "sentry.op": {"value": "ui.interaction.click", "type": "string"},
                "sentry.segment.id": {"value": "bd429c44b67a3eb1", "type": "string"},
                "cls": {"value": 100.0, "type": "double"},
                "fcp": {"value": 200.0, "type": "double"},
                "fid": {"value": 300.0, "type": "double"},
                "lcp": {"value": 400.0, "type": "double"},
                "ttfb": {"value": 500.0, "type": "double"},
            },
        },
        {
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b176",
            "is_segment": True,
            "name": "some op",
            "status": "ok",
            "attributes": {
                "sentry.op": {"value": "ui.interaction.click", "type": "string"},
                "sentry.profile_id": {
                    "value": "3d9428087fda4ba0936788b70a7587d0",
                    "type": "string",
                },
                "sentry.segment.id": {"value": "cd429c44b67a3eb1", "type": "string"},
                "inp": {"value": 100.0, "type": "double"},
            },
        },
        metadata={
            "version": 2,
            "ingest_settings": {
                "infer_user_agent": "auto",
            },
        },
        trace_info={
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "public_key": project_config["publicKeys"][0]["publicKey"],
            "release": "foo@1.0",
            "environment": "prod",
            "transaction": "/my/fancy/endpoint",
        },
    )
    relay.send_envelope(project_id, envelope)

    spans = spans_consumer.get_spans(timeout=10.0, n=2)

    for span in spans:
        span.pop("received", None)

    # endpoint might overtake envelope
    spans.sort(key=lambda msg: msg["span_id"])

    expected_scores = [
        {
            "score.fcp": 0.14999972769539766,
            "score.fid": 0.14999999985,
            "score.lcp": 0.29986141375718806,
            "score.ratio.cls": 0.0,
            "score.ratio.fcp": 0.9999981846359844,
            "score.ratio.fid": 0.4999999995,
            "score.ratio.lcp": 0.9995380458572936,
            "score.ratio.ttfb": 0.0,
            "score.total": 0.5998611413025857,
            "score.ttfb": 0.0,
            "score.weight.cls": 0.25,
            "score.weight.fcp": 0.15,
            "score.weight.fid": 0.3,
            "score.weight.lcp": 0.3,
            "score.weight.ttfb": 0.0,
            "cls": 100.0,
            "fcp": 200.0,
            "fid": 300.0,
            "lcp": 400.0,
            "ttfb": 500.0,
            "score.cls": 0.0,
        },
        {
            "inp": 100.0,
            "score.inp": 0.9948129113413748,
            "score.ratio.inp": 0.9948129113413748,
            "score.total": 0.9948129113413748,
            "score.weight.inp": 1.0,
        },
    ]

    assert len(spans) == len(expected_scores)
    for span, scores in zip(spans, expected_scores):
        for key, score in scores.items():
            assert span["attributes"][key]["value"] == score


def test_spansv2_lcp_segment(mini_sentry, relay_with_processing, spans_consumer):
    """Tests that segment information is left in place for
    V2 web vital spans."""

    spans_consumer = spans_consumer()
    relay = relay_with_processing()

    project_id = 42
    mini_sentry.add_full_project_config(project_id)

    ts = datetime.now(timezone.utc)

    envelope = envelope_with_spans(
        {
            "name": "StreamGroup > GroupSummary > GroupHeaderRow > EventMessage > Message",
            "span_id": "9b2fc21fec8336be",
            "trace_id": "60af731187e44081a96d22205ab97561",
            "parent_span_id": "a84cb30362883928",
            "start_timestamp": ts.timestamp(),
            "end_timestamp": ts.timestamp() + 0.5,
            "is_segment": False,
            "status": "ok",
            "attributes": {
                "sentry.origin": {"value": "auto.http.browser.lcp", "type": "string"},
                "sentry.op": {"value": "ui.webvital.lcp", "type": "string"},
                "sentry.segment.name": {"value": "/issues/", "type": "string"},
                "sentry.segment.id": {"value": "a84cb30362883928", "type": "string"},
            },
        },
        metadata={
            "version": 2,
            "ingest_settings": {
                "infer_user_agent": "auto",
            },
        },
        trace_info={
            "trace_id": "60af731187e44081a96d22205ab97561",
            "environment": "control",
            "release": "backend@edca71dbf71173e6436087b69a110538b0f02a04",
            "public_key": "98443d956c9e40989a0139756c121c34",
            "transaction": "/issues/",
        },
    )
    relay.send_envelope(project_id, envelope)

    span = spans_consumer.get_span()

    assert span == {
        "name": "StreamGroup > GroupSummary > GroupHeaderRow > EventMessage > Message",
        "span_id": "9b2fc21fec8336be",
        "trace_id": "60af731187e44081a96d22205ab97561",
        "parent_span_id": "a84cb30362883928",
        "start_timestamp": time_is(ts.timestamp()),
        "end_timestamp": time_is(ts.timestamp() + 0.5),
        "is_segment": False,
        "status": "ok",
        "received": time_within(ts),
        "downsampled_retention_days": 90,
        "retention_days": 90,
        "key_id": 123,
        "organization_id": 1,
        "project_id": 42,
        "attributes": {
            "browser.name": {
                "type": "string",
                "value": "Firefox",
            },
            "browser.version": {
                "type": "string",
                "value": "42.0",
            },
            "sentry.dsc.project_id": {
                "type": "string",
                "value": "42",
            },
            "sentry.dsc.trace_id": {
                "type": "string",
                "value": "60af731187e44081a96d22205ab97561",
            },
            "sentry.observed_timestamp_nanos": {
                "type": "string",
                "value": time_within(ts, expect_resolution="ns"),
            },
            "sentry.origin": {
                "type": "string",
                "value": "auto.http.browser.lcp",
            },
            "sentry.op": {
                "type": "string",
                "value": "ui.webvital.lcp",
            },
            "sentry.relay.ingress": {"type": "string", "value": "container"},
            "sentry.client_sample_rate": {"type": "double", "value": 1.0},
            "sentry.relay.pipeline": {"type": "string", "value": "span_v2"},
            "sentry.segment.name": {
                "type": "string",
                "value": "/issues/",
            },
            "sentry.segment.id": {
                "type": "string",
                "value": "a84cb30362883928",
            },
            "user_agent.original": {
                "type": "string",
                "value": "RelayIntegrationTests/1.0.0 Firefox/42.0",
            },
        },
    }
