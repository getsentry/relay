import json
from copy import deepcopy
from dataclasses import dataclass, field
from uuid import uuid4

from .test_client_ip import (
    ASN_FEATURE,
    CITY_DB,
    DB,
    IP,
    NUMBER,
    ORG,
    STANDALONE_SPAN_ID,
    standalone_span,
    transaction,
)
from .test_replay_events import generate_replay_sdk_event
from .test_store import make_error


@dataclass(frozen=True, kw_only=True)
class EventCase:
    id: str
    supplied: dict[str, str | int] = field(default_factory=dict)
    expected: dict[str, str | int] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class ProjectCase:
    id: str
    events: tuple[EventCase, ...]
    config: dict = field(
        default_factory=lambda: {
            "features": [ASN_FEATURE],
            "datascrubbingSettings": {"scrubIpAddresses": False},
        }
    )
    applications: dict[str, list[str]] = field(default_factory=dict)
    omit_config: tuple[str, ...] = ()


LOOKUP = EventCase(id="lookup", expected={NUMBER: 15169, ORG: "Google Inc."})
NO_ASN = EventCase(id="no-asn")
SDK_NUMBER = EventCase(id="sdk-number", supplied={NUMBER: 42}, expected={NUMBER: 42})


PROCESSING_PROJECTS = (
    ProjectCase(
        id="enabled",
        events=(
            LOOKUP,  # Fill both ASN fields from the IP.
            SDK_NUMBER,  # Keep the SDK number and leave the organization absent.
            EventCase(
                id="sdk-organization",
                supplied={ORG: "SDK value"},
                expected={ORG: "SDK value"},
            ),  # Keep the SDK organization and leave the number absent.
        ),
    ),  # Fill missing ASN data and preserve SDK-supplied fields.
    ProjectCase(
        id="without-pii",
        config={
            "features": [ASN_FEATURE],
            "datascrubbingSettings": {
                "scrubIpAddresses": False,
                "scrubData": False,
            },
        },
        omit_config=("piiConfig",),
        events=(LOOKUP,),
    ),  # Lookup also works without scrubbing rules.
    ProjectCase(
        id="flag-off",
        config={"datascrubbingSettings": {"scrubIpAddresses": False}},
        events=(NO_ASN,),
    ),  # Disabling lookup leaves both fields absent.
    ProjectCase(
        id="scrub-ips",
        config={
            "features": [ASN_FEATURE],
            "datascrubbingSettings": {"scrubIpAddresses": True},
        },
        events=(LOOKUP, SDK_NUMBER),
    ),  # Disabling IP storage preserves both derived and supplied ASN data.
    ProjectCase(
        id="remove-source",
        applications={
            "$user.ip_address": ["@anything:remove"],
            "$span.data.'client.address'": ["@anything:remove"],
            "$span.attributes.'client.address'.value": ["@anything:remove"],
        },
        events=(LOOKUP,),
    ),  # Removing the source IP preserves the derived ASN.
    ProjectCase(
        id="remove-destination",
        applications={
            "tags.'client.as.organization'": ["@anything:remove"],
            "contexts.trace.data.'client.as.organization'": ["@anything:remove"],
            "$span.data.'client.as.organization'": ["@anything:remove"],
            "$span.attributes.'client.as.organization'.value": ["@anything:remove"],
        },
        events=(EventCase(id="number-only", expected={NUMBER: 15169}),),
    ),  # Scrubbing the organization preserves the ASN number.
)


def assert_span_asn(spans, tx, *, expected, case_id):
    # The transaction span, its child and the standalone span can arrive in any order.
    expected_ids = {
        tx["contexts"]["trace"]["span_id"],
        tx["spans"][0]["span_id"],
        STANDALONE_SPAN_ID,
    }
    seen = set()
    for _ in range(3):
        span = spans.get_span()
        span_id = span["span_id"]
        seen.add(span_id)
        for key in (NUMBER, ORG):
            attr = span["attributes"].get(key) or {}
            assert attr.get("value") == expected.get(key), (case_id, span_id, key)
    assert seen == expected_ids, case_id


def test_client_asn(
    mini_sentry, relay, relay_with_processing, events_consumer, spans_consumer
):
    events = events_consumer()
    spans = spans_consumer()

    def check_project(ingress, project_id, case: ProjectCase):
        project = mini_sentry.add_full_project_config(
            project_id, extra={"config": deepcopy(case.config)}
        )
        config = project["config"]
        config["piiConfig"]["applications"].update(case.applications)
        for key in case.omit_config:
            del config[key]
        for event in case.events:
            tx = transaction(IP, event.supplied)
            ingress.send_event(
                project_id,
                make_error(
                    {
                        "user": {"ip_address": IP},
                        "tags": event.supplied,
                        "contexts": {
                            "trace": {**tx["contexts"]["trace"], "data": {NUMBER: 123}}
                        },
                    }
                ),
            )
            ingress.send_event(project_id, tx)
            ingress.send_envelope(
                project_id, standalone_span(project, IP, event.supplied)
            )

            error, _ = events.get_event()
            assert error["contexts"]["trace"]["data"][NUMBER] == 123
            tags = dict(error.get("tags", []))
            expected_tags = {k: str(v) for k, v in event.expected.items()}
            for key in (NUMBER, ORG):
                assert tags.get(key) == expected_tags.get(key), (case.id, event.id, key)

            assert_span_asn(
                spans, tx, expected=event.expected, case_id=(case.id, event.id)
            )

    processor = relay_with_processing(options=DB)
    for project_id, case in enumerate(PROCESSING_PROJECTS, start=42):
        check_project(processor, project_id, case)

    # Without a database the processor can only preserve supplied ASN fields.
    without_db = relay_with_processing()
    check_project(
        without_db, 98, ProjectCase(id="no-database", events=(NO_ASN, SDK_NUMBER))
    )
    # Use the same processor to verify that the forwarder's lookup survives.
    forwarder = relay(without_db, options=DB)
    check_project(forwarder, 99, ProjectCase(id="forwarder-only", events=(LOOKUP,)))


def test_replay_city_and_asn(mini_sentry, relay):
    ingress = relay(mini_sentry, options={"geoip": {**CITY_DB, **DB["geoip"]}})
    # Replay tags are strings, including an SDK-supplied ASN number.
    sdk_number = EventCase(
        id="sdk-number", supplied={NUMBER: "42"}, expected={NUMBER: "42"}
    )
    projects = (
        ProjectCase(
            id="enabled",
            config={"features": [ASN_FEATURE]},
            events=(
                EventCase(id="lookup", expected={NUMBER: "29518", ORG: "Bredband2 AB"}),
                sdk_number,
            ),
        ),  # Fill both tags only when the SDK supplied neither.
        ProjectCase(
            id="disabled",
            config={"features": []},
            events=(NO_ASN, sdk_number),
        ),  # Turning off ASN leaves City and SDK tags intact.
        ProjectCase(
            id="scrub-organization",
            config={"features": [ASN_FEATURE]},
            applications={f"tags.'{ORG}'": ["@anything:remove"]},
            events=(
                EventCase(id="number-only", expected={NUMBER: "29518"}),
                sdk_number,
            ),
        ),  # Replay scrubbing removes the organization after lookup.
    )
    for project_id, case in enumerate(projects, start=42):
        config = mini_sentry.add_full_project_config(project_id)["config"]
        config["features"] = ["organizations:session-replay", *case.config["features"]]
        config["piiConfig"]["applications"].update(case.applications)
        for event in case.events:
            replay = generate_replay_sdk_event(uuid4().hex)
            replay["user"]["ip_address"] = "89.160.20.112"
            replay["tags"].update(event.supplied)
            ingress.send_replay_event(
                project_id, replay, envelope_headers={"event_id": replay["event_id"]}
            )
            envelope = mini_sentry.get_captured_envelope()
            item = next(i for i in envelope.items if i.type == "replay_event")
            payload = json.loads(item.payload.bytes)
            assert payload["user"]["geo"]["city"] == "Linköping", (case.id, event.id)
            tags = dict(payload["tags"])
            for key in (NUMBER, ORG):
                assert tags.get(key) == event.expected.get(key), (
                    case.id,
                    event.id,
                    key,
                )


def test_client_asn_preserves_upstream_removal(
    mini_sentry, relay, relay_with_processing, events_consumer, spans_consumer
):
    events = events_consumer()
    spans = spans_consumer()
    processing = relay_with_processing(options=DB)
    forwarder = relay(processing, options=DB)
    headers = {"X-Forwarded-For": "2600::1"}

    def check_project(project_id, *, keys, case: EventCase):
        project = mini_sentry.add_full_project_config(project_id)
        project["config"].setdefault("features", []).append(ASN_FEATURE)
        rules = project["config"]["piiConfig"]["applications"]
        rules.update({key: ["@anything:remove"] for key in keys})
        error = make_error({"user": {"ip_address": IP}, "tags": case.supplied})
        tx = transaction(IP, case.supplied)
        forwarder.send_event(project_id, error, headers=headers)
        forwarder.send_event(project_id, tx, headers=headers)
        forwarder.send_envelope(
            project_id, standalone_span(project, IP, case.supplied), headers=headers
        )

        error, _ = events.get_event()
        tags = dict(error.get("tags", []))
        expected_tags = {k: str(v) for k, v in case.expected.items()}
        for key in (NUMBER, ORG):
            assert tags.get(key) == expected_tags.get(key), (case.id, key)
        assert_span_asn(spans, tx, expected=case.expected, case_id=case.id)

    # Removing the source IP at ingress must preserve the ASN it supplied.
    check_project(
        42,
        keys=(
            "$user.ip_address",
            "$span.data.'client.address'",
            "$span.attributes.'client.address'.value",
        ),
        case=LOOKUP,
    )
    # The processor must not look up a replacement for a scrubbed SDK number.
    check_project(
        43,
        keys=(
            "tags.'client.as.number'",
            "$span.data.'client.as.number'",
            "contexts.trace.data.'client.as.number'",
            "$span.attributes.'client.as.number'.value",
        ),
        case=EventCase(id="removed-sdk-number", supplied={NUMBER: 42}, expected={}),
    )


def test_client_asn_address_selection(
    mini_sentry, relay_with_processing, events_consumer, spans_consumer
):
    project = mini_sentry.add_full_project_config(42)
    project["config"].setdefault("features", []).append(ASN_FEATURE)
    # This legacy selector applies only to the transaction span, even though
    # standalone spans use the same convention names for the generated fields.
    project["config"]["piiConfig"]["applications"][
        "contexts.trace.data.'client.as.organization'"
    ] = ["@anything:remove"]
    events = events_consumer()
    spans = spans_consumer()
    processing = relay_with_processing(options={"geoip": {**CITY_DB, **DB["geoip"]}})
    headers = {"X-Forwarded-For": IP}

    def check_standalone_addresses():
        for addr, expected_address, expected_asn in [
            # Resolve the marker from the connection before lookup.
            ("{{auto}}", IP, {NUMBER: 15169, ORG: "Google Inc."}),
            # An explicit IPv6 address overrides the forwarded IPv4 address.
            ("2600::1", "2600::1", {NUMBER: 237, ORG: "Merit Network Inc."}),
            ("192.0.2.1", "192.0.2.1", {}),  # Valid IP missing from the database.
            # Hostnames cannot supply an IP.
            ("example.invalid", "example.invalid", {}),
        ]:
            processing.send_envelope(
                42, standalone_span(project, addr, {}), headers=headers
            )
            attrs = spans.get_span()["attributes"]
            assert attrs["client.address"]["value"] == expected_address, addr
            assert "user.geo.city" not in attrs, addr
            assert {
                key: attrs[key]["value"] for key in attrs.keys() & {NUMBER, ORG}
            } == expected_asn, addr

    def check_transaction_inheritance():
        tx = transaction("89.160.20.112", {})
        tx["spans"][0]["data"] = {}
        tx["spans"].append(
            {
                **tx["spans"][0],
                "span_id": "cccccccccccccccc",
                "data": {"client.address": "2600::1", "user.ip_address": IP},
            }
        )
        processing.send_event(42, tx, headers=headers)
        results = {
            s["span_id"]: s["attributes"]
            for s in (spans.get_span(), spans.get_span(), spans.get_span())
        }
        transaction_span = results[tx["contexts"]["trace"]["span_id"]]
        assert transaction_span[NUMBER]["value"] == 29518
        assert (transaction_span.get(ORG) or {}).get("value") is None

        # Only the transaction span matches the trace selector. Both children keep the
        # transaction's organization, even when a child has its own addresses.
        for child in tx["spans"]:
            attrs = results[child["span_id"]]
            assert attrs[NUMBER]["value"] == 29518, child["span_id"]
            assert attrs[ORG]["value"] == "Bredband2 AB", child["span_id"]
            assert attrs["user.geo.city"]["value"] == "Linköping", child["span_id"]

    def check_embedded_markers():
        # Embedded markers stay literal. Both spans inherit the transaction user's ASN.
        tx = transaction("2600::1", {})
        tx["contexts"]["trace"]["data"] = {"client.address": "{{auto}}"}
        tx["spans"][0]["data"] = {"user.ip_address": "{{auto}}"}
        processing.send_event(42, tx, headers=headers)
        by_segment = {
            span["is_segment"]: span["attributes"]
            for span in (spans.get_span(), spans.get_span())
        }
        for is_segment, key in [(True, "client.address"), (False, "user.ip_address")]:
            attrs = by_segment[is_segment]
            assert attrs[key]["value"] == "{{auto}}"
            assert attrs[NUMBER]["value"] == 237

    def check_error_addresses():
        processing.send_event(
            42, make_error({"user": {"ip_address": "{{auto}}"}}), headers=headers
        )
        error, _ = events.get_event()
        assert dict(error["tags"])[NUMBER] == "15169"

        # The marker resolves on the request while the explicit user IP supplies the ASN.
        event = make_error(
            {
                "request": {"env": {"REMOTE_ADDR": "{{auto}}"}},
                "user": {"ip_address": "2600::1"},
            }
        )
        processing.send_event(42, event, headers=headers)
        error, _ = events.get_event()
        assert error["request"]["env"]["REMOTE_ADDR"] == IP
        assert error["user"]["ip_address"] == "2600::1"
        assert dict(error["tags"])[NUMBER] == "237"

    check_standalone_addresses()
    check_transaction_inheritance()
    check_embedded_markers()
    check_error_addresses()


def test_client_asn_scrubbed_ip_and_indexed_destination(
    mini_sentry, relay_with_processing, events_consumer, spans_consumer
):
    project = mini_sentry.add_full_project_config(42)
    config = project["config"]
    # Discarding the transaction affects storage only. Extracted spans still follow
    # transaction rules, while a standalone span follows the V2 attribute rules.
    config.setdefault("features", []).extend(
        [ASN_FEATURE, "projects:discard-transaction"]
    )
    pii = config["piiConfig"]
    pii["rules"]["replace-ip"] = {
        "type": "pattern",
        "pattern": r"^1\.0\.0\.1$",
        "redaction": {"method": "replace", "text": "2600::1"},
    }
    pii["applications"].update(
        {
            "$user.ip_address": ["replace-ip"],
            "$span.attributes.'client.address'.value": ["replace-ip"],
            "spans.1.data.'client.as.organization'": ["@anything:remove"],
            "$span.attributes.'client.as.organization'.value": ["@anything:remove"],
        }
    )
    events = events_consumer()
    spans = spans_consumer()
    processing = relay_with_processing(options=DB)

    # Both IPs match the fixture. Lookup uses the input, before substitution.
    processing.send_event(42, make_error({"user": {"ip_address": IP}}))
    error, _ = events.get_event()
    assert error["user"]["ip_address"] == "2600::1"
    assert dict(error["tags"])[NUMBER] == "15169"

    # Disabling IP storage removes both IP fields and preserves the lookup.
    scrub = mini_sentry.add_full_project_config(43)["config"]
    scrub.setdefault("features", []).append(ASN_FEATURE)
    scrub["datascrubbingSettings"] = {"scrubIpAddresses": True}
    processing.send_event(
        43, make_error({"request": {"env": {"REMOTE_ADDR": "2600::1"}}})
    )
    error, _ = events.get_event()
    assert error["request"]["env"]["REMOTE_ADDR"] is None
    assert (error.get("user") or {}).get("ip_address") is None
    assert dict(error["tags"])[NUMBER] == "237"

    tx = transaction(IP, {})
    first = tx["spans"][0]
    for span_id in (
        "cccccccccccccccc",  # The rule removes the organization from spans[1].
        "dddddddddddddddd",  # The same address keeps its organization on spans[2].
    ):
        tx["spans"].append(
            {**first, "span_id": span_id, "data": {"client.address": "2600::1"}}
        )
    processing.send_event(42, tx)
    processing.send_envelope(42, standalone_span(project, IP, {}))
    by_id = {}
    for _ in range(5):
        span = spans.get_span()
        attrs = span["attributes"]
        pipeline = "span_v2" if span["span_id"] == STANDALONE_SPAN_ID else "transaction"
        assert attrs["sentry.relay.pipeline"]["value"] == pipeline
        by_id[span["span_id"]] = tuple(
            (attrs.get(k) or {}).get("value") for k in (NUMBER, ORG)
        )
    assert by_id[tx["contexts"]["trace"]["span_id"]] == (15169, "Google Inc.")
    assert by_id[first["span_id"]] == (15169, "Google Inc.")
    # Only the standalone span matches the V2 attribute selector.
    assert by_id[STANDALONE_SPAN_ID] == (15169, None)
    assert by_id["cccccccccccccccc"] == (15169, None)
    assert by_id["dddddddddddddddd"] == (15169, "Google Inc.")


def test_request_asn_through_two_relays(mini_sentry, relay):
    config = mini_sentry.add_full_project_config(42)["config"]
    config["features"] = ["organizations:session-replay", ASN_FEATURE]
    config["datascrubbingSettings"] = {"scrubIpAddresses": True}
    options = {"geoip": {**CITY_DB, **DB["geoip"]}, "normalization": {"level": "full"}}
    ingress = relay(relay(mini_sentry, options=options), options=options)
    request = {"env": {"REMOTE_ADDR": "89.160.20.112"}}

    # The request can supply ASN independently of any SDK-supplied City information.
    ingress.send_event(
        42,
        make_error({"user": {"geo": {"city": "SDK city"}}, "request": request}),
        headers={"X-Forwarded-For": IP},
    )
    error = mini_sentry.get_captured_envelope().get_event()
    assert error["user"]["geo"]["city"] == "SDK city"
    assert dict(error["tags"])[NUMBER] == "29518"

    # A user marker inherits the request IP. An explicit IP takes precedence.
    for address, expected in (("{{auto}}", 29518), (IP, 15169)):
        tx = transaction(address, {})
        tx["request"] = request
        tx["spans"][0]["data"] = {}
        ingress.send_event(42, tx)
        payload = mini_sentry.get_captured_envelope().get_transaction_event()
        assert payload["contexts"]["trace"]["data"][NUMBER] == expected
        assert payload["spans"][0]["data"][NUMBER] == expected

    for user, city, number in (
        ({}, "Linköping", "29518"),
        ({"ip_address": "216.160.83.56"}, "Milton", "209"),
    ):
        replay = generate_replay_sdk_event(uuid4().hex)
        replay["request"] = request
        replay["user"] = user
        ingress.send_replay_event(
            42, replay, envelope_headers={"event_id": replay["event_id"]}
        )
        envelope = mini_sentry.get_captured_envelope()
        item = next(i for i in envelope.items if i.type == "replay_event")
        payload = json.loads(item.get_bytes())
        assert (payload["request"].get("env") or {}).get("REMOTE_ADDR") is None
        assert payload["user"].get("ip_address") is None
        assert payload["user"]["geo"]["city"] == city
        assert dict(payload["tags"])[NUMBER] == number
