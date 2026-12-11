import hmac
import json
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sentry_sdk.envelope import Envelope

from .test_replay_events import generate_replay_sdk_event
from .test_spansv2 import envelope_with_spans
from .test_store import make_error, make_transaction

DB = {
    "geoip": {
        "asn_path": str(
            Path(__file__).resolve().parents[1] / "fixtures/GeoLite2-ASN-Test.mmdb"
        )
    }
}
CITY_DB = {
    "city_path": str(
        Path(__file__).resolve().parents[1] / "fixtures/GeoIP2-Enterprise-Test.mmdb"
    )
}
NUMBER = "client.as.number"
ORG = "client.as.organization"
ASN_TYPES = {NUMBER: "integer", ORG: "string"}
IP = "1.0.0.1"
IP_HASH = hmac.digest(b"", IP.encode(), "sha1").hex().upper()
ASN_FEATURE = "projects:relay-client-asn-lookup"
HASH_USER_IP = {"$user.ip_address": ["@ip:hash"]}
HASH_AND_REMOVE_REMOTE = {
    **HASH_USER_IP,
    "$request.env.REMOTE_ADDR": ["@anything:remove"],
}


def transaction(ip, supplied):
    tx = make_transaction({"user": {"ip_address": ip}} if ip is not None else {})
    trace = tx["contexts"]["trace"]
    trace["data"] = supplied
    tx["spans"] = [
        {
            "span_id": "bbbbbbbbbbbbbbbb",
            "trace_id": trace["trace_id"],
            "parent_span_id": trace["span_id"],
            "start_timestamp": tx["start_timestamp"],
            "timestamp": tx["timestamp"],
            "op": "http.server",
            "data": {"client.address": ip, **supplied},
        }
    ]
    return tx


def address_fields(client, user):
    return {
        k: v for k, v in (("client.address", client), ("user.ip_address", user)) if v
    }


def standalone_span(project, ip, supplied, *, user_ip=None, infer_ip=None):
    trace_id = uuid4().hex
    now = datetime.now(UTC).timestamp()
    attrs = {
        key: {"type": "string", "value": value}
        for key, value in address_fields(ip, user_ip).items()
    }
    for k, v in supplied.items():
        attrs[k] = {"type": ASN_TYPES[k], "value": v}
    return envelope_with_spans(
        {
            "trace_id": trace_id,
            "span_id": "eeeeeeeeeeeeeeee",
            "is_segment": True,
            "name": "request",
            "status": "ok",
            "start_timestamp": now - 1,
            "end_timestamp": now,
            "attributes": attrs,
        },
        metadata=(
            {"version": 2, "ingest_settings": {"infer_ip": infer_ip}}
            if infer_ip
            else None
        ),
        trace_info={
            "trace_id": trace_id,
            "public_key": project["publicKeys"][0]["publicKey"],
        },
    )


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
            "$span.attributes.'client.as.organization'.value": ["@anything:remove"],
        },
        events=(EventCase(id="number-only", expected={NUMBER: 15169}),),
    ),  # Scrubbing the organization preserves the ASN number.
)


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

            seen = set()
            for _ in range(3):
                span = spans.get_span()
                seen.add(span["span_id"])
                for key in (NUMBER, ORG):
                    attr = span["attributes"].get(key) or {}
                    assert attr.get("value") == event.expected.get(key), (
                        case.id,
                        event.id,
                        span["span_id"],
                        key,
                    )
            assert seen == {
                tx["contexts"]["trace"]["span_id"],
                "bbbbbbbbbbbbbbbb",
                "eeeeeeeeeeeeeeee",
            }, (case.id, event.id)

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


def test_client_ip_enrichment_at_ingress(
    mini_sentry,
    relay,
    relay_credentials,
    relay_with_processing,
    events_consumer,
    spans_consumer,
):
    project = mini_sentry.add_full_project_config(42)
    project["config"]["features"] = [ASN_FEATURE]
    options = {"geoip": {**CITY_DB, **DB["geoip"]}}
    credentials = relay_credentials()
    processor = relay_with_processing(options=options, static_credentials=credentials)
    pop = relay(
        processor,
        credentials=credentials,
        options={**options, "normalization": {"level": "full"}},
    )
    events = events_consumer()
    spans = spans_consumer()

    report = (
        Path(__file__).parent / "fixtures/security_report/csp.input.json"
    ).read_bytes()
    client_ip = "89.160.20.112"
    server_ip = "216.160.83.56"
    headers = {"X-Forwarded-For": f"{client_ip}, 192.0.2.20"}
    for ingress in (processor, pop):
        response = ingress.post(
            f"/api/42/security/?sentry_key={project['publicKeys'][0]['publicKey']}",
            headers={**headers, "Content-Type": "application/csp-report"},
            data=report,
        )
        response.raise_for_status()
        event, _ = events.get_event()
        assert event["type"] == "csp"
        assert event["user"]["ip_address"] == client_ip
        assert event["user"]["geo"]["city"] == "Linköping"
        assert dict(event["tags"])[NUMBER] == "29518"

        # A server SDK's user or request address can differ from the SDK's transport.
        request = {"env": {"REMOTE_ADDR": server_ip}}
        for fields, ip, city, asn in [
            # REMOTE_ADDR takes priority over the SDK's transport address.
            ({"request": request}, server_ip, "Milton", "209"),
            # An explicit user IP takes priority over both.
            (
                {"request": request, "user": {"ip_address": client_ip}},
                client_ip,
                "Linköping",
                "29518",
            ),
        ]:
            ingress.send_event(
                42,
                make_error({"platform": "python", **fields}),
                headers={"X-Forwarded-For": IP},
            )
            event, _ = events.get_event()
            assert event["user"]["ip_address"] == ip
            assert event["user"]["geo"]["city"] == city
            assert dict(event["tags"])[NUMBER] == asn

        for client, user, setting, address, city, asn in [
            # Only opt-in lets an addressless span use the connection IP.
            (None, None, "auto", client_ip, "Linköping", 29518),
            (None, None, "never", None, None, None),
            # A user IP supplies lookups without creating client.address.
            (None, server_ip, "never", None, "Milton", 209),
            # An explicit client.address wins over the connection and the user IP.
            (server_ip, None, "auto", server_ip, "Milton", 209),
            (server_ip, client_ip, "never", server_ip, "Milton", 209),
        ]:
            envelope = standalone_span(
                project, client, {}, user_ip=user, infer_ip=setting
            )
            ingress.send_envelope(42, envelope, headers=headers)
            attrs = spans.get_span()["attributes"]
            assert attrs.get("client.address", {}).get("value") == address
            assert attrs.get(NUMBER, {}).get("value") == asn
            assert attrs.get("user.geo.city", {}).get("value") == city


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


def test_replay_scrubs_remote_addr_before_user_backfill(mini_sentry, relay):
    config = mini_sentry.add_full_project_config(42)["config"]
    config["features"] = ["organizations:session-replay", ASN_FEATURE]
    config["piiConfig"]["applications"].update(HASH_AND_REMOVE_REMOTE)
    options = {"geoip": {**CITY_DB, **DB["geoip"]}}
    ingress = relay(relay(mini_sentry, options=options), options=options)
    ip = "89.160.20.112"
    for user, expected_id in [
        # REMOTE_ADDR is the only IP. Removing it leaves no source for a user ID.
        ({}, None),
        # The SDK also supplied user.ip_address, so its hash becomes the user ID.
        ({"ip_address": ip}, hmac.digest(b"", ip.encode(), "sha1").hex().upper()),
    ]:
        replay = generate_replay_sdk_event(uuid4().hex)
        replay["request"]["env"] = {"REMOTE_ADDR": ip}
        replay["user"] = user
        ingress.send_replay_event(
            42, replay, envelope_headers={"event_id": replay["event_id"]}
        )
        envelope = mini_sentry.get_captured_envelope()
        item = next(i for i in envelope.items if i.type == "replay_event")
        payload = json.loads(item.payload.bytes)
        assert (payload["request"].get("env") or {}).get("REMOTE_ADDR") is None
        assert payload["user"].get("ip_address") is None
        assert payload["user"].get("id") == expected_id
        assert payload["user"]["geo"]["city"] == "Linköping"
        assert dict(payload["tags"])[NUMBER] == "29518"


def test_fully_normalized_event_skips_ip_enrichment(
    mini_sentry, relay_credentials, relay_with_processing, events_consumer
):
    project = mini_sentry.add_full_project_config(42)["config"]
    project["features"] = [ASN_FEATURE]
    project["piiConfig"]["applications"].update(HASH_AND_REMOVE_REMOTE)
    credentials = relay_credentials()
    processor = relay_with_processing(
        options={"geoip": {**CITY_DB, **DB["geoip"]}}, static_credentials=credentials
    )
    events = events_consumer()
    ip = "89.160.20.112"
    envelope = Envelope(headers={"event_id": uuid4().hex})
    envelope.add_event(
        make_error(
            {"user": {"ip_address": ip}, "request": {"env": {"REMOTE_ADDR": ip}}}
        )
    )
    envelope.items[0].headers["fully_normalized"] = True
    processor.send_envelope(
        42, envelope, headers={"X-Sentry-Relay-Id": credentials["id"]}
    )

    event, _ = events.get_event()
    assert event["user"]["id"] == hmac.digest(b"", ip.encode(), "sha1").hex().upper()
    assert event["user"].get("ip_address") is None
    assert ((event.get("request") or {}).get("env") or {}).get("REMOTE_ADDR") is None
    assert event["user"].get("geo") is None
    assert NUMBER not in dict(event.get("tags") or [])


@dataclass(frozen=True, kw_only=True)
class PopCase:
    id: str
    platform: str
    expected_ip: str | None
    expected_asn: str | None
    sdk_settings: dict[str, str] = field(default_factory=dict)
    scrub_ip: bool = False
    features: tuple[str, ...] = (ASN_FEATURE,)


def test_client_ip_through_full_normalizing_pop(
    mini_sentry,
    relay,
    relay_credentials,
    relay_with_processing,
    events_consumer,
):
    credentials = relay_credentials()
    events = events_consumer()
    processor = relay_with_processing(static_credentials=credentials)
    pop = relay(
        processor,
        credentials=credentials,
        options={
            "geoip": {**CITY_DB, **DB["geoip"]},
            "normalization": {"level": "full"},
        },
    )
    ip = "89.160.20.112"
    headers = {"X-Forwarded-For": f"{ip}, 1.0.0.1"}

    cases = (
        PopCase(
            id="server-default",
            platform="python",
            expected_ip=None,
            expected_asn="29518",
        ),  # A server SDK's connection IP can supply lookups without being stored.
        PopCase(
            id="browser-default",
            platform="javascript",
            expected_ip=ip,
            expected_asn="29518",
        ),  # Browser SDKs infer the user IP by default.
        PopCase(
            id="opt-in",
            platform="python",
            sdk_settings={"infer_ip": "auto"},
            expected_ip=ip,
            expected_asn="29518",
        ),  # Explicit opt-in enables backfill for a server SDK.
        PopCase(
            id="opt-out",
            platform="python",
            sdk_settings={"infer_ip": "never"},
            expected_ip=None,
            expected_asn="29518",
        ),  # Opting out of backfill still permits City and ASN lookups.
        PopCase(
            id="scrub-ip",
            platform="python",
            scrub_ip=True,
            expected_ip=None,
            expected_asn="29518",
        ),  # Disabling IP storage keeps both lookup results.
        PopCase(
            id="asn-disabled",
            platform="python",
            features=(),
            expected_ip=None,
            expected_asn=None,
        ),  # The ASN flag has no effect on City.
    )
    for project_id, case in enumerate(cases, start=42):
        project = mini_sentry.add_full_project_config(project_id)["config"]
        project["features"] = list(case.features)
        project["datascrubbingSettings"] = {"scrubIpAddresses": case.scrub_ip}
        pop.send_event(
            project_id,
            make_error(
                {"platform": case.platform, "sdk": {"settings": case.sdk_settings}}
            ),
            headers=headers,
        )
        event, _ = events.get_event()
        user = event.get("user") or {}
        assert user.get("ip_address") == case.expected_ip, case.id
        assert (user.get("geo") or {}).get("city") == "Linköping", case.id
        assert dict(event.get("tags") or []).get(NUMBER) == case.expected_asn, case.id

    # Once the PoP removes an explicit source, the processor must not substitute XFF.
    for project_id, selector, fields in [
        (98, "$request.env.REMOTE_ADDR", {"request": {"env": {"REMOTE_ADDR": ip}}}),
        (99, "$user.ip_address", {"user": {"ip_address": ip}}),
    ]:
        project = mini_sentry.add_full_project_config(project_id)["config"]
        project["features"] = [ASN_FEATURE]
        project["piiConfig"]["applications"][selector] = ["@anything:remove"]
        pop.send_event(
            project_id,
            make_error({"sdk": {"settings": {"infer_ip": "auto"}}, **fields}),
            headers={"X-Forwarded-For": "216.160.83.56"},
        )
        event, _ = events.get_event()
        user = event.get("user") or {}
        assert user.get("ip_address") is None
        assert ((event.get("request") or {}).get("env") or {}).get(
            "REMOTE_ADDR"
        ) is None
        assert (user.get("geo") or {}).get("city") == "Linköping"
        assert dict(event.get("tags") or []).get(NUMBER) == "29518"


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
        forwarder.send_event(project_id, error, headers=headers)
        forwarder.send_event(
            project_id, transaction(IP, case.supplied), headers=headers
        )
        forwarder.send_envelope(
            project_id, standalone_span(project, IP, case.supplied), headers=headers
        )

        error, _ = events.get_event()
        tags = dict(error.get("tags", []))
        expected_tags = {k: str(v) for k, v in case.expected.items()}
        for key in (NUMBER, ORG):
            assert tags.get(key) == expected_tags.get(key), (case.id, key)
        for _ in range(3):
            span = spans.get_span()
            for key in (NUMBER, ORG):
                attr = span["attributes"].get(key) or {}
                assert attr.get("value") == case.expected.get(key), (
                    case.id,
                    span["span_id"],
                    key,
                )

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
    # This legacy selector applies only to the transaction segment, even though
    # standalone spans use the same convention names for the generated fields.
    project["config"]["piiConfig"]["applications"][
        "contexts.trace.data.'client.as.organization'"
    ] = ["@anything:remove"]
    events = events_consumer()
    spans = spans_consumer()
    processing = relay_with_processing(options={"geoip": {**CITY_DB, **DB["geoip"]}})
    headers = {"X-Forwarded-For": IP}

    for addr, expected_address, expected_asn in [
        # Resolve the marker from the connection before lookup.
        ("{{auto}}", IP, {NUMBER: 15169, ORG: "Google Inc."}),
        # An explicit IPv6 address overrides the forwarded IPv4 address.
        ("2600::1", "2600::1", {NUMBER: 237, ORG: "Merit Network Inc."}),
        ("192.0.2.1", "192.0.2.1", {}),  # Valid IP missing from the database.
        ("example.invalid", "example.invalid", {}),  # Hostnames cannot supply an IP.
    ]:
        processing.send_envelope(
            42, standalone_span(project, addr, {}), headers=headers
        )
        attrs = spans.get_span()["attributes"]
        assert attrs["client.address"]["value"] == expected_address
        assert "user.geo.city" not in attrs
        assert {
            key: attrs[key]["value"] for key in attrs.keys() & {NUMBER, ORG}
        } == expected_asn

    # Embedded spans inherit enrichment from the transaction's user IP.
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
    assert results[tx["contexts"]["trace"]["span_id"]][NUMBER]["value"] == 29518
    assert (results[tx["contexts"]["trace"]["span_id"]].get(ORG) or {}).get(
        "value"
    ) is None
    assert results["cccccccccccccccc"][NUMBER]["value"] == 29518
    assert results["cccccccccccccccc"]["user.geo.city"]["value"] == "Linköping"
    child = results["bbbbbbbbbbbbbbbb"]
    assert child["user.geo.city"]["value"] == "Linköping"
    assert child[NUMBER]["value"] == 29518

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


def test_client_asn_scrubbed_ip_and_indexed_destination(
    mini_sentry, relay_with_processing, events_consumer, spans_consumer
):
    project = mini_sentry.add_full_project_config(42)
    config = project["config"]
    config.setdefault("features", []).append(ASN_FEATURE)
    pii = config["piiConfig"]
    pii["rules"]["replace-ip"] = {
        "type": "pattern",
        "pattern": r"^1\.0\.0\.1$",
        "redaction": {"method": "replace", "text": "2600::1"},
    }
    pii["applications"].update(
        {
            "$request.env.REMOTE_ADDR": ["@anything:remove"],
            "$user.ip_address": ["replace-ip"],
            "$span.attributes.'client.address'.value": ["replace-ip"],
            "spans.1.data.'client.as.organization'": ["@anything:remove"],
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

    # The ASN survives while both the source and its raw copy are removed.
    processing.send_event(
        42, make_error({"request": {"env": {"REMOTE_ADDR": "2600::1"}}})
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
        by_id[span["span_id"]] = tuple(
            (attrs.get(k) or {}).get("value") for k in (NUMBER, ORG)
        )
    assert by_id[tx["contexts"]["trace"]["span_id"]] == (15169, "Google Inc.")
    assert by_id[first["span_id"]] == (15169, "Google Inc.")
    assert by_id["eeeeeeeeeeeeeeee"] == (15169, "Google Inc.")
    assert by_id["cccccccccccccccc"] == (15169, None)
    assert by_id["dddddddddddddddd"] == (15169, "Google Inc.")


@dataclass(frozen=True, kw_only=True)
class HashCase:
    id: str
    event: dict
    expected_id: str | None
    expected_remote: str | None


def test_client_ip_hash_survives_relay_hops(mini_sentry, relay):
    options = {**DB, "normalization": {"level": "full"}}
    upstream = relay(mini_sentry, options=options)
    ingress = relay(upstream, options=options)

    def check_project(
        project_id, *, applications, scrub_ips, cases: tuple[HashCase, ...]
    ):
        config = mini_sentry.add_basic_project_config(project_id)["config"]
        config["features"] = [ASN_FEATURE]
        config["datascrubbingSettings"] = {"scrubIpAddresses": scrub_ips}
        config["piiConfig"]["applications"].update(applications)

        for case in cases:
            ingress.send_event(project_id, case.event, headers={"X-Forwarded-For": IP})
            payload = mini_sentry.get_captured_envelope().get_event()
            user = payload.get("user") or {}
            assert user.get("id") == case.expected_id, case.id
            assert user.get("ip_address") is None, case.id
            env = payload.get("request", {}).get("env") or {}
            assert env.get("REMOTE_ADDR") == case.expected_remote, case.id
            assert dict(payload["tags"])[NUMBER] == "15169", case.id

    check_project(
        42,
        applications=HASH_AND_REMOVE_REMOTE,
        scrub_ips=True,
        cases=(
            HashCase(
                id="explicit",
                event={"user": {"ip_address": IP}},
                expected_id=IP_HASH,
                expected_remote=None,
            ),  # The hash survives even when IP storage is disabled.
            HashCase(
                id="removed-remote",
                event={"request": {"env": {"REMOTE_ADDR": IP}}},
                expected_id=None,
                expected_remote=None,
            ),  # A removed request IP supplies ASN but cannot identify the user.
            HashCase(
                id="auto",
                event={"user": {"ip_address": "{{auto}}"}},
                expected_id=IP_HASH,
                expected_remote=None,
            ),  # The marker lets Relay hash the connection IP.
        ),
    )
    check_project(
        43,
        applications=HASH_USER_IP,
        scrub_ips=False,
        cases=(
            HashCase(
                id="retained-remote",
                event={"request": {"env": {"REMOTE_ADDR": IP}}},
                expected_id=IP_HASH,
                expected_remote=IP,
            ),  # A retained request IP can supply the user hash.
        ),
    )


@dataclass(frozen=True, kw_only=True)
class UserCase:
    id: str
    supplied: dict[str, str]
    expected_user: dict[str, str]
    expected_tag: str | None


def test_transaction_user_skips_placeholders(mini_sentry, relay):
    ingress = relay(mini_sentry, options={"normalization": {"level": "full"}})

    def check_project(project_id, *, rules, cases: tuple[UserCase, ...]):
        project = mini_sentry.add_basic_project_config(project_id)
        # Replace the fixture's blanket email substitution so each project controls redaction.
        project["config"]["piiConfig"]["applications"] = rules

        for case in cases:
            tx = transaction(IP, {})
            tx["user"].update(case.supplied)
            ingress.send_event(project_id, tx)
            event = mini_sentry.get_captured_envelope().get_transaction_event()
            user = event.get("user") or {}
            for key in ("id", "username", "email"):
                assert user.get(key) == case.expected_user.get(key), (case.id, key)
            tags = event["spans"][0].get("sentry_tags") or {}
            assert tags.get("user") == case.expected_tag, case.id

    check_project(
        42,
        rules={
            "$user.ip_address": ["@ip"],
            "$user.email": ["@email"],
            "$user.username": ["@anything:mask"],
        },
        cases=(
            UserCase(
                id="replaced-ip",
                supplied={},
                expected_user={},
                expected_tag=None,
            ),  # The fixed [ip] replacement must never become a fallback ID.
            UserCase(
                id="masked-username",
                supplied={"username": "alice"},
                expected_user={"username": "*****"},
                expected_tag=None,
            ),  # Keep the mask on the event but omit it from the span.
            UserCase(
                id="replaced-email",
                supplied={"email": "alice@example.org"},
                expected_user={"email": "[email]"},
                expected_tag=None,
            ),  # A shared placeholder would collapse distinct users into one.
            UserCase(
                id="id-with-replaced-email",
                supplied={"email": "alice@example.org", "id": "alice"},
                expected_user={"email": "[email]", "id": "alice"},
                expected_tag="id:alice",
            ),  # Replacing the email leaves the SDK ID usable.
        ),
    )
    check_project(
        43,
        rules={
            **HASH_USER_IP,
            "$user.id": ["@anything:mask"],
            "$user.email": ["@anything:mask"],
        },
        cases=(
            UserCase(
                id="relay-hashed-ip",
                supplied={},
                expected_user={"id": IP_HASH},
                expected_tag=f"id:{IP_HASH}",
            ),  # Relay marks the hash as pseudonymized, so it remains usable.
            UserCase(
                id="sdk-id-matching-hash",
                supplied={"id": IP_HASH},
                expected_user={"id": "*" * len(IP_HASH)},
                expected_tag=None,
            ),  # The same text from the SDK has no such metadata and gets masked.
            UserCase(
                id="masked-id-with-username",
                supplied={"id": "123", "username": "alice"},
                expected_user={"id": "***", "username": "alice"},
                expected_tag="username:alice",
            ),  # Skip the masked ID and fall back to the clean username.
            UserCase(
                id="masked-email",
                supplied={"email": "alice@example.org"},
                expected_user={"email": "*" * len("alice@example.org")},
                expected_tag=None,
            ),  # A masked email blocks IP backfill but cannot supply a span tag.
        ),
    )


def test_client_ip_backfill_and_span_tags(mini_sentry, relay):
    project = mini_sentry.add_basic_project_config(42)
    config = project["config"]
    config.setdefault("features", []).append(ASN_FEATURE)
    config["piiConfig"]["applications"].update(
        {
            "$request.env.REMOTE_ADDR": ["@anything:remove"],
            "$user.ip_address": ["@ip:hash"],
        }
    )
    options = {**DB, "normalization": {"level": "full"}}
    upstream = relay(mini_sentry, options=options)
    ingress = relay(upstream, options=options)

    def check(envelope, expected_id, expected_tag):
        event = next(
            item.payload.json for item in envelope.items if item.type == "transaction"
        )
        assert (event.get("request", {}).get("env") or {}).get("REMOTE_ADDR") is None
        user = event.get("user") or {}
        assert user.get("ip_address") is None
        assert user.get("id") == expected_id
        assert event["contexts"]["trace"]["data"][NUMBER] == 15169
        tags = event["spans"][0].get("sentry_tags") or {}
        assert tags.get("user.ip") is None
        assert tags.get("user") == expected_tag

    for address, expected_id, expected_tag in (
        ("{{auto}}", None, None),  # Scrubbing REMOTE_ADDR removes the marker's source.
        (IP, IP_HASH, f"id:{IP_HASH}"),  # The explicit user IP supplies the hash.
    ):
        tx = transaction(address, {})
        tx["request"] = {"env": {"REMOTE_ADDR": IP}}
        tx["spans"][0]["data"] = {}
        ingress.send_event(42, tx)
        check(mini_sentry.get_captured_envelope(), expected_id, expected_tag)


def test_remote_addr_identity_and_lookup(mini_sentry, relay):
    # Both fixture databases cover this address. Use a different transport IP so
    # a lookup against the envelope cannot accidentally satisfy the assertions.
    ip = "89.160.20.112"
    project = mini_sentry.add_basic_project_config(42)
    config = project["config"]
    config.setdefault("features", []).append(ASN_FEATURE)
    config["piiConfig"]["applications"] = {
        "$request.env.REMOTE_ADDR": ["@anything:remove"],
        "$user.ip_address": ["@ip:hash"],
    }
    config.setdefault("datascrubbingSettings", {})["scrubData"] = False
    options = {
        "normalization": {"level": "full"},
        "geoip": {**DB["geoip"], **CITY_DB},
    }
    upstream = relay(mini_sentry, options=options)
    ingress = relay(upstream, options=options)
    hashed = hmac.digest(b"", ip.encode(), "sha1").hex().upper()

    def check(event, expected_city, expected_identity):
        user = event["user"]
        assert user["geo"]["city"] == expected_city
        assert dict(event["tags"])[NUMBER] == "29518"
        assert (event["request"].get("env") or {}).get("REMOTE_ADDR") is None
        assert user.get("ip_address") != ip
        assert {k: user.get(k) for k in expected_identity} == expected_identity

    for fields, expected_city, expected_identity in [
        ({}, "Linköping", {"id": None}),  # A City hit creates the missing user.
        (
            {"user": {}},
            "Linköping",
            {"id": None},
        ),  # An existing empty user receives the city.
        (
            {"user": {"geo": {"city": "SDK city"}}},
            "SDK city",
            {"id": None},
        ),  # Preserve the SDK city while deriving ASN from REMOTE_ADDR.
        (
            {"user": {"ip_address": ip}},
            "Linköping",
            {"id": hashed},
        ),  # The explicit IP supplies the hash.
        (
            {"user": {"ip_address": ip, "id": "sdk-id"}},
            "Linköping",
            {"id": "sdk-id"},
        ),  # SDK ID wins.
        (
            {"user": {"ip_address": ip, "email": "client@example.org"}},
            "Linköping",
            {"id": None, "email": "client@example.org"},
        ),  # Email takes priority.
        (
            {"user": {"ip_address": ip, "username": "sdk-user"}},
            "Linköping",
            {"id": None, "username": "sdk-user"},
        ),  # Username takes priority.
    ]:
        event = {"request": {"env": {"REMOTE_ADDR": ip}}, **fields}
        ingress.send_event(42, event, headers={"X-Forwarded-For": IP})
        check(
            mini_sentry.get_captured_envelope().get_event(),
            expected_city,
            expected_identity,
        )
