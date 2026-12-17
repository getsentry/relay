import hmac
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sentry_sdk.envelope import Envelope

from .test_spansv2 import envelope_with_spans
from .test_store import make_error

CITY_DB = {
    "city_path": str(
        Path(__file__).resolve().parents[1] / "fixtures/GeoIP2-Enterprise-Test.mmdb"
    )
}
IP = "1.0.0.1"
HASH_USER_IP = {"$user.ip_address": ["@ip:hash"]}
HASH_AND_REMOVE_REMOTE = {
    **HASH_USER_IP,
    "$request.env.REMOTE_ADDR": ["@anything:remove"],
}


def address_fields(client, user):
    return {
        k: v for k, v in (("client.address", client), ("user.ip_address", user)) if v
    }


def standalone_span(project, ip, *, user_ip=None, infer_ip=None):
    trace_id = uuid4().hex
    now = datetime.now(UTC).timestamp()
    attrs = {
        key: {"type": "string", "value": value}
        for key, value in address_fields(ip, user_ip).items()
    }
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


def test_client_ip_precedence_and_scrubbing(
    mini_sentry,
    relay,
    relay_credentials,
    relay_with_processing,
    events_consumer,
    spans_consumer,
):
    project = mini_sentry.add_full_project_config(42)
    options = {"geoip": CITY_DB}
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

    def check_event_ip_precedence(ingress):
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

        # A server SDK's user or request address can differ from the SDK's transport.
        request = {"env": {"REMOTE_ADDR": server_ip}}
        for fields, ip, city in [
            ({"request": request}, server_ip, "Milton"),  # Prefer REMOTE_ADDR.
            (
                {"request": request, "user": {"ip_address": client_ip}},
                client_ip,
                "Linköping",
            ),  # The user IP wins over both.
        ]:
            ingress.send_event(
                42,
                make_error({"platform": "python", **fields}),
                headers={"X-Forwarded-For": IP},
            )
            event, _ = events.get_event()
            assert event["user"]["ip_address"] == ip
            assert event["user"]["geo"]["city"] == city

    def check_span_ip_precedence(ingress):
        for client_address, user_ip, infer_ip, expected_address, expected_city in [
            (None, None, "auto", client_ip, "Linköping"),  # Use forwarded IP.
            (None, None, "never", None, None),  # Skip inference.
            (None, server_ip, "never", None, "Milton"),  # Lookup only.
            (server_ip, None, "auto", server_ip, "Milton"),  # Ignore XFF.
            (server_ip, client_ip, "never", server_ip, "Milton"),  # Ignore user IP.
        ]:
            envelope = standalone_span(
                project, client_address, user_ip=user_ip, infer_ip=infer_ip
            )
            ingress.send_envelope(42, envelope, headers=headers)
            attrs = spans.get_span()["attributes"]
            assert attrs.get("client.address", {}).get("value") == expected_address
            assert attrs.get("user.geo.city", {}).get("value") == expected_city

    def check_span_geo_skips_scrubbed_client_address():
        scrubbed = mini_sentry.add_full_project_config(43)
        pii = scrubbed["config"]["piiConfig"]
        pii["rules"]["replace-ip"] = {
            "type": "pattern",
            "pattern": r"^192\.0\.2\.1$",
            "redaction": {"method": "replace", "text": server_ip},
        }
        pii["applications"]["$span.attributes.'client.address'.value"] = ["replace-ip"]

        # Only the replacement and the user IP match the City database. The processor
        # must respect the PoP's substitution remark and skip both lookups.
        envelope = standalone_span(
            scrubbed, "192.0.2.1", user_ip=client_ip, infer_ip="never"
        )
        pop.send_envelope(43, envelope, headers=headers)
        attrs = spans.get_span()["attributes"]
        assert attrs["client.address"]["value"] == server_ip
        assert "user.geo.city" not in attrs

    for ingress in (
        processor,  # Ingest directly.
        pop,  # Normalize at the PoP before forwarding.
    ):
        check_event_ip_precedence(ingress)
        check_span_ip_precedence(ingress)
    check_span_geo_skips_scrubbed_client_address()


def test_fully_normalized_event_skips_ip_enrichment(
    mini_sentry, relay_credentials, relay_with_processing, events_consumer
):
    project = mini_sentry.add_full_project_config(42)["config"]
    project["piiConfig"]["applications"].update(HASH_AND_REMOVE_REMOTE)
    credentials = relay_credentials()
    processor = relay_with_processing(
        options={"geoip": CITY_DB}, static_credentials=credentials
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


def test_client_ip_through_full_normalizing_pop(
    mini_sentry,
    relay,
    relay_credentials,
    relay_with_processing,
    events_consumer,
):
    @dataclass(frozen=True, kw_only=True)
    class PopCase:
        id: str
        platform: str
        expected_ip: str | None
        sdk_settings: dict[str, str] = field(default_factory=dict)
        scrub_ip: bool = False

    credentials = relay_credentials()
    events = events_consumer()
    processor = relay_with_processing(static_credentials=credentials)
    pop = relay(
        processor,
        credentials=credentials,
        options={
            "geoip": CITY_DB,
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
        ),  # A server SDK's connection IP can supply lookups without being stored.
        PopCase(
            id="browser-default",
            platform="javascript",
            expected_ip=ip,
        ),  # Browser SDKs infer the user IP by default.
        PopCase(
            id="opt-in",
            platform="python",
            sdk_settings={"infer_ip": "auto"},
            expected_ip=ip,
        ),  # Explicit opt-in enables backfill for a server SDK.
        PopCase(
            id="opt-out",
            platform="python",
            sdk_settings={"infer_ip": "never"},
            expected_ip=None,
        ),  # Opting out of backfill still permits City lookup.
        PopCase(
            id="scrub-ip",
            platform="python",
            scrub_ip=True,
            expected_ip=None,
        ),  # Disabling IP storage keeps the City result.
    )
    for project_id, case in enumerate(cases, start=42):
        project = mini_sentry.add_full_project_config(project_id)["config"]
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

    # Once the PoP removes an explicit user IP the processor must not substitute XFF.
    project = mini_sentry.add_full_project_config(99)["config"]
    project["piiConfig"]["applications"]["$user.ip_address"] = ["@anything:remove"]
    pop.send_event(
        99,
        make_error(
            {"sdk": {"settings": {"infer_ip": "auto"}}, "user": {"ip_address": ip}}
        ),
        headers={"X-Forwarded-For": "216.160.83.56"},
    )
    event, _ = events.get_event()
    user = event.get("user") or {}
    assert user.get("ip_address") is None
    assert (user.get("geo") or {}).get("city") == "Linköping"
