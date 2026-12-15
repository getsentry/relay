import hmac
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sentry_sdk.envelope import Envelope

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
STANDALONE_SPAN_ID = "eeeeeeeeeeeeeeee"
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
            "span_id": STANDALONE_SPAN_ID,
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
        assert dict(event["tags"])[NUMBER] == "29518"

        # A server SDK's user or request address can differ from the SDK's transport.
        request = {"env": {"REMOTE_ADDR": server_ip}}
        for fields, ip, city, asn in [
            ({"request": request}, server_ip, "Milton", "209"),  # Prefer REMOTE_ADDR.
            (
                {"request": request, "user": {"ip_address": client_ip}},
                client_ip,
                "Linköping",
                "29518",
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
            assert dict(event["tags"])[NUMBER] == asn

    @dataclass(frozen=True, kw_only=True)
    class SpanCase:
        id: str
        client_address: str | None
        user_ip: str | None
        infer_ip: str
        expected_address: str | None
        expected_city: str | None
        expected_asn: int | None

    span_cases = (
        SpanCase(
            id="infer-from-forwarded-ip",
            client_address=None,
            user_ip=None,
            infer_ip="auto",
            expected_address=client_ip,
            expected_city="Linköping",
            expected_asn=29518,
        ),
        SpanCase(
            id="skip-inference",
            client_address=None,
            user_ip=None,
            infer_ip="never",
            expected_address=None,
            expected_city=None,
            expected_asn=None,
        ),
        SpanCase(
            id="look-up-user-ip-without-backfill",
            client_address=None,
            user_ip=server_ip,
            infer_ip="never",
            expected_address=None,
            expected_city="Milton",
            expected_asn=209,
        ),
        SpanCase(
            id="client-address-wins-over-forwarded-ip",
            client_address=server_ip,
            user_ip=None,
            infer_ip="auto",
            expected_address=server_ip,
            expected_city="Milton",
            expected_asn=209,
        ),
        SpanCase(
            id="client-address-wins-over-user-ip",
            client_address=server_ip,
            user_ip=client_ip,
            infer_ip="never",
            expected_address=server_ip,
            expected_city="Milton",
            expected_asn=209,
        ),
    )

    def check_span_ip_precedence(ingress):
        for case in span_cases:
            envelope = standalone_span(
                project,
                case.client_address,
                {},
                user_ip=case.user_ip,
                infer_ip=case.infer_ip,
            )
            ingress.send_envelope(42, envelope, headers=headers)
            attrs = spans.get_span()["attributes"]
            address = attrs.get("client.address", {}).get("value")
            assert address == case.expected_address, case.id
            assert attrs.get(NUMBER, {}).get("value") == case.expected_asn, case.id
            assert (
                attrs.get("user.geo.city", {}).get("value") == case.expected_city
            ), case.id

    def check_span_enrichment_skips_scrubbed_client_address():
        scrubbed = mini_sentry.add_full_project_config(43)
        scrubbed["config"]["features"] = [ASN_FEATURE]
        pii = scrubbed["config"]["piiConfig"]
        pii["rules"]["replace-ip"] = {
            "type": "pattern",
            "pattern": r"^192\.0\.2\.1$",
            "redaction": {"method": "replace", "text": server_ip},
        }
        pii["applications"]["$span.attributes.'client.address'.value"] = ["replace-ip"]

        # Only the replacement and the user IP match the City and ASN databases.
        # The processor must respect the PoP's substitution remark and skip both IPs.
        envelope = standalone_span(
            scrubbed, "192.0.2.1", {}, user_ip=client_ip, infer_ip="never"
        )
        pop.send_envelope(43, envelope, headers=headers)
        attrs = spans.get_span()["attributes"]
        assert attrs["client.address"]["value"] == server_ip
        assert "user.geo.city" not in attrs
        assert NUMBER not in attrs
        assert ORG not in attrs

    for ingress in (
        processor,  # Ingest directly.
        pop,  # Normalize at the PoP before forwarding.
    ):
        check_event_ip_precedence(ingress)
        check_span_ip_precedence(ingress)
    check_span_enrichment_skips_scrubbed_client_address()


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
        expected_asn: str | None
        sdk_settings: dict[str, str] = field(default_factory=dict)
        scrub_ip: bool = False
        features: tuple[str, ...] = (ASN_FEATURE,)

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


def test_client_ip_hash_survives_relay_hops(mini_sentry, relay):
    @dataclass(frozen=True, kw_only=True)
    class HashCase:
        id: str
        event: dict
        expected_id: str | None
        expected_remote: str | None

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

    # With IP storage disabled, only a hash of the entire connection IP may survive.
    ipv6 = "2001:db8:1234:abcd::1:1234"
    tx = transaction(None, {})
    tx["platform"] = "javascript"
    ingress.send_event(42, tx, headers={"X-Forwarded-For": ipv6})
    payload = mini_sentry.get_captured_envelope().get_transaction_event()
    expected = hmac.digest(b"", ipv6.encode(), "sha1").hex().upper()
    assert payload["user"]["id"] == expected
    assert payload["user"].get("ip_address") is None
    assert payload["spans"][0]["sentry_tags"]["user"] == f"id:{expected}"


def test_transaction_span_user_tags_after_scrubbing(mini_sentry, relay):
    @dataclass(frozen=True, kw_only=True)
    class UserCase:
        id: str
        supplied: dict[str, str]
        expected_user: dict[str, str]
        expected_tag: str | None
        expected_ip: str | None = None

    options = {"geoip": CITY_DB, "normalization": {"level": "full"}}
    upstream = relay(mini_sentry, options=options)

    def check_project(
        project_id, *, rules, cases: tuple[UserCase, ...], entry=upstream
    ):
        project = mini_sentry.add_basic_project_config(project_id)
        # Replace the fixture's blanket email substitution so each project controls redaction.
        project["config"]["piiConfig"]["applications"] = rules

        for case in cases:
            tx = transaction(IP, {})
            tx["user"].update(case.supplied)
            entry.send_event(project_id, tx)
            event = mini_sentry.get_captured_envelope().get_transaction_event()
            user = event.get("user") or {}
            tags = event["spans"][0].get("sentry_tags") or {}
            for key in ("id", "username", "email"):
                assert user.get(key) == case.expected_user.get(key), (case.id, key)
                assert tags.get(f"user.{key}") == case.expected_user.get(key), (
                    case.id,
                    key,
                )
            assert tags.get("user") == case.expected_tag, case.id
            assert tags.get("user.ip") == case.expected_ip, case.id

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
                id="trimmed-id",
                supplied={"id": "a" * 129},
                expected_user={"id": "a" * 125 + "..."},
                expected_tag="id:" + "a" * 125 + "...",
            ),  # Truncation leaves an identifier, unlike a PII replacement.
            UserCase(
                id="masked-username",
                supplied={"username": "alice"},
                expected_user={"username": "*****"},
                expected_tag=None,
            ),  # A masked username cannot supply the span's user identity.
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
            # The span rule must not hash an already scrubbed ID again.
            "$span.sentry_tags.'user.id'": ["@anything:hash"],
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
                id="empty-id-with-username",
                supplied={"id": "", "username": "alice"},
                expected_user={"username": "alice"},
                expected_tag="username:alice",
            ),
            UserCase(
                id="masked-id-with-username",
                supplied={"id": "123", "username": "alice"},
                expected_user={"id": "***", "username": "alice"},
                expected_tag="username:alice",
            ),  # Skip the masked ID and fall back to the clean username.
            UserCase(
                id="masked-email",
                supplied={"email": "alice@example.org"},
                expected_user={"email": "*" * len("alice@example.org"), "id": IP_HASH},
                expected_tag=f"id:{IP_HASH}",
            ),  # The mask cannot identify the user, so the IP hash supplies the ID.
        ),
    )
    check_project(
        44,
        rules={"$span.sentry_tags.user": ["@ip:replace"]},
        cases=(
            UserCase(
                id="redacted-span-user",
                supplied={},
                expected_user={},
                expected_tag=None,
                expected_ip=IP,
            ),  # Scrubbing the derived tag would otherwise leave "ip:[ip]".
        ),
    )

    ingress = relay(upstream, options=options)
    # The second Relay would discard a hash left in user.ip_address as an invalid IP.
    check_project(
        47,
        entry=ingress,
        rules={**HASH_USER_IP, "$user.email": ["@email"]},
        cases=(
            UserCase(
                id="empty-identifiers-two-hops",
                supplied={"id": "", "username": "", "email": ""},
                expected_user={"id": IP_HASH},
                expected_tag=f"id:{IP_HASH}",
            ),
            UserCase(
                id="replaced-email-two-hops",
                supplied={"email": "alice@example.org"},
                expected_user={"email": "[email]", "id": IP_HASH},
                expected_tag=f"id:{IP_HASH}",
            ),
            UserCase(
                id="username-with-replaced-email",
                supplied={"email": "alice@example.org", "username": "alice"},
                expected_user={"email": "[email]", "username": "alice"},
                expected_tag="username:alice",
            ),  # A usable username still takes precedence over the IP hash.
        ),
    )

    geo = {
        "city": "Linköping",
        "country_code": "SE",
        "region": "Sweden",
        "subdivision": "Östergötland County",
    }
    # The same rule on the user and child must hash each copied value only once.
    hash_rules = {
        f"$user.geo.{key} || $span.sentry_tags.'user.geo.{key}'": ["@anything:hash"]
        for key in geo
    }
    hashed_geo = {
        key: hmac.digest(b"", value.encode(), "sha1").hex().upper()
        for key, value in geo.items()
    }
    for project_id, rules, expected_geo in (
        (45, {}, geo),
        (46, {"$user.geo.city": ["@anything:remove"]}, {**geo, "city": None}),
        (48, hash_rules, hashed_geo),
    ):
        project = mini_sentry.add_basic_project_config(project_id)
        project["config"]["piiConfig"]["applications"] = rules
        # Send through one and two Relays with the same project rules.
        for entry in (upstream, ingress):
            entry.send_event(project_id, transaction("89.160.20.112", {}))
            event = mini_sentry.get_captured_envelope().get_transaction_event()
            tags = event["spans"][0]["sentry_tags"]
            for key, expected in expected_geo.items():
                assert event["user"]["geo"].get(key) == expected
                assert tags.get(f"user.geo.{key}") == expected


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
    @dataclass(frozen=True, kw_only=True)
    class IdentityCase:
        id: str
        supplied: dict
        expected_city: str
        expected_identity: dict[str, str]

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

    cases = (
        IdentityCase(
            id="city-creates-missing-user",
            supplied={},
            expected_city="Linköping",
            expected_identity={},
        ),
        IdentityCase(
            id="city-fills-empty-user",
            supplied={"user": {}},
            expected_city="Linköping",
            expected_identity={},
        ),
        IdentityCase(
            id="preserve-sdk-city-and-derive-asn-from-request",
            supplied={"user": {"geo": {"city": "SDK city"}}},
            expected_city="SDK city",
            expected_identity={},
        ),
        IdentityCase(
            id="explicit-user-ip-supplies-hash",
            supplied={"user": {"ip_address": ip}},
            expected_city="Linköping",
            expected_identity={"id": hashed},
        ),
        IdentityCase(
            id="sdk-id-wins-over-ip-hash",
            supplied={"user": {"ip_address": ip, "id": "sdk-id"}},
            expected_city="Linköping",
            expected_identity={"id": "sdk-id"},
        ),
        IdentityCase(
            id="email-wins-over-ip-hash",
            supplied={"user": {"ip_address": ip, "email": "client@example.org"}},
            expected_city="Linköping",
            expected_identity={"email": "client@example.org"},
        ),
        IdentityCase(
            id="username-wins-over-ip-hash",
            supplied={"user": {"ip_address": ip, "username": "sdk-user"}},
            expected_city="Linköping",
            expected_identity={"username": "sdk-user"},
        ),
    )
    for case in cases:
        event = {"request": {"env": {"REMOTE_ADDR": ip}}, **case.supplied}
        ingress.send_event(42, event, headers={"X-Forwarded-For": IP})
        payload = mini_sentry.get_captured_envelope().get_event()
        user = payload["user"]
        assert user["geo"]["city"] == case.expected_city, case.id
        assert dict(payload["tags"])[NUMBER] == "29518", case.id
        env = payload["request"].get("env") or {}
        assert env.get("REMOTE_ADDR") is None, case.id
        assert user.get("ip_address") is None, case.id
        for key in ("id", "email", "username"):
            assert user.get(key) == case.expected_identity.get(key), (case.id, key)
