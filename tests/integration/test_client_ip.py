import hmac
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from .test_spansv2 import envelope_with_spans
from .test_store import make_transaction

CITY_DB = {
    "city_path": str(
        Path(__file__).resolve().parents[1] / "fixtures/GeoIP2-Enterprise-Test.mmdb"
    )
}
IP = "1.0.0.1"
IP_HASH = hmac.digest(b"", IP.encode(), "sha1").hex().upper()
HASH_USER_IP = {"$user.ip_address": ["@ip:hash"]}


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
    spans = spans_consumer()

    client_ip = "89.160.20.112"
    server_ip = "216.160.83.56"
    headers = {"X-Forwarded-For": f"{client_ip}, 192.0.2.20"}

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
        check_span_ip_precedence(ingress)
    check_span_geo_skips_scrubbed_client_address()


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
