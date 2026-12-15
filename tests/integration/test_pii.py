import hmac
from dataclasses import dataclass, field

import pytest


def test_scrub_span_sentry_tags_advanced_rules(mini_sentry, relay):
    project_id = 42
    relay = relay(
        mini_sentry,
        options={"geoip": {"path": "tests/fixtures/GeoIP2-Enterprise-Test.mmdb"}},
    )
    config = mini_sentry.add_basic_project_config(project_id)
    config["config"]["piiConfig"]["applications"][
        "$span.sentry_tags.'user.geo.country_code'"
    ] = ["@anything:mask"]
    config["config"]["piiConfig"]["applications"][
        "$span.sentry_tags.'user.geo.subregion'"
    ] = ["@anything:mask"]

    relay.send_event(
        project_id,
        {
            "user": {"ip_address": "2.125.160.216"},
            "spans": [
                {
                    "timestamp": 1746007551,
                    "start_timestamp": 1746007545,
                    "span_id": "aaaaaaaa00000000",
                    "trace_id": "aaaaaaaaaaaaaaaaaaaa000000000000",
                    "sentry_tags": {
                        "user.geo.country_code": "AT",
                        "user.geo.subregion": "12",
                    },
                }
            ],
        },
    )

    event = mini_sentry.get_captured_envelope().get_event()
    assert event["spans"][0]["sentry_tags"]["user.geo.country_code"] == "**"
    assert event["spans"][0]["sentry_tags"]["user.geo.subregion"] == "***"


@pytest.mark.parametrize(
    "field,pii",
    [
        # SpanData field, pii: true in conventions
        ("url.full", "true"),
        # SpanData field, pii: maybe in conventions
        ("gen_ai.input.messages", "maybe"),
        # SpanData field, pii: false in conventions
        ("sentry.release", "false"),
        # SpanData field, missing in conventions, explicitly set on SpanData
        ("profile_id", "false"),
        # Not a SpanData field, pii: true in conventions
        ("ai.warnings", "true"),
        # Not a SpanData field, pii: maybe in conventions
        ("process.runtime.name", "maybe"),
        # Not a SpanData field, pii: false in conventions
        ("sentry.cancellation_reason", "false"),
        # Not a SpanData field and not defined in conventions
        ("madeup.field", "true"),
    ],
)
def test_spandata_conventions(mini_sentry, relay, field, pii):
    project_id = 42
    relay = relay(
        mini_sentry,
    )
    config = mini_sentry.add_basic_project_config(project_id)
    config["config"].setdefault(
        "datascrubbingSettings",
        {
            "scrubData": True,
            "scrubDefaults": True,
        },
    )

    config["config"]["piiConfig"] = {
        "rules": {
            "custom_secret": {
                "type": "pattern",
                "pattern": ".*",
                "redaction": {"method": "replace", "text": "[REDACTED]"},
            },
        },
        "applications": {
            "$string": ["@anything:mask"],
            f"'{field}'": ["custom_secret"],
        },
    }

    relay.send_event(
        project_id,
        {
            "spans": [
                {
                    "timestamp": 1778131375.142457,
                    "start_timestamp": 1778131374.296492,
                    "exclusive_time": 845.965,
                    "data": {field: "secret value"},
                }
            ],
        },
    )

    event = mini_sentry.get_captured_envelope().get_event()

    value = event["spans"][0]["data"][field]

    # pii: true fields should get masked
    if pii == "true":
        assert value == "************"
    # pii: maybe fields should get redacted
    elif pii == "maybe":
        assert value == "[REDACTED]"
    # pii: false fields should be left alone
    else:
        assert value == "secret value"


@pytest.mark.parametrize(
    ["input_message", "expected_output"],
    [
        pytest.param(
            "User john.doe@company.com failed authentication",
            "User [email] failed authentication",
            id="email_scrubbing",
        ),
        pytest.param(
            "Payment failed for card 4111-1111-1111-1111",
            "Payment failed for card [creditcard]",
            id="credit_card_scrubbing",
        ),
        pytest.param(
            "User alice@test.com with used card 4111-1111-1111-1111",
            "User [email] with used card [creditcard]",
            id="mixed_pii_scrubbing",
        ),
        pytest.param(
            "Database connection failed to prod-db-01 at 10:30",
            "Database connection failed to prod-db-01 at 10:30",
            id="no_pii",
        ),
    ],
)
def test_logentry_formatted_smart_scrubbing(
    mini_sentry, relay, input_message, expected_output
):
    """Test various smart scrubbing scenarios in logentry.formatted"""
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_basic_project_config(project_id)

    relay.send_event(
        project_id,
        {
            "logentry": {"formatted": input_message},
            "timestamp": "2024-01-01T00:00:00Z",
        },
    )

    event = mini_sentry.get_captured_envelope().get_event()
    assert event["logentry"]["formatted"] == expected_output


def test_logentry_formatted_user_rules(mini_sentry, relay):
    """Test that user-configured PII rules apply to logentry.formatted"""
    project_id = 42
    relay = relay(mini_sentry)
    config = mini_sentry.add_basic_project_config(project_id)
    config["config"]["piiConfig"] = {
        "rules": {
            "custom_secret": {
                "type": "pattern",
                "pattern": r"SECRET_\w+",
                "redaction": {"method": "replace", "text": "[secret]"},
            }
        },
        "applications": {"$logentry.formatted": ["custom_secret"]},
    }

    relay.send_event(
        project_id,
        {
            "logentry": {"formatted": "Auth failed with SECRET_KEY_12345"},
            "timestamp": "2024-01-01T00:00:00Z",
        },
    )

    event = mini_sentry.get_captured_envelope().get_event()
    assert event["logentry"]["formatted"] == "Auth failed with [secret]"


def test_logentry_formatted_data_scrubbing_settings(
    mini_sentry,
    relay,
    non_destructive,
):
    """Test logentry.formatted scrubbing with various data scrubbing settings"""
    project_id = 42
    relay = relay(mini_sentry)
    config = mini_sentry.add_basic_project_config(project_id)
    non_destructive.install(config)

    relay.send_event(
        project_id,
        {
            "logentry": {"formatted": non_destructive.input_message},
            "timestamp": "2024-01-01T00:00:00Z",
        },
    )

    event = mini_sentry.get_captured_envelope().get_event()
    formatted_value = event["logentry"]["formatted"]
    assert formatted_value == non_destructive.expected_output

    if non_destructive.additional_checks:
        assert non_destructive.additional_checks(formatted_value)


@pytest.mark.parametrize(
    "fields, expected_ip",
    [
        pytest.param({}, None, id="inferred"),  # Removing REMOTE_ADDR blocks backfill.
        pytest.param(
            {"user": {"ip_address": "2001:db8::2"}}, "2001:db8::2", id="explicit"
        ),  # Keep the SDK's IP.
    ],
)
def test_scrub_remote_addr_user_ip(mini_sentry, relay, fields, expected_ip):
    project = mini_sentry.add_basic_project_config(42)
    project["config"]["piiConfig"]["applications"]["$request.env.REMOTE_ADDR"] = [
        "@anything:remove"
    ]
    forwarder = relay(mini_sentry, options={"normalization": {"level": "full"}})
    event = {"request": {"env": {"REMOTE_ADDR": "2001:db8::1"}}, **fields}

    forwarder.send_event(42, event)
    forwarded = mini_sentry.get_captured_envelope().get_event()
    assert (forwarded.get("request", {}).get("env") or {}).get("REMOTE_ADDR") is None
    assert (forwarded.get("user") or {}).get("ip_address") == expected_ip


def test_user_id_from_scrubbed_ip_address(mini_sentry, relay):
    @dataclass(kw_only=True)
    class Case:
        user: dict[str, str]
        expected: dict[str, str]
        rules: dict[str, list[str]]
        legacy: dict = field(default_factory=dict)

    def hashed(value):
        return hmac.digest(b"", value.encode(), "sha1").hex().upper()

    ip = "1.0.0.1"
    email = "alice@example.org"
    hash_ip = {"$user.ip_address": ["@ip:hash"]}
    hash_both = {**hash_ip, "$user.email": ["@anything:hash"]}
    remove_id = {**hash_ip, "$user.id": ["@anything:remove"]}
    scrub_username = {
        "scrubData": True,
        "scrubDefaults": False,
        "scrubIpAddresses": True,
        "sensitiveFields": ["username"],
    }

    cases = [
        # Neither a replacement nor a mask identifies the user.
        Case(
            user={"ip_address": "{{auto}}"},
            expected={},
            rules={"$user.ip_address": [rule]},
            legacy={"scrubIpAddresses": scrub_ip},
        )
        for rule in ("@ip", "@ip:mask")
        for scrub_ip in (True, False)
    ]
    cases += [
        # The hash survives legacy IP removal, even if the username is scrubbed last.
        Case(
            user={"ip_address": ip},
            expected={"id": hashed(ip)},
            rules=hash_both,
            legacy=scrub_username,
        ),
        Case(
            user={"ip_address": ip, "username": "original"},
            expected={"id": hashed(ip), "username": "[Filtered]"},
            rules=hash_both,
            legacy=scrub_username,
        ),
        # A hashed email still takes precedence over the IP.
        Case(
            user={"ip_address": ip, "username": "original", "email": email},
            expected={"email": hashed(email), "username": "[Filtered]"},
            rules=hash_both,
            legacy=scrub_username,
        ),
        # Removing the ID applies to both fallback hashes and SDK IDs.
        Case(user={"ip_address": ip}, expected={}, rules=remove_id),
        Case(user={"ip_address": ip, "id": ""}, expected={}, rules=remove_id),
        Case(
            user={"ip_address": ip, "id": "sdk-id"},
            expected={"ip_address": hashed(ip)},
            rules=remove_id,
        ),
    ]
    cases += [
        # Empty identifiers behave like absent ones.
        Case(
            user={"ip_address": ip, key: ""}, expected={"id": hashed(ip)}, rules=hash_ip
        )
        for key in ("email", "username", "id")
    ]

    ingress = relay(mini_sentry)
    for project_id, case in enumerate(cases, start=42):
        config = mini_sentry.add_basic_project_config(project_id)["config"]
        config["piiConfig"]["applications"] = case.rules
        config["datascrubbingSettings"] = case.legacy

        ingress.send_event(project_id, {"user": case.user})
        user = mini_sentry.get_captured_envelope().get_event().get("user") or {}
        # Scrubbed fields can be absent or serialized as null.
        assert {k: v for k, v in user.items() if v is not None} == case.expected, case
