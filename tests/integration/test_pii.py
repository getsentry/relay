import hmac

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
    ingress = relay(mini_sentry)
    ip = "1.0.0.1"

    def send(project_id, address, **identity):
        ingress.send_event(project_id, {"user": {"ip_address": address, **identity}})
        return mini_sentry.get_captured_envelope().get_event().get("user") or {}

    # Replacing or masking an IP must never identify the user.
    for project_id, rule, scrub_ip in (
        (42, "@ip", True),
        (43, "@ip", False),
        (44, "@ip:mask", True),
        (45, "@ip:mask", False),
    ):
        config = mini_sentry.add_basic_project_config(project_id)["config"]
        config["piiConfig"]["applications"]["$user.ip_address"] = [rule]
        config.setdefault("datascrubbingSettings", {})["scrubIpAddresses"] = scrub_ip
        user = send(project_id, "{{auto}}")
        assert user.get("ip_address") is None, (rule, scrub_ip)
        assert user.get("id") is None, (rule, scrub_ip)

    # Legacy rules can replace the last usable identifier after the IP was hashed.
    config = mini_sentry.add_basic_project_config(46)["config"]
    config["piiConfig"]["applications"] = {
        "$user.ip_address": ["@ip:hash"],
        "$user.email": ["@anything:hash"],
    }
    config.setdefault("datascrubbingSettings", {}).update(
        {
            "scrubData": True,
            "scrubDefaults": False,
            "scrubIpAddresses": True,
            "sensitiveFields": ["username"],
        }
    )
    # Both immediate and deferred promotion must survive legacy IP removal.
    expected_id = hmac.digest(b"", ip.encode(), "sha1").hex().upper()
    assert send(46, ip)["id"] == expected_id
    user = send(46, ip, username="original")
    assert user["username"] == "[Filtered]"
    assert user.get("ip_address") is None
    assert user["id"] == expected_id

    # A hashed email still identifies the user and takes priority over the IP.
    email = "alice@example.org"
    user = send(46, ip, username="original", email=email)
    assert user["email"] == hmac.digest(b"", email.encode(), "sha1").hex().upper()
    assert user.get("id") is None

    # Removing user.id must suppress both a fallback hash and an SDK ID.
    config = mini_sentry.add_basic_project_config(47)["config"]
    config["piiConfig"]["applications"].update(
        {"$user.ip_address": ["@ip:hash"], "$user.id": ["@anything:remove"]}
    )
    for identity in ({}, {"id": ""}, {"id": "sdk-id"}):
        user = send(47, ip, **identity)
        assert user.get("id") is None, identity
        assert user.get("ip_address") != ip, identity

    # Empty strings disappear on the wire and must behave like absent identifiers.
    config = mini_sentry.add_basic_project_config(48)["config"]
    config["piiConfig"]["applications"] = {"$user.ip_address": ["@ip:hash"]}
    for field in ("email", "username", "id"):
        user = send(48, ip, **{field: ""})
        assert user.get("id") == expected_id, field
        assert user.get("ip_address") is None, field
