import json
from time import sleep

import pytest
from requests.exceptions import HTTPError
from sentry_relay.consts import DataCategory
from sentry_sdk.envelope import Envelope, Item, PayloadRef

from .asserts import time_within_delta
from .consts import Outcome

CSP_IGNORED_FIELDS = (
    "event_id",
    "timestamp",
    "received",
    "ingest_path",
)


def get_security_report(envelope):
    if envelope is not None:
        for item in envelope.items:
            if item.headers.get("type") == "security":
                return json.loads(item.get_bytes())


def id_fun1(origins):
    allowed, should_be_allowed = origins
    should_it = "" if should_be_allowed else "not"
    return f"{str(allowed)} should {should_it} be allowed "


@pytest.mark.parametrize(
    "allowed_origins",
    [(["valid.com"], True), (["invalid.com"], False)],
    ids=id_fun1,
)
def test_uses_origins(mini_sentry, relay, json_fixture_provider, allowed_origins):
    allowed_domains, should_be_allowed = allowed_origins
    fixture_provider = json_fixture_provider(__file__)
    proj_id = 42
    relay = relay(mini_sentry)
    report = fixture_provider.load("csp", ".input")
    mini_sentry.add_full_project_config(proj_id)

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/json; charset=utf-8",
        payload=report,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
        origin="http://valid.com",
    )

    if should_be_allowed:
        assert mini_sentry.get_captured_envelope() is not None
    assert mini_sentry.captured_envelopes.empty()


@pytest.mark.parametrize(
    "test_case",
    [
        ("csp", CSP_IGNORED_FIELDS),
    ],
    ids=("csp",),
)
def test_security_report_with_processing(
    mini_sentry,
    relay_with_processing,
    events_consumer,
    test_case,
    json_fixture_provider,
):
    # UA parsing introduces higher latency in debug mode
    events_consumer = events_consumer(timeout=10)

    fixture_provider = json_fixture_provider(__file__)
    test_name, ignored_properties = test_case
    proj_id = 42
    relay = relay_with_processing()
    report = fixture_provider.load(test_name, ".input")
    mini_sentry.add_full_project_config(proj_id)

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/json; charset=utf-8",
        payload=report,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )

    event, _ = events_consumer.get_event()
    for x in ignored_properties:
        event.pop(x, None)

    ext = ".normalized.output"
    expected_evt = fixture_provider.load(test_name, ext)

    event.pop("_metrics", None)
    event.get("contexts", {}).pop("trace", None)
    assert event == expected_evt


def test_csp_violation_reports_with_processing(
    mini_sentry,
    relay_with_processing,
    events_consumer,
):
    # UA parsing introduces higher latency in debug mode
    events_consumer = events_consumer(timeout=10)

    proj_id = 42
    relay = relay_with_processing()
    mini_sentry.add_full_project_config(proj_id)

    reports = [
        {
            "age": 10,
            "body": {
                "blockedURL": "https://example.net/assets/media/7_del.png",
                "disposition": "enforce",
                "documentURL": "https://example.net/assets/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "effectiveDirective": "img-src",
                "lineNumber": 9,
                "originalPolicy": "default-src 'none'; report-to endpoint-csp;",
                "referrer": "https://example.net/test229/",
                "sourceFile": "https://example.net/assets/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "statusCode": 0,
            },
            "type": "csp-violation",
            "url": "https://example.com/assets/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
            "user_agent": "Mozilla/5.0 (Windows NT 6.1; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36",
        },
        {
            "age": 0,
            "body": {
                "blockedURL": "https://example.com/tst/media/7_del.png",
                "disposition": "report",
                "documentURL": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "effectiveDirective": "img-src",
                "lineNumber": 9,
                "originalPolicy": "default-src 'none'; report-to endpoint-csp;",
                "referrer": "https://example.com/test229/",
                "sourceFile": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "statusCode": 0,
            },
            "type": "csp-violation",
            "url": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
            "user_agent": "Mozilla/5.0 (Windows NT 6.1; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36",
        },
    ]

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/reports+json; charset=utf-8",
        payload=reports,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )

    events = []
    event, _ = events_consumer.get_event()
    events.append(event)
    event, _ = events_consumer.get_event()
    events.append(event)

    events_consumer.assert_empty()
    assert len(events), 2
    assert any(d for d in events if d["csp"]["disposition"] == "enforce")
    assert any(d for d in events if d["csp"]["disposition"] == "report")


def test_deprication_reports_with_processing(
    mini_sentry,
    relay_with_processing,
    events_consumer,
):
    # UA parsing introduces higher latency in debug mode
    events_consumer = events_consumer(timeout=10)

    proj_id = 42
    relay = relay_with_processing()
    mini_sentry.add_full_project_config(proj_id)

    reports = [
        {
            "age": 0,
            "body": {
                "blockedURL": "https://example.com/tst/media/7_del.png",
                "disposition": "report",
                "documentURL": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "effectiveDirective": "img-src",
                "lineNumber": 9,
                "originalPolicy": "default-src 'none'; report-to endpoint-csp;",
                "referrer": "https://example.com/test229/",
                "sourceFile": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
                "statusCode": 0,
            },
            "type": "csp-violation",
            "url": "https://example.com/tst/test_frame.php?ID=229&hash=da964209653e467d337313e51876e27d",
            "user_agent": "Mozilla/5.0 (Windows NT 6.1; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36",
        },
        {
            "type": "deprecation",
            "age": 10,
            "url": "https://example.com/",
            "user_agent": "BarBrowser/98.0 (Mozilla/5.0 compatiblish)",
            "body": {
                "id": "websql",
                "anticipatedRemoval": "1/1/2020",
                "message": "WebSQL is deprecated and will be removed in Chrome 97 around January 2020",
                "sourceFile": "https://example.com/index.js",
                "lineNumber": 1234,
                "columnNumber": 42,
            },
        },
    ]

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/reports+json; charset=utf-8",
        payload=reports,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )

    events = []
    event, _ = events_consumer.get_event()
    events.append(event)

    events_consumer.assert_empty()
    assert len(events), 1
    assert any(d for d in events if d["csp"]["disposition"] == "report")


@pytest.mark.parametrize(
    "test_case",
    [
        ("csp", CSP_IGNORED_FIELDS),
        ("csp_chrome", CSP_IGNORED_FIELDS),
        ("csp_chrome_blocked_asset", CSP_IGNORED_FIELDS),
        ("csp_firefox_blocked_asset", CSP_IGNORED_FIELDS),
    ],
    ids=(
        "csp",
        "csp_chrome",
        "csp_chrome_blocked_asset",
        "csp_firefox_blocked_asset",
    ),
)
def test_security_report(mini_sentry, relay, test_case, json_fixture_provider):
    fixture_provider = json_fixture_provider(__file__)
    test_name, ignored_properties = test_case
    proj_id = 42
    relay = relay(mini_sentry)
    report = fixture_provider.load(test_name, ".input")
    mini_sentry.add_full_project_config(proj_id)

    resp = relay.send_security_report(
        project_id=proj_id,
        content_type="application/json",
        payload=report,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )

    assert resp.status_code == 200

    envelope = mini_sentry.get_captured_envelope()
    event = get_security_report(envelope)
    for x in ignored_properties:
        event.pop(x, None)

    ext = ".no_processing.output"
    expected_evt = fixture_provider.load(test_name, ext)

    event.pop("received", None)
    event.pop("timestamp", None)
    event.get("contexts", {}).pop("trace", None)

    assert event == expected_evt


@pytest.mark.parametrize(
    "payload",
    [
        {
            "expect-ct-report": {
                "hostname": "www.example.com",
                "port": 443,
                "effective-expiration-date": "2014-05-01T12:40:50Z",
            }
        },
        {
            "expect-staple-report": {
                "hostname": "www.example.com",
                "port": 443,
                "response-status": "ERROR_RESPONSE",
                "cert-status": "REVOKED",
            }
        },
        {
            "hostname": "www.example.com",
            "port": 443,
            "known-pins": ['pin-sha256="d6qzRu9zOECb90Uez27xWltNsj0e1Md7GkYYkVoZWmM="'],
        },
    ],
    ids=("expect_ct", "expect_staple", "hpkp"),
)
def test_security_report_rejects_deprecated_types(mini_sentry, relay, payload):
    """
    Expect-CT, Expect-Staple and HPKP are no longer supported. Relay must reject such
    reports with an ``invalid`` outcome and forward nothing upstream.
    """
    proj_id = 42
    relay = relay(mini_sentry, {"outcomes": {"emit_outcomes": True}})
    mini_sentry.add_full_project_config(proj_id)

    resp = relay.send_security_report(
        project_id=proj_id,
        content_type="application/json",
        payload=payload,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )
    assert resp.status_code == 200

    assert mini_sentry.get_outcomes(n=1) == [
        {
            "category": DataCategory.SECURITY,
            "outcome": Outcome.INVALID,
            "reason": "security_report_type",
            "quantity": 1,
            "timestamp": time_within_delta(),
        }
    ]

    assert mini_sentry.captured_envelopes.empty()


def test_security_report_rejects_dedicated_content_types(mini_sentry, relay):
    """
    The dedicated ``application/expect-ct-report`` and ``application/expect-staple-report``
    content types are no longer accepted and are rejected at the endpoint.
    """
    proj_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(proj_id)

    for content_type in (
        "application/expect-ct-report",
        "application/expect-staple-report",
    ):
        with pytest.raises(HTTPError) as excinfo:
            relay.send_security_report(
                project_id=proj_id,
                content_type=content_type,
                payload={"expect-ct-report": {"hostname": "www.example.com"}},
                release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
                environment="production",
            )
        assert excinfo.value.response.status_code == 415

    assert mini_sentry.captured_envelopes.empty()


def test_security_report_forwards_classified_events(mini_sentry, relay):
    """A ``security`` item from an upstream Relay is forwarded as a security event."""
    proj_id = 42
    relay = relay(mini_sentry, {"outcomes": {"emit_outcomes": True}})
    mini_sentry.add_full_project_config(proj_id)

    envelope = Envelope(headers={"event_id": "cbf6960622e14a45abc1f03b2055b186"})
    envelope.add_item(
        Item(
            payload=PayloadRef(
                json={
                    "type": "csp",
                    "csp": {
                        "blocked_uri": "http://evilhackerscripts.com",
                        "document_uri": "https://example.com/foo/bar",
                        "effective_directive": "default-src",
                    },
                }
            ),
            type="security",
        )
    )
    relay.send_envelope(proj_id, envelope)

    envelope = mini_sentry.get_captured_envelope()
    assert [item.type for item in envelope.items] == ["security"]
    assert get_security_report(envelope)["csp"]["effective_directive"] == "default-src"

    assert mini_sentry.captured_outcomes.empty()


@pytest.mark.parametrize("event_type", ["hpkp", "expectct", "expectstaple"])
def test_security_report_rejects_deprecated_events(mini_sentry, relay, event_type):
    """Reports an older upstream Relay already classified are rejected, not turned into errors."""
    proj_id = 42
    relay = relay(mini_sentry, {"outcomes": {"emit_outcomes": True}})
    mini_sentry.add_full_project_config(proj_id)

    envelope = Envelope(headers={"event_id": "cbf6960622e14a45abc1f03b2055b186"})
    envelope.add_item(
        Item(
            payload=PayloadRef(
                json={
                    "type": event_type,
                    event_type: {"hostname": "www.example.com", "port": 443},
                }
            ),
            type="security",
        )
    )
    relay.send_envelope(proj_id, envelope)

    assert mini_sentry.get_outcomes(n=1) == [
        {
            "category": DataCategory.SECURITY,
            "outcome": Outcome.INVALID,
            "reason": "security_report_type",
            "quantity": 1,
            "timestamp": time_within_delta(),
        }
    ]

    assert mini_sentry.captured_envelopes.empty()


def split_header(header_val):
    return [x.strip() for x in header_val.split(",")]


def test_security_report_preflight(mini_sentry, relay):
    """
    Test that we respond correctly to a CORS preflight request
    """
    proj_id = 42
    relay = relay(mini_sentry)
    project_config = mini_sentry.add_full_project_config(proj_id)
    dsn = project_config["publicKeys"][0]
    url = f"/api/{proj_id}/security/?sentry_key={dsn}"
    headers = {
        "Host": "relay.example.org",
        "Pragma": "no-cache",
        "Cache-Control": "no-cache",
        "Origin": None,
        "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "content-type",
        "User-Agent": "Some Browser",
        "Accept-Encoding": "gzip, deflate, br",
        "Accept-Language": "en-GB,en;q=0.9,en-US;q=0.8",
        "X-Forwarded-Proto": "https",
        "X-Forwarded-For": "2a02:8388:8b86:a700:541e:f608:70f6:bcf2",
    }
    resp = relay.req_options(url, headers=headers)
    assert resp.status_code == 200
    headers = resp.headers

    assert set(split_header(headers["access-control-allow-methods"])) == {
        "POST",
        "HEAD",
        "PATCH",
    }
    assert set(split_header(headers["access-control-allow-headers"])) == {
        "x-forwarded-for",
        "content-type",
        "transfer-encoding",
        "referer",
        "authorization",
        "origin",
        "authentication",
        "content-encoding",
        "x-sentry-auth",
        "accept",
        "x-requested-with",
        "tus-resumable",
        "upload-length",
        "upload-defer-length",
        "upload-offset",
        "upload-metadata",
        "x-decoded-content-length",
    }


def test_security_report_expose_headers(mini_sentry, relay):
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(42)

    resp = relay.send_security_report(
        project_id=42,
        content_type="application/json; charset=utf-8",
        payload="",  # Invalid, but irrelevant for this test
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
        origin="http://valid.com",
    )

    assert set(split_header(resp.headers["access-control-expose-headers"])) == {
        "x-sentry-error",
        "x-sentry-rate-limits",
        "retry-after",
        "location",
        "tus-resumable",
        "tus-version",
        "tus-extension",
        "upload-length",
        "upload-defer-length",
        "upload-offset",
        "upload-chunk-granularity",
        "upload-min-chunk-size",
        "upload-max-chunk-size",
    }


def test_adds_origin_header(mini_sentry, relay, json_fixture_provider):
    fixture_provider = json_fixture_provider(__file__)
    proj_id = 42
    relay = relay(mini_sentry)
    report = fixture_provider.load("csp", ".input")
    mini_sentry.add_full_project_config(proj_id)

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/json; charset=utf-8",
        payload=report,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
        origin="http://valid.com",
    )

    envelope = mini_sentry.get_captured_envelope()
    event = get_security_report(envelope)

    assert ["Origin", "http://valid.com/"] in event["request"]["headers"]


def test_security_report_rate_limited(mini_sentry, relay, json_fixture_provider):
    proj_id = 42
    project_config = mini_sentry.add_full_project_config(proj_id)
    project_config["config"]["quotas"] = [
        {"categories": ["security"], "limit": 0, "reasonCode": "static_disabled_quota"}
    ]
    relay = relay(mini_sentry)
    report = json_fixture_provider(__file__).load("csp", ".input")

    relay.send_security_report(
        project_id=proj_id,
        content_type="application/json",
        payload=report,
        release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
        environment="production",
    )

    sleep(1)

    with pytest.raises(HTTPError) as exc_info:
        relay.send_security_report(
            project_id=proj_id,
            content_type="application/json",
            payload=report,
            release="01d5c3165d9fbc5c8bdcf9550a1d6793a80fc02b",
            environment="production",
        )

    assert exc_info.value.response.status_code == 429
