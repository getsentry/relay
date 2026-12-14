from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from .test_spansv2 import envelope_with_spans

CITY_DB = {
    "city_path": str(
        Path(__file__).resolve().parents[1] / "fixtures/GeoIP2-Enterprise-Test.mmdb"
    )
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
            # Only opt-in lets an addressless span use the connection IP.
            (None, None, "auto", client_ip, "Linköping"),
            (None, None, "never", None, None),
            # A user IP supplies lookups without creating client.address.
            (None, server_ip, "never", None, "Milton"),
            # An explicit client.address wins over the connection and the user IP.
            (server_ip, None, "auto", server_ip, "Milton"),
            (server_ip, client_ip, "never", server_ip, "Milton"),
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

    for ingress in (processor, pop):
        check_span_ip_precedence(ingress)
    check_span_geo_skips_scrubbed_client_address()
