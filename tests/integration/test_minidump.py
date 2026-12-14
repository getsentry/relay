import os

from flask import Response
import msgpack

import json
import queue
import pytest
from requests import HTTPError
from sentry_sdk.envelope import Envelope, Item, PayloadRef
from uuid import UUID, uuid4

from urllib3.filepost import encode_multipart_formdata

from sentry_relay.consts import DataCategory
from .consts import DUMMY_UPLOAD_FINAL_LOCATION
from .asserts import matches_any, time_within_delta
from .test_attachment_ref import upload_and_make_ref
from .consts import Outcome

MINIDUMP_ATTACHMENT_NAME = "upload_file_minidump"
EVENT_ATTACHMENT_NAME = "__sentry-event"
BREADCRUMB_ATTACHMENT_NAME1 = "__sentry-breadcrumb1"
BREADCRUMB_ATTACHMENT_NAME2 = "__sentry-breadcrumb2"


def assert_minidump(minidump_item, assert_payload=True):
    assert minidump_item

    attachment_type = minidump_item.headers.get("attachment_type")
    assert attachment_type == "event.minidump"

    minidump_payload = minidump_item.payload.get_bytes()
    assert minidump_payload

    if assert_payload:
        assert minidump_payload.decode("utf-8") == "MDMP content"


def assert_only_minidump(envelope, assert_payload=True):
    minidump_item = None
    for item in envelope.items:
        item_type = item.headers.get("type")
        if item_type == "attachment":
            attachment_type = item.headers.get("attachment_type")
            assert attachment_type == "event.minidump"
            minidump_item = item

    assert_minidump(minidump_item, assert_payload=assert_payload)


def test_minidump(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    response = relay.send_minidump(project_id=project_id, files=attachments)

    # response body must be text containing the hyphenated event id
    body = response.text.strip()
    event_id = UUID(body)
    assert str(event_id) == body

    envelope = mini_sentry.get_captured_envelope()
    assert envelope

    # the event id from the response should match the envelope
    assert UUID(envelope.headers.get("event_id")) == event_id
    assert_only_minidump(envelope)


def test_minidump_attachments(mini_sentry, relay):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    mini_sentry.global_config["options"]["relay.attachment-inline.limit"] = 1024 * 1024
    relay = relay(mini_sentry)

    event = {"event_id": "2dd132e467174db48dbaddabd3cbed57", "user": {"id": "123"}}
    breadcrumbs1 = {
        "timestamp": 1461185755,
        "message": "A",
    }
    breadcrumbs2 = {
        "timestamp": 1461185750,
        "message": "B",
    }

    sentry_event = msgpack.packb(event)
    sentry_breadcrumbs1 = msgpack.packb(breadcrumbs1)
    sentry_breadcrumbs2 = msgpack.packb(breadcrumbs2)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
        (EVENT_ATTACHMENT_NAME, EVENT_ATTACHMENT_NAME, sentry_event),
        (BREADCRUMB_ATTACHMENT_NAME1, BREADCRUMB_ATTACHMENT_NAME1, sentry_breadcrumbs1),
        (BREADCRUMB_ATTACHMENT_NAME2, BREADCRUMB_ATTACHMENT_NAME2, sentry_breadcrumbs2),
        ("attachment1", "attach1.txt", "attachment content"),
    ]

    relay.send_minidump(
        project_id=project_id,
        files=attachments,
        params=[("guid", "dd46bb04-bb27-448c-aad0-0deb0c134bdb")],
    )
    envelope = mini_sentry.get_captured_envelope()
    assert envelope

    assert all(item.headers.get("type") != "form_data" for item in envelope.items)

    # Check that the envelope assumes the given event id
    assert envelope.headers.get("event_id") == "2dd132e467174db48dbaddabd3cbed57"

    # Check that event payload is applied
    event_item = envelope.get_event()
    assert event_item["event_id"] == "2dd132e467174db48dbaddabd3cbed57"
    assert event_item["user"]["id"] == "123"

    # Breadcrumbs are truncated to the length of the longer attachment (1)
    assert event_item["breadcrumbs"]["values"][0]["message"] == "A"

    minidump_item = None
    attachment_item = None

    # Sentry attachments must be removed from the envelope
    for item in envelope.items:
        if item.headers.get("type") != "attachment":
            continue

        name = item.headers.get("filename")
        if name == "minidump.dmp":
            minidump_item = item
            assert item.headers.get("attachment_type") == "event.minidump"
        elif name == "attach1.txt":
            attachment_item = item
            assert item.headers.get("attachment_type") == "event.attachment"
        else:
            raise AssertionError("Unexpected attachment")

    assert_minidump(minidump_item)

    assert attachment_item
    attachment_payload = attachment_item.payload.get_bytes()
    assert attachment_payload
    assert attachment_payload.decode("utf-8") == "attachment content"


def test_minidump_multipart(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    params = [
        ("sentry[event_id]", "2dd132e467174db48dbaddabd3cbed57"),
        ("sentry[user][id]", "123"),
    ]

    relay.send_minidump(project_id=project_id, files=attachments, params=params)
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)

    # Check that the envelope assumes the given event id
    assert envelope.headers.get("event_id") == "2dd132e467174db48dbaddabd3cbed57"

    # Check that event payload is applied
    event_item = envelope.get_event()
    assert event_item["event_id"] == "2dd132e467174db48dbaddabd3cbed57"
    assert event_item["user"]["id"] == "123"


def test_minidump_sentry_json(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    event_json = '{"event_id":"2dd132e467174db48dbaddabd3cbed57","user":{"id":"123"}}'
    params = [
        ("sentry", event_json),
    ]

    relay.send_minidump(project_id=project_id, files=attachments, params=params)
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)

    # Check that the envelope assumes the given event id
    assert envelope.headers.get("event_id") == "2dd132e467174db48dbaddabd3cbed57"

    # Check that event payload is applied
    event_item = envelope.get_event()
    assert event_item["event_id"] == "2dd132e467174db48dbaddabd3cbed57"
    assert event_item["user"]["id"] == "123"


def test_minidump_sentry_namespace_json(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    event_json = '{"event_id":"2dd132e467174db48dbaddabd3cbed57"}'
    namespace_json = '{"user":{"id":"123"}}'
    params = [("sentry", event_json), ("sentry___global", namespace_json)]

    relay.send_minidump(project_id=project_id, files=attachments, params=params)
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)

    # Check that the envelope assumes the given event id
    assert envelope.headers.get("event_id") == "2dd132e467174db48dbaddabd3cbed57"

    # Check that event payload is applied
    event_item = envelope.get_event()
    assert event_item["event_id"] == "2dd132e467174db48dbaddabd3cbed57"
    assert event_item["user"]["id"] == "123"


def test_minidump_sentry_json_chunked(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    event_json = '{"event_id":"2dd132e467174db48dbaddabd3cbed57","user":{"id":"123"}}'
    params = [
        ("sentry__1", event_json[:30]),
        ("sentry__2", event_json[30:]),
    ]

    response = relay.send_minidump(
        project_id=project_id, files=attachments, params=params
    )
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)

    # With chunked JSON payloads, inferring event ids is not supported.
    # The event id is randomized by Relay and overwritten.
    event_id = UUID(response.text.strip()).hex
    assert event_id != "2dd132e467174db48dbaddabd3cbed57"
    assert envelope.headers.get("event_id") == event_id

    # Check that event payload is applied
    event_item = envelope.get_event()
    assert event_item["event_id"] == event_id
    assert event_item["user"]["id"] == "123"


def test_minidump_invalid_json(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    params = [
        ("sentry", "{{{{"),
    ]

    relay.send_minidump(project_id=project_id, files=attachments, params=params)
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)


def test_minidump_invalid_magic(mini_sentry, relay_with_processing, outcomes_consumer):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing()

    content = b"content without MDMP magic"
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", content)]
    with pytest.raises(HTTPError) as exc_info:
        relay.send_minidump(project_id=project_id, files=attachments)

    assert exc_info.value.response.status_code == 400
    outcomes = outcomes_consumer.get_outcomes()
    outcomes.sort(key=lambda outcome: outcome["category"])
    assert outcomes == [
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_minidump",
            "category": DataCategory.ERROR,
            "quantity": 1,
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_minidump",
            "category": DataCategory.ATTACHMENT,
            "quantity": len(content),
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_minidump",
            "category": DataCategory.ATTACHMENT_ITEM,
            "quantity": 1,
        },
    ]


def test_minidump_invalid_field(mini_sentry, relay_with_processing, outcomes_consumer):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing()

    content = b"MDMP content"
    attachments = [("unknown_field_name", "minidump.dmp", content)]
    with pytest.raises(HTTPError) as exc_info:
        relay.send_minidump(project_id=project_id, files=attachments)

    assert exc_info.value.response.status_code == 400
    outcomes = outcomes_consumer.get_outcomes()
    outcomes.sort(key=lambda outcome: outcome["category"])
    assert outcomes == [
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "missing_minidump_upload",
            "category": DataCategory.ERROR,
            "quantity": 1,
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "missing_minidump_upload",
            "category": DataCategory.ATTACHMENT,
            "quantity": len(content),
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "missing_minidump_upload",
            "category": DataCategory.ATTACHMENT_ITEM,
            "quantity": 1,
        },
    ]


def test_minidump_invalid_compression_outcome(
    mini_sentry, relay_with_processing, outcomes_consumer
):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing()
    content = b"\x1f\x8b" + b"not a valid gzip stream"
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp.gz", content)]

    with pytest.raises(HTTPError) as exc_info:
        relay.send_minidump(project_id=project_id, files=attachments)

    assert exc_info.value.response.status_code == 400
    outcomes = outcomes_consumer.get_outcomes()
    outcomes.sort(key=lambda outcome: outcome["category"])
    assert outcomes == [
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_compression",
            "category": DataCategory.ERROR,
            "quantity": 1,
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_compression",
            "category": DataCategory.ATTACHMENT,
            "quantity": len(content),
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_compression",
            "category": DataCategory.ATTACHMENT_ITEM,
            "quantity": 1,
        },
    ]


@pytest.mark.parametrize(
    "content_type", ("application/octet-stream", "application/x-dmp")
)
def test_minidump_raw(mini_sentry, relay, content_type):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    relay.request(
        "post",
        "/api/{}/minidump?sentry_key={}".format(
            project_id, mini_sentry.get_dsn_public_key(project_id)
        ),
        headers={"Content-Type": content_type},
        data="MDMP content",
    )

    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope)


@pytest.mark.parametrize("test_file_name", ("electron_simple.dmp", "electron.dmp"))
def test_minidump_nested_formdata(mini_sentry, relay, test_file_name):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    dmp_path = os.path.join(
        os.path.dirname(__file__), "fixtures", "native", test_file_name
    )

    with open(dmp_path, "rb") as f:
        dmp_file = f.read()

    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", dmp_file)]

    relay.send_minidump(project_id=project_id, files=attachments)
    envelope = mini_sentry.get_captured_envelope()

    assert envelope
    assert_only_minidump(envelope, assert_payload=False)


def test_minidump_invalid_nested_formdata(mini_sentry, relay):
    project_id = 42
    relay = relay(mini_sentry)
    mini_sentry.add_full_project_config(project_id)

    dmp_path = os.path.join(
        os.path.dirname(__file__), "fixtures", "native", "bad_electron_simple.dmp"
    )

    with open(dmp_path, "rb") as f:
        dmp_file = f.read()

    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", dmp_file)]

    with pytest.raises(HTTPError):
        relay.send_minidump(project_id=project_id, files=attachments)


@pytest.mark.parametrize(
    "rate_limit,minidump_filename,use_objectstore,stream_upload",
    [
        (None, "minidump.dmp", True, False),
        (None, "minidump.dmp", False, False),
        ("attachment", "minidump.dmp", True, False),
        ("attachment", "minidump.dmp", False, False),
        ("transaction", "minidump.dmp", False, False),
        (None, "minidump.dmp.gz", False, False),
        (None, "minidump.dmp.xz", False, False),
        (None, "minidump.dmp.bz2", False, False),
        (None, "minidump.dmp.bz2", True, False),
        (None, "minidump.dmp.zst", False, False),
        (None, "minidump.dmp.zst", True, False),
        (None, "minidump.dmp.zst", True, True),
    ],
)
def test_minidump_with_processing(
    mini_sentry,
    relay_with_processing,
    attachments_consumer,
    outcomes_consumer,
    rate_limit,
    minidump_filename,
    use_objectstore,
    objectstore,
    stream_upload,
):
    dmp_path = os.path.join(os.path.dirname(__file__), "fixtures/native/minidump.dmp")
    with open(dmp_path, "rb") as f:
        content = f.read()

    # if we test a compressed minidump fixture we load both, the plain dump and the compressed one.
    if minidump_filename != "minidump.dmp":
        compressed_dmp_path = os.path.join(
            os.path.dirname(__file__), f"fixtures/native/{minidump_filename}"
        )
        with open(compressed_dmp_path, "rb") as f:
            compressed_content = f.read()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["eventRetention"] = 50000
    if stream_upload:
        project_config["config"].setdefault("features", []).append(
            "projects:relay-minidump-uploads"
        )

    options = {
        "processing": {
            "objectstore": {
                "objectstore_url": "http://127.0.0.1:8888/" if use_objectstore else None
            }
        }
    }
    relay = relay_with_processing(options)

    # Disable scurbbing, the basic and full project configs from the mini_sentry fixture
    # will modify the minidump since it contains user paths in the module list.  This breaks
    # get_attachment_chunk() below.
    del project_config["config"]["piiConfig"]

    # Configure rate limits. The transaction rate limit does not affect minidumps. The attachment
    # rate limit would affect them, but since minidumps are required for processing they are still
    # passed through. Only when "error" is limited will the minidump be rejected.
    if rate_limit:
        project_config["config"]["quotas"] = [
            {
                "categories": [rate_limit],
                "limit": 0,
                "reasonCode": "static_disabled_quota",
            }
        ]

    attachments_consumer = attachments_consumer()
    outcomes_consumer = outcomes_consumer()

    # if we test a compressed minidump fixture we upload the compressed content
    # but retrieve the uncompressed minidump content from the `attachments_consumer` below.
    attachments = [
        (
            MINIDUMP_ATTACHMENT_NAME,
            minidump_filename,
            content if minidump_filename == "minidump.dmp" else compressed_content,
        )
    ]

    response = relay.send_minidump(project_id=project_id, files=attachments)

    attachment = b""
    num_chunks = 0
    attachment_id = None

    if not use_objectstore:
        while attachment != content:
            chunk, message = attachments_consumer.get_attachment_chunk()
            attachment_id = attachment_id or message["id"]
            attachment += chunk
            num_chunks += 1

    event, message = attachments_consumer.get_event()

    assert UUID(event["event_id"]) == UUID(response.text)

    # Check the placeholder payload
    assert event["platform"] == "native"
    assert event["exception"]["values"][0]["mechanism"]["type"] == "minidump"

    # Check information extracted from the minidump
    if not stream_upload:
        assert event["timestamp"] == 1574692481.0  # 11/25/2019 @ 2:34pm (UTC)

    # Check that the SDK name is correctly detected
    assert (
        event["sdk"]["name"] == "minidump.upload"
        if stream_upload
        else "minidump.unknown"
    )

    if not use_objectstore:
        assert list(message["attachments"]) == [
            {
                "id": attachment_id,
                "name": "minidump.dmp",
                "rate_limited": rate_limit == "attachment",
                "attachment_type": "event.minidump",
                "content_type": "application/x-dmp",
                "size": len(content),
                "retention_days": 50000,
                "chunks": num_chunks,
            }
        ]
    else:
        (attachment,) = message["attachments"]

        objectstore_key = attachment.pop("stored_id")
        objectstore = objectstore("attachments", project_id)
        assert objectstore.get(objectstore_key).payload.read() == content

        assert attachment.pop("id")
        assert attachment == {
            "name": "minidump.dmp",
            "rate_limited": rate_limit == "attachment",
            "attachment_type": "event.minidump",
            "content_type": "application/x-dmp",
            "size": len(content),
            "retention_days": 50000,
        }

    assert "errors" not in event

    if rate_limit == "attachment":
        assert outcomes_consumer.get_aggregated_outcomes(n=2) == [
            {
                "category": DataCategory.ATTACHMENT,
                "key_id": 123,
                "org_id": 1,
                "outcome": Outcome.RATE_LIMITED,
                "project_id": 42,
                "quantity": len(content),
                "reason": "static_disabled_quota",
            },
            {
                "category": DataCategory.ATTACHMENT_ITEM,
                "key_id": 123,
                "org_id": 1,
                "outcome": Outcome.RATE_LIMITED,
                "project_id": 42,
                "quantity": 1,
                "reason": "static_disabled_quota",
            },
        ]


def test_minidump_with_processing_invalid(
    mini_sentry, relay_with_processing, attachments_consumer, objectstore
):
    content = b"MDMP invalid garbage"

    relay = relay_with_processing()

    project_id = 42
    mini_sentry.add_full_project_config(project_id)

    attachments_consumer = attachments_consumer()

    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", content)]
    relay.send_minidump(project_id=42, files=attachments)

    event, message = attachments_consumer.get_event()

    # Check the placeholder payload
    assert event["platform"] == "native"
    assert event["exception"]["values"][0]["mechanism"]["type"] == "minidump"

    assert list(message["attachments"]) == [
        {
            "id": matches_any(),
            "name": "minidump.dmp",
            "rate_limited": False,
            "content_type": "application/x-dmp",
            "attachment_type": "event.minidump",
            "size": len(content),
            "retention_days": 90,
            "stored_id": matches_any(),
        }
    ]

    (attachment,) = message["attachments"]
    objectstore = objectstore("attachments", project_id)
    assert objectstore.get(attachment["stored_id"]).payload.read() == content


def test_minidump_with_event_exception(
    mini_sentry, relay_with_processing, attachments_consumer, objectstore
):
    """
    An envelope can carry both a minidump attachment and an event item that already
    contains an exception with a stack trace. The user-provided exception must be
    preserved alongside the minidump placeholder exception.
    """
    dmp_path = os.path.join(os.path.dirname(__file__), "fixtures/native/minidump.dmp")
    with open(dmp_path, "rb") as f:
        content = f.read()

    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    config = project_config["config"]

    # Disable scrubbing, the basic and full project configs from the mini_sentry fixture
    # will modify the minidump since it contains user paths in the module list.
    del config["piiConfig"]

    attachments_consumer = attachments_consumer()

    event_id = "2dd132e467174db48dbaddabd3cbed57"
    envelope = Envelope(headers=[["event_id", event_id]])
    envelope.add_event(
        {
            "event_id": event_id,
            "level": "error",
            "exception": {
                "values": [
                    {
                        "type": "ZeroDivisionError",
                        "value": "division by zero",
                        "thread_id": "36",
                        "mechanism": {"type": "generic", "handled": True},
                        "stacktrace": {
                            "frames": [
                                {
                                    "function": "divide",
                                    "filename": "app.py",
                                    "lineno": 42,
                                }
                            ]
                        },
                    }
                ]
            },
            "threads": {"values": [{"id": "36", "crashed": False}]},
        }
    )
    envelope.add_item(
        Item(
            headers=[
                ["attachment_type", "event.minidump"],
                ["content_type", "application/x-dmp"],
            ],
            type="attachment",
            payload=PayloadRef(bytes=content),
            filename="minidump.dmp",
        )
    )

    relay.send_envelope(project_id, envelope)

    event, message = attachments_consumer.get_event()

    assert event["event_id"] == event_id
    assert event["platform"] == "native"

    # The minidump placeholder exception must be present and first in the list,
    # so the event is picked up for native processing in Sentry.
    minidump_exception, *additional_exceptions = event["exception"]["values"]
    assert minidump_exception["mechanism"]["type"] == "minidump"
    assert minidump_exception["mechanism"]["handled"] is True
    assert event["level"] == "error"

    # The user-provided exception with its stack trace must be preserved.
    (user_exception,) = additional_exceptions
    assert user_exception["value"] == "division by zero"
    assert user_exception["stacktrace"]["frames"][0]["function"] == "divide"
    assert minidump_exception["thread_id"] == "36"
    assert minidump_exception["stacktrace"] == user_exception["stacktrace"]
    assert event["threads"]["values"] == [{"id": "36", "crashed": False}]

    # The minidump must still be forwarded as an attachment.
    (attachment,) = message["attachments"]
    assert attachment["name"] == "minidump.dmp"
    objectstore = objectstore("attachments", project_id)
    assert objectstore.get(attachment["stored_id"]).payload.read() == content


@pytest.mark.parametrize("rate_limits", [[], ["error"], ["error", "attachment"]])
def test_minidump_ratelimit(
    mini_sentry, relay_with_processing, outcomes_consumer, rate_limits
):
    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"]["quotas"] = [
        {"categories": rate_limits, "limit": 0, "reasonCode": "static_disabled_quota"}
    ]

    outcomes_consumer = outcomes_consumer()
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")]

    # First minidump returns 200 but is rate limited in processing
    relay.send_minidump(project_id=project_id, files=attachments)
    outcomes_consumer.assert_rate_limited(
        "static_disabled_quota", categories=["error", "attachment", "attachment_item"]
    )

    # Minidumps never return rate limits
    relay.send_minidump(project_id=project_id, files=attachments)
    outcomes_consumer.assert_rate_limited(
        "static_disabled_quota", categories=["error", "attachment", "attachment_item"]
    )


@pytest.mark.parametrize(
    "quota",
    [
        None,
        {"limit": 0},
        {"id": f"test_rate_limiting_{uuid4().hex}", "limit": 1, "window": 3600},
    ],
    ids=["not_rate_limited", "zero_quota", "counted_quota"],
)
def test_minidump_rate_limited_attachments_context(
    mini_sentry, relay_with_processing, attachments_consumer, quota
):
    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    if quota is not None:
        project_config["config"]["quotas"] = [
            {
                **quota,
                "categories": ["attachment"],
                "reasonCode": "attachment_usage_exceeded",
            }
        ]

    attachments_consumer = attachments_consumer()
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")]
    relay.send_minidump(project_id=project_id, files=attachments)

    rate_limited = quota is not None
    event, message = attachments_consumer.get_event()
    (attachment,) = message["attachments"]
    assert attachment["rate_limited"] is rate_limited

    if rate_limited:
        assert event["contexts"]["attachments"] == {
            "type": "attachments",
            "rate_limited": [
                {"type": "event.minidump", "reason_code": "attachment_usage_exceeded"}
            ],
        }
    else:
        assert "attachments" not in event["contexts"]


def test_crashpad_annotations(mini_sentry, relay_with_processing, attachments_consumer):
    dmp_path = os.path.join(
        os.path.dirname(__file__), "fixtures/native/annotations.dmp"
    )
    with open(dmp_path, "rb") as f:
        content = f.read()

    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    # Disable scrubbing to preserve the minidump fixture's module paths.
    del project_config["config"]["piiConfig"]

    attachments_consumer = attachments_consumer()
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", content)]
    relay.send_minidump(project_id=project_id, files=attachments)

    event, _ = attachments_consumer.get_event()

    # Check the placeholder payload
    assert event["contexts"]["crashpad"] == {"hello": "world"}
    assert event["contexts"]["dyld"] == {
        "annotations": ["dyld2 mode"],
        "type": "crashpad",
    }


def test_chromium_stability_report(
    mini_sentry, relay_with_processing, attachments_consumer
):
    dmp_path = os.path.join(
        os.path.dirname(__file__), "fixtures/native/stability_report.dmp"
    )
    with open(dmp_path, "rb") as f:
        content = f.read()

    relay = relay_with_processing()

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)

    # Disable scrubbing to preserve the minidump fixture's module paths.
    del project_config["config"]["piiConfig"]

    attachments_consumer = attachments_consumer()
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", content)]
    relay.send_minidump(project_id=project_id, files=attachments)

    event, _ = attachments_consumer.get_event()

    # Check the stability_report context
    assert event["contexts"]["chromium_stability_report"] == {
        "type": "chromiumstabilityreport",
        "process_states": [
            {
                "file_system_state": {
                    "windows_file_system_state": {"process_handle_count": 302}
                },
                "memory_state": {
                    "windows_memory": {
                        "process_peak_pagefile_usage": 44146688,
                        "process_peak_workingset_size": 84172800,
                        "process_private_usage": 44101632,
                    }
                },
                "process_id": 15212,
            }
        ],
        "system_memory_state": {
            "windows_memory": {
                "system_commit_limit": 26557411328,
                "system_commit_remaining": 14468075520,
                "system_handle_count": 119009,
            }
        },
    }


def test_minidump_placeholder(
    mini_sentry, relay_with_processing, attachments_consumer, objectstore
):
    """
    When a minidump comes in as an attachment placeholder (attachment ref),
    verify that:
    - The event placeholder is created with correct default values
    - The placeholder payload is not parsed as a minidump
    - Default values are used instead of values extracted from a real minidump
    """
    event_id = "515539018c9b4260a6f999572f1661ee"
    project_id = 42
    mini_sentry.add_full_project_config(project_id)

    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()
    project_key = mini_sentry.get_dsn_public_key(project_id)

    # Upload data via TUS and create an attachment ref (placeholder) for a minidump.
    # The actual bytes here are irrelevant — the key point is that the attachment ref
    # payload (JSON with a signed location) must not be parsed as minidump binary data.
    minidump_data = b"MDMP fake minidump content"
    envelope = Envelope(headers=[["event_id", event_id]])
    envelope.add_item(
        upload_and_make_ref(
            relay,
            project_id,
            project_key,
            minidump_data,
            filename="minidump.dmp",
            content_type="application/x-dmp",
            attachment_type="event.minidump",
        )
    )

    relay.send_envelope(project_id, envelope)
    event, message = attachments_consumer.get_event()

    assert event == {
        "_metrics": {
            "bytes.ingested.event.minidump": len(minidump_data),
        },
        "event_id": "515539018c9b4260a6f999572f1661ee",
        "exception": {
            "values": [
                {
                    "mechanism": {
                        "handled": False,
                        "synthetic": True,
                        "type": "minidump",
                    },
                    "type": "Minidump",
                    "value": "Invalid Minidump",
                },
            ],
        },
        "contexts": {
            "trace": {
                "span_id": "515539018c9b4260",
                "status": "unknown",
                "trace_id": "515539018c9b4260a6f999572f1661ee",
                "type": "trace",
            },
        },
        "grouping_config": matches_any(),
        "key_id": "123",
        "level": "fatal",
        "logger": "",
        "platform": "native",
        "project": 42,
        "received": matches_any(),
        "sdk": {
            "name": "minidump.upload",
            "version": "0.0.0",
        },
        "timestamp": matches_any(),
        "type": "error",
        "version": "5",
    }

    # The attachment metadata must reference the minidump stored via the placeholder.
    assert len(message["attachments"]) == 1
    attachment = message["attachments"][0]

    assert attachment == {
        "attachment_type": "event.minidump",
        "content_type": "application/x-dmp",
        "id": matches_any(),
        "name": "minidump.dmp",
        "rate_limited": False,
        "retention_days": 90,
        "size": 26,
        "stored_id": matches_any(),
    }

    # Verify the actual data is retrievable from the objectstore.
    stored_id = attachment["stored_id"]
    objectstore_session = objectstore("attachments", project_id)
    assert objectstore_session.get(stored_id).payload.read() == minidump_data


@pytest.mark.parametrize(
    "limit,expected_status_code",
    [("max_attachment_size", 400), ("max_attachments_size", 413)],
)
def test_size_limits(mini_sentry, relay, limit, expected_status_code):
    project_id = 42
    relay = relay(
        mini_sentry,
        {
            "limits": {
                limit: 10,
            }
        },
    )
    mini_sentry.add_full_project_config(project_id)

    attachments = [
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content"),
    ]

    params = [
        ("sentry[event_id]", "2dd132e467174db48dbaddabd3cbed57"),
        ("sentry[user][id]", "123"),
    ]

    response = relay.send_minidump(
        project_id=project_id, files=attachments, params=params, raise_for_status=False
    )
    assert response.status_code == expected_status_code


@pytest.mark.parametrize(
    "params",
    [[("A", "x" * 20)], [("A", "x" * 10), ("B", "x" * 10)]],
    ids=["single", "combined"],
)
def test_form_data_size_limit(mini_sentry, relay, params):
    project_id = 42
    relay = relay(
        mini_sentry,
        {
            "limits": {"max_event_size": 20},
            "outcomes": {"emit_outcomes": True},
        },
    )
    mini_sentry.add_full_project_config(project_id)

    response = relay.send_minidump(
        project_id=project_id,
        files=[(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")],
        params=params,
        raise_for_status=False,
    )

    assert response.status_code == 413
    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.ERROR,
            "outcome": Outcome.INVALID,
            "reason": "too_large:form_data",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT,
            "outcome": Outcome.INVALID,
            "reason": "too_large:form_data",
            "quantity": 12,
        },
        {
            "category": DataCategory.ATTACHMENT_ITEM,
            "outcome": Outcome.INVALID,
            "reason": "too_large:form_data",
            "quantity": 1,
        },
    ]


@pytest.mark.parametrize(
    "config_fetch,upload_minidump",
    [
        (False, True),  # if the option is not set we don't check the features
        (True, False),
        (True, True),
    ],
    ids=["no-option", "no-minidumps", "stream-minidumps"],
)
def test_minidump_objectstore_uploads(
    mini_sentry,
    relay,
    dummy_upload,
    config_fetch,
    upload_minidump,
):
    project_id = 42
    minidump_content = b"MDMP content"
    log_content = b"\x1f\x8b Some log file content"

    project_config = mini_sentry.add_full_project_config(project_id)
    if upload_minidump:
        project_config["config"].setdefault("features", []).append(
            "projects:relay-minidump-uploads"
        )
    mini_sentry.global_config["options"][
        "relay.endpoint-fetch-config.enabled"
    ] = config_fetch

    relay = relay(mini_sentry)

    event = {"event_id": "2dd132e467174db48dbaddabd3cbed57", "user": {"id": "123"}}
    breadcrumbs1 = {"timestamp": 1461185755, "message": "A"}
    breadcrumbs2 = {"timestamp": 1461185750, "message": "B"}

    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
            (EVENT_ATTACHMENT_NAME, EVENT_ATTACHMENT_NAME, msgpack.packb(event)),
            (
                BREADCRUMB_ATTACHMENT_NAME1,
                BREADCRUMB_ATTACHMENT_NAME1,
                msgpack.packb(breadcrumbs1),
            ),
            (
                BREADCRUMB_ATTACHMENT_NAME2,
                BREADCRUMB_ATTACHMENT_NAME2,
                msgpack.packb(breadcrumbs2),
            ),
            ("logs", "log.txt", log_content),
        ],
    )
    assert response.ok

    envelope = mini_sentry.get_captured_envelope()
    by_name = {
        i.headers.get("filename"): i
        for i in envelope.items
        if i.headers.get("type") == "attachment"
    }
    assert len(by_name) == 2  # other attachments are absorbed into event
    minidump = by_name["minidump.dmp"]
    logs = by_name["log.txt"]

    if config_fetch:
        assert (
            logs.headers["content_type"] == "application/vnd.sentry.attachment-ref+json"
        )
        assert json.loads(logs.payload.bytes) == {
            "location": DUMMY_UPLOAD_FINAL_LOCATION,
        }
    else:
        assert (
            logs.headers.get("content_type")
            != "application/vnd.sentry.attachment-ref+json"
        )
        assert logs.payload.bytes == log_content

    if config_fetch and upload_minidump:
        assert (
            minidump.headers["content_type"]
            == "application/vnd.sentry.attachment-ref+json"
        )
        assert json.loads(minidump.payload.bytes) == {
            "location": DUMMY_UPLOAD_FINAL_LOCATION,
            "content_type": "application/x-dmp",
        }
    else:
        assert (
            minidump.headers.get("content_type")
            != "application/vnd.sentry.attachment-ref+json"
        )
        assert minidump.payload.bytes == minidump_content

    # The event.payload attachment is merged into the event item, and the event.breadcrumbs
    # attachments are merged as breadcrumbs on that event.
    event_item = envelope.get_event()
    assert event_item["event_id"] == "2dd132e467174db48dbaddabd3cbed57"
    assert event_item["user"]["id"] == "123"
    assert event_item["breadcrumbs"]["values"][0]["message"] == "A"


def test_minidump_objectstore_uploads_external_chain(
    mini_sentry,
    relay,
    relay_with_processing,
    attachments_consumer,
):
    """Uploads with `Defer-Length: 1` are accepted from untrusted relays"""
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True

    project_id = 42
    minidump_content = b"MDMP content"
    log_content = b"Some log file content"

    project_config = mini_sentry.add_full_project_config(project_id)

    relay = relay(relay_with_processing(), external=True)
    project_config["config"]["trustedRelays"] = list(relay.iter_public_keys())

    attachments_consumer = attachments_consumer()

    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
            ("logs", "log.txt", log_content),
        ],
    )
    assert response.ok

    _, unpacked = attachments_consumer.get_message()
    assert {att["name"] for att in unpacked["attachments"]} == {
        "log.txt",
        "minidump.dmp",
    }


def test_minidump_objectstore_uploads_external_chain_attachment_limited(
    mini_sentry,
    relay,
    dummy_upload,
):
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True

    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).extend(
        [
            "projects:relay-minidump-uploads",
        ]
    )
    project_config["config"]["quotas"] = [
        {
            "categories": ["attachment"],
            "limit": 0,
            "reasonCode": "attachments_exceeded",
        },
    ]

    inner = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})
    relay = relay(inner, external=True, options={"outcomes": {"emit_outcomes": True}})
    project_config["config"]["trustedRelays"] = list(relay.iter_public_keys())

    # Do some busy work
    relay.send_event(project_id)
    mini_sentry.get_captured_envelope()

    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", b"MDMPcontent"),
            ("logs", "log.txt", b"Some log file content"),
        ],
    )
    assert response.ok

    envelope = mini_sentry.get_captured_envelope()
    by_name = {
        i.headers.get("filename"): i
        for i in envelope.items
        if i.headers.get("type") == "attachment"
    }

    assert "log.txt" not in by_name
    assert (
        by_name["minidump.dmp"].headers["content_type"]
        == "application/vnd.sentry.attachment-ref+json"
    )


def test_minidump_objectstore_errors(
    mini_sentry,
    relay,
):
    project_id = 42
    minidump_content = b"MDMP content"
    log_content = b"Some log file content"

    mini_sentry.add_full_project_config(project_id)

    @mini_sentry.app.route("/api/<project>/upload/", methods=["POST"])
    def create(**opts):

        return Response(
            "Hell no",
            status=400,
        )

    relay = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})

    relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
            ("logs", "log.txt", log_content),
        ],
    )
    mini_sentry.captured_envelopes.get()

    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.ATTACHMENT,
            "outcome": Outcome.INVALID,
            "reason": "upload_failed",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT_ITEM,
            "outcome": Outcome.INVALID,
            "reason": "upload_failed",
            "quantity": 1,
        },
    ]


def test_size_limits_multipart_chunked(mini_sentry, relay):

    project_id = 42
    relay = relay(
        mini_sentry,
        {
            "limits": {
                "max_attachments_size": 10,
            }
        },
    )
    mini_sentry.add_full_project_config(project_id)

    fields = [
        (MINIDUMP_ATTACHMENT_NAME, ("minidump.dmp", "MDMP content")),
        ("sentry[event_id]", "2dd132e467174db48dbaddabd3cbed57"),
        ("sentry[user][id]", "123"),
    ]
    body, content_type = encode_multipart_formdata(fields)

    # Passing a generator to `data` makes requests send Transfer-Encoding: chunked
    # instead of a fixed Content-Length.
    response = relay.request(
        "post",
        "/api/{}/minidump/?sentry_key={}".format(
            project_id, mini_sentry.get_dsn_public_key(project_id)
        ),
        headers={"Content-Type": content_type},
        data=iter([body]),
    )
    assert response.status_code == 413, response.json()


@pytest.mark.parametrize(
    "rate_limited",
    [
        pytest.param([], id="no-limits"),
        pytest.param(["error"], id="error-limited"),
        pytest.param(["attachment"], id="attachment-limited"),
    ],
)
def test_minidump_objectstore_uploads_rate_limits(
    mini_sentry,
    relay,
    dummy_upload,
    rate_limited,
):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).extend(
        [
            "projects:relay-minidump-uploads",
        ]
    )
    if rate_limited:
        project_config["config"]["quotas"] = [
            {
                "categories": rate_limited,
                "limit": 0,
                "reasonCode": "test_endpoint_check",
            }
        ]
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True

    relay = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})

    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", b"MDMP content"),
            ("logs", "log.txt", b"Some log content"),
        ],
        raise_for_status=False,
    )

    assert response.ok

    if "error" in rate_limited:
        with pytest.raises(queue.Empty):
            mini_sentry.get_captured_envelope()
    else:
        envelope = mini_sentry.get_captured_envelope()
        by_name = {
            i.headers["filename"]: i
            for i in envelope.items
            if i.headers.get("type") == "attachment"
        }
        assert (
            by_name["minidump.dmp"].headers["content_type"]
            == "application/vnd.sentry.attachment-ref+json"
        )

        if "attachment" in rate_limited:
            assert "log.txt" not in by_name
        else:
            assert (
                by_name["log.txt"].headers["content_type"]
                == "application/vnd.sentry.attachment-ref+json"
            )

    expected_outcomes = []
    if "error" in rate_limited:
        # The minidump is dropped at the endpoint with a single Error outcome.
        # Attachments are not accounted for since we never read them and hence know nothing about them.
        expected_outcomes.append(
            {
                "category": DataCategory.ERROR,
                "outcome": Outcome.RATE_LIMITED,
                "reason": "test_endpoint_check",
                "quantity": 1,
            }
        )
    elif "attachment" in rate_limited:
        # We get outcomes for both the log.txt and the minidump (although it keeps going with the
        # rate_limited header true).
        expected_outcomes.extend(
            [
                {
                    "category": DataCategory.ATTACHMENT,
                    "outcome": Outcome.RATE_LIMITED,
                    "quantity": 13,
                    "reason": "test_endpoint_check",
                },
                {
                    "category": DataCategory.ATTACHMENT_ITEM,
                    "outcome": Outcome.RATE_LIMITED,
                    "quantity": 2,
                    "reason": "test_endpoint_check",
                },
            ]
        )

    assert mini_sentry.get_aggregated_outcomes() == sorted(
        expected_outcomes, key=lambda o: sorted(o.items())
    )


def test_minidump_unknown_project(relay_with_processing, outcomes_consumer):
    project_id = 42
    # Deliberately do NOT register the project, so it resolves as Disabled upstream.
    # mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing()
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")]

    response = relay.send_minidump(
        project_id=project_id,
        files=attachments,
        raise_for_status=False,
    )

    assert response.status_code == 403
    assert outcomes_consumer.get_aggregated_outcomes(timeout=0.5) == []


def test_minidump_project_unavailable(
    mini_sentry, relay_with_processing, outcomes_consumer
):
    project_id = 42
    # Force the upstream to keep returning the project as pending so `ready()` times out.
    mini_sentry.project_config_simulate_pending = True
    mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing(
        {"limits": {"query_timeout": 1}, "cache": {"batch_interval": 500}}
    )
    attachments = [(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")]

    response = relay.send_minidump(
        project_id=project_id, files=attachments, raise_for_status=False
    )

    assert response.status_code == 503
    assert outcomes_consumer.get_aggregated_outcomes(timeout=0.5) == []


def test_minidump_max_attachment_size_exceeded(
    mini_sentry, relay_with_processing, outcomes_consumer
):
    project_id = 42
    dmp_path = os.path.join(os.path.dirname(__file__), "fixtures/native/minidump.dmp")
    with open(dmp_path, "rb") as f:
        minidump_content = f.read()
    attachment_content = b"yo"

    mini_sentry.add_full_project_config(project_id)
    outcomes_consumer = outcomes_consumer()
    relay = relay_with_processing(
        {
            "limits": {
                "max_attachment_size": len(minidump_content) - 1,
                "max_attachments_size": 1000 * 1024 * 1024,
            }
        }
    )

    attachments = [
        ("attachment1", "attach1.txt", attachment_content),
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
    ]
    with pytest.raises(HTTPError) as exc_info:
        relay.send_minidump(project_id=project_id, files=attachments)

    assert exc_info.value.response.status_code == 400
    outcomes = outcomes_consumer.get_outcomes()
    outcomes.sort(key=lambda outcome: outcome["category"])
    assert outcomes == [
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "invalid_multipart",
            "category": DataCategory.ERROR,
            "quantity": 1,
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "too_large:attachment:minidump",
            "category": DataCategory.ATTACHMENT,
            "quantity": len(minidump_content) + len(attachment_content),
        },
        {
            "timestamp": time_within_delta(),
            "org_id": 1,
            "project_id": 42,
            "key_id": 123,
            "outcome": Outcome.INVALID,
            "reason": "too_large:attachment:minidump",
            "category": DataCategory.ATTACHMENT_ITEM,
            "quantity": 2,
        },
    ]


def test_minidump_large_attachment_skipped_when_no_project_fetching(mini_sentry, relay):
    """
    When the project fetching in the endpoints is disabled (and as a consequence
    large attachments can not be uploaded to the objectstore), oversized regular
    attachments should be silently skipped rather than rejecting the entire request.
    The minidump must still be present in the forwarded envelope.
    """
    project_id = 42
    minidump_content = b"MDMP content"
    attachment_content = b"some attachment" * 100

    mini_sentry.add_full_project_config(project_id)
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = False

    relay = relay(
        mini_sentry,
        options={
            "limits": {
                "max_attachment_size": len(attachment_content) - 1,
                "max_attachments_size": 1000 * 1024 * 1024,
            },
            "outcomes": {"emit_outcomes": True},
        },
    )

    attachments = [
        ("attachment1", "attach1.txt", attachment_content),
        (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
    ]

    response = relay.send_minidump(project_id=project_id, files=attachments)
    assert response.ok

    outcomes = mini_sentry.get_aggregated_outcomes()

    assert outcomes == [
        {
            "category": DataCategory.ATTACHMENT,
            "outcome": Outcome.INVALID,
            "quantity": 1500,
            "reason": "too_large:attachment:attachment",
        },
        {
            "category": DataCategory.ATTACHMENT_ITEM,
            "outcome": Outcome.INVALID,
            "quantity": 1,
            "reason": "too_large:attachment:attachment",
        },
    ]

    envelope = mini_sentry.get_captured_envelope()

    assert len(envelope.items) == 1
    assert envelope.items[0].payload.bytes == minidump_content


def test_minidump_upload_failure_bubbles_up(mini_sentry, relay):
    project_id = 42
    minidump_content = b"MDMP content"

    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).append(
        "projects:relay-minidump-uploads"
    )

    @mini_sentry.app.route("/api/<project>/upload/", methods=["POST"])
    def create(**opts):
        return Response("nope", status=400)

    mini_sentry.fail_on_relay_error = False
    relay = relay(mini_sentry, options={"outcomes": {"emit_outcomes": True}})

    response = relay.send_minidump(
        project_id=project_id,
        files=[(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content)],
        raise_for_status=False,
    )

    assert response.status_code == 500
    assert mini_sentry.captured_envelopes.empty()
    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.ERROR,
            "outcome": Outcome.INVALID,
            "reason": "upload_failed",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT,
            "outcome": Outcome.INVALID,
            "reason": "upload_failed",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT_ITEM,
            "outcome": Outcome.INVALID,
            "reason": "upload_failed",
            "quantity": 1,
        },
    ]


def test_minidump_proxy_mode(mini_sentry, relay):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    relay = relay(mini_sentry, options={"relay": {"mode": "proxy"}})

    response = relay.send_minidump(
        project_id=project_id,
        files=[(MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")],
    )
    assert response.ok

    envelope = mini_sentry.get_captured_envelope()
    assert envelope
    assert len(envelope.items) == 1
    item = envelope.items[0]
    assert item.headers.get("type") == "attachment"
    assert item.headers.get("attachment_type") == "event.minidump"


def test_minidump_attachment_inline_limit(mini_sentry, relay, dummy_upload):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True
    mini_sentry.global_config["options"]["relay.attachment-inline.limit"] = 16
    relay = relay(mini_sentry)

    minidump_content = b"MDMP content"
    small_content = b"small log"
    large_content = b"X" * 100
    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
            ("small", "small.txt", small_content),
            ("large", "large.txt", large_content),
        ],
    )
    assert response.ok

    envelope = mini_sentry.get_captured_envelope()
    by_name = {
        i.headers.get("filename"): i
        for i in envelope.items
        if i.headers.get("type") == "attachment"
    }

    # Small attachment should be inlined
    small = by_name["small.txt"]
    assert (
        small.headers.get("content_type")
        != "application/vnd.sentry.attachment-ref+json"
    )
    assert small.payload.bytes == small_content

    # Large attachment is uploaded to objectstore
    large = by_name["large.txt"]
    assert large.headers["content_type"] == "application/vnd.sentry.attachment-ref+json"
    assert json.loads(large.payload.bytes) == {"location": DUMMY_UPLOAD_FINAL_LOCATION}


def test_minidump_raw_inline_limit(mini_sentry, relay, dummy_upload):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).append(
        "projects:relay-minidump-uploads"
    )
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True
    mini_sentry.global_config["options"]["relay.attachment-inline.limit"] = 20
    relay = relay(mini_sentry)

    url = "/api/{}/minidump?sentry_key={}".format(
        project_id, mini_sentry.get_dsn_public_key(project_id)
    )

    # Small minidump should be inlined
    small = b"MDMP small"
    relay.request(
        "post", url, headers={"Content-Type": "application/x-dmp"}, data=small
    )
    envelope = mini_sentry.get_captured_envelope()
    (item,) = envelope.items
    assert item.headers.get("attachment_type") == "event.minidump"
    assert (
        item.headers.get("content_type") != "application/vnd.sentry.attachment-ref+json"
    )
    assert item.payload.bytes == small

    # Large minidump is not inlined
    large = b"MDMP" + b"X" * 100
    relay.request(
        "post", url, headers={"Content-Type": "application/x-dmp"}, data=large
    )
    envelope = mini_sentry.get_captured_envelope()
    (item,) = envelope.items
    assert item.headers.get("attachment_type") == "event.minidump"
    assert item.headers["content_type"] == "application/vnd.sentry.attachment-ref+json"
    assert json.loads(item.payload.bytes) == {
        "location": DUMMY_UPLOAD_FINAL_LOCATION,
        "content_type": "application/x-dmp",
    }


def test_minidump_upload_exceeds_max_upload_size(mini_sentry, relay, dummy_upload):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    project_config["config"].setdefault("features", []).append(
        "projects:relay-minidump-uploads"
    )
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True

    relay = relay(
        mini_sentry,
        options={
            "limits": {"max_upload_size": 100},
            "outcomes": {"emit_outcomes": True},
        },
    )

    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", b"MDMP" + b"X" * 100),
        ],
        raise_for_status=False,
    )

    assert response.status_code == 413
    assert mini_sentry.get_aggregated_outcomes() == [
        {
            "category": DataCategory.ERROR,
            "outcome": Outcome.INVALID,
            "reason": "too_large:attachment:minidump",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT,
            "outcome": Outcome.INVALID,
            "reason": "too_large:attachment:minidump",
            "quantity": 1,
        },
        {
            "category": DataCategory.ATTACHMENT_ITEM,
            "outcome": Outcome.INVALID,
            "reason": "too_large:attachment:minidump",
            "quantity": 1,
        },
    ]


def test_minidump_raw_size_limit(mini_sentry, relay):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    relay = relay(mini_sentry, {"limits": {"max_attachment_size": 10}})

    url = "/api/{}/minidump?sentry_key={}".format(
        project_id, mini_sentry.get_dsn_public_key(project_id)
    )

    response = relay.request(
        "post",
        url,
        headers={"Content-Type": "application/x-dmp"},
        data=b"MDMP" + b"X" * 6,
    )
    assert response.status_code == 200, response.text
    assert mini_sentry.get_captured_envelope()

    response = relay.request(
        "post",
        url,
        headers={"Content-Type": "application/x-dmp"},
        data=b"MDMP" + b"X" * 7,
    )
    assert response.status_code == 413, response.text
    assert mini_sentry.captured_envelopes.empty()


@pytest.mark.parametrize("minidump_uploads", [False, True])
def test_minidump_attachment_without_objectstore(
    mini_sentry, relay_with_processing, attachments_consumer, minidump_uploads
):
    project_id = 42
    project_config = mini_sentry.add_full_project_config(project_id)
    if minidump_uploads:
        project_config["config"].setdefault("features", []).append(
            "projects:relay-minidump-uploads"
        )
    mini_sentry.global_config["options"]["relay.endpoint-fetch-config.enabled"] = True
    mini_sentry.global_config["options"]["relay.attachment-inline.limit"] = 0
    relay = relay_with_processing(
        {"processing": {"objectstore": {"objectstore_url": None}}}
    )
    attachments_consumer = attachments_consumer()

    minidump_content = b"MDMP content"
    attachment_content = b"some log line\n" * 10
    response = relay.send_minidump(
        project_id=project_id,
        files=[
            (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", minidump_content),
            ("log", "log.txt", attachment_content),
        ],
    )
    assert response.ok

    chunks = {}
    for _ in range(2):
        chunk, message = attachments_consumer.get_attachment_chunk()
        chunks[message["id"]] = chunks.get(message["id"], b"") + chunk

    _, message = attachments_consumer.get_event()
    by_name = {a["name"]: a for a in message["attachments"]}

    assert set(by_name) == {"minidump.dmp", "log.txt"}
    assert chunks[by_name["minidump.dmp"]["id"]] == minidump_content
    assert chunks[by_name["log.txt"]["id"]] == attachment_content
    assert all("stored_id" not in a for a in by_name.values())
