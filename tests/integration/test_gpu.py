"""Integration tests for the GPU crash split.

Relay splits a minidump or Unreal upload carrying an NVIDIA Aftermath GPU crash dump
(`.nv-gpudmp`) into two events: the CPU crash (minidump) keeps the original event,
and the GPU crash becomes a second, trace-connected event that carries a copy of the
scope plus the `.nv-gpudmp` / `.nvdbg` / `.cso` attachments. Gated on the
`organizations:gpu-crash-symbolication` feature.
"""

import gzip
import json
import struct
import zlib

import msgpack
import pytest
from sentry_sdk.envelope import Envelope, Item, PayloadRef

MINIDUMP_ATTACHMENT_NAME = "upload_file_minidump"
EVENT_ATTACHMENT_NAME = "__sentry-event"
GPU_FEATURE = "organizations:gpu-crash-symbolication"

# Relay infers attachment types from the file name; the bytes are opaque to Relay, so
# dummy content is enough.
MINIDUMP = (MINIDUMP_ATTACHMENT_NAME, "minidump.dmp", "MDMP content")
GPU_DUMP = ("gpudump", "crash.nv-gpudmp", b"NVGPU dummy dump")
CUDA_DUMP = ("cudadump", "cuda_fault_1234.nvcudmp", b"CUDA dummy dump")
CUDA_DUMP_GZ = (
    "cudadump",
    "cuda_fault_1234.nvcudmp.gz",
    gzip.compress(b"CUDA dummy dump"),
)
SHADER_DBG = ("shaderdbg", "shader-abc.nvdbg", b"nvdbg dummy")
SHADER_CSO = ("shadercso", "shader-abc.cso", b"DXBC dummy")

SCOPE_EVENT_ID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
SCOPE_TRACE_ID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"


def scope_attachment():
    """The `__sentry-event` scope (msgpack) the SDK ships alongside the crash."""
    event = {
        "event_id": SCOPE_EVENT_ID,
        "release": "game@1.0.0",
        "environment": "prod",
        "tags": {"custom_tag": "custom_value"},
        "contexts": {
            "trace": {"trace_id": SCOPE_TRACE_ID, "span_id": "cccccccccccccccc"}
        },
    }
    return (EVENT_ATTACHMENT_NAME, EVENT_ATTACHMENT_NAME, msgpack.packb(event))


def attachment_types(envelope):
    return {
        item.headers.get("attachment_type")
        for item in envelope.items
        if item.headers.get("type") == "attachment"
    }


def assert_gpu_placeholder(event):
    """Asserts the event is a native crash with the GPU placeholder as its first exception."""
    assert event["platform"] == "native"
    assert event["level"] == "fatal"
    exception = event["exception"]["values"][0]
    assert exception["type"] == "GpuCrash"
    assert exception["value"] == "Unprocessed GPU Crash"
    assert exception["mechanism"]["type"] == "gpu_crash"
    assert exception["mechanism"]["synthetic"] is True


def unreal_crash(files):
    """Compresses `(file name, content)` pairs into an Unreal crash report."""

    def unreal_string(value):
        content = value.encode() + b"\0"
        return struct.pack("<i", len(content)) + content

    payload = b""
    for index, (filename, content) in enumerate(files):
        payload += (
            struct.pack("<i", index)
            + unreal_string(filename)
            + struct.pack("<i", len(content))
            + content
        )
    header = b"CR1" + unreal_string("crash") + unreal_string("crash.ue4crash")
    header += struct.pack("<ii", len(header) + 8 + len(payload), len(files))
    return zlib.compress(header + payload)


def test_gpu_crash_splits_into_two_events(mini_sentry, relay):
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay(mini_sentry)

    response = relay.send_minidump(
        project_id=project_id,
        files=[MINIDUMP, scope_attachment(), GPU_DUMP, SHADER_DBG, SHADER_CSO],
    )
    cpu_event_id = response.text.strip().replace("-", "")

    # Both envelopes are forwarded; classify them by their attachments.
    envelopes = [mini_sentry.get_captured_envelope() for _ in range(2)]
    assert mini_sentry.captured_envelopes.empty()
    cpu, gpu = None, None
    for envelope in envelopes:
        if "event.nv_gpudmp" in attachment_types(envelope):
            gpu = envelope
        else:
            cpu = envelope
    assert cpu is not None and gpu is not None

    # The CPU event keeps the minidump; the GPU attachments moved off it.
    cpu_types = attachment_types(cpu)
    assert "event.minidump" in cpu_types
    assert "event.nv_gpudmp" not in cpu_types
    assert "event.nv_shader_debug" not in cpu_types
    assert "event.compiled_shader" not in cpu_types

    # The GPU event carries the dump and shader debug, but not the minidump.
    gpu_types = attachment_types(gpu)
    assert {
        "event.nv_gpudmp",
        "event.nv_shader_debug",
        "event.compiled_shader",
    } <= gpu_types
    assert "event.minidump" not in gpu_types

    # The GPU event is its own (billed) event with a distinct id.
    assert cpu.headers["event_id"] == cpu_event_id
    assert cpu.headers["event_id"] == SCOPE_EVENT_ID
    assert cpu.headers["event_id"] != gpu.headers["event_id"]

    # The GPU event is a copy of the scope, so it shares the CPU event's trace,
    # release and tags.
    cpu_event = cpu.get_event()
    gpu_event = gpu.get_event()
    assert gpu_event["release"] == "game@1.0.0"
    assert gpu_event["environment"] == "prod"
    assert gpu_event["contexts"]["trace"]["trace_id"] == SCOPE_TRACE_ID
    assert gpu_event["tags"] == cpu_event["tags"]
    assert cpu_event["contexts"]["trace"]["trace_id"] == SCOPE_TRACE_ID


def test_gpu_crash_not_split_without_feature(mini_sentry, relay):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    relay = relay(mini_sentry)

    relay.send_minidump(
        project_id=project_id,
        files=[MINIDUMP, scope_attachment(), GPU_DUMP, SHADER_DBG, SHADER_CSO],
    )

    # No split: the GPU dump rides along on the single CPU event.
    envelope = mini_sentry.get_captured_envelope()
    assert {"event.minidump", "event.nv_gpudmp"} <= attachment_types(envelope)
    assert mini_sentry.captured_envelopes.empty()


def test_gpu_crash_not_split_without_scope(mini_sentry, relay):
    # Without a scope (`__sentry-event`) there is nothing to copy the GPU event from,
    # so the crash stays on the CPU event rather than being dropped.
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay(mini_sentry)

    relay.send_minidump(project_id=project_id, files=[MINIDUMP, GPU_DUMP, SHADER_DBG])

    envelope = mini_sentry.get_captured_envelope()
    assert {"event.minidump", "event.nv_gpudmp"} <= attachment_types(envelope)
    assert mini_sentry.captured_envelopes.empty()


def test_gpu_crash_not_split_without_gpu_dump(mini_sentry, relay):
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay(mini_sentry)

    relay.send_minidump(project_id=project_id, files=[MINIDUMP, scope_attachment()])

    envelope = mini_sentry.get_captured_envelope()
    assert "event.nv_gpudmp" not in attachment_types(envelope)
    assert mini_sentry.captured_envelopes.empty()


@pytest.mark.parametrize("dump", [CUDA_DUMP, CUDA_DUMP_GZ], ids=["raw", "gzip"])
def test_cuda_core_dump_is_split_off(mini_sentry, relay, dump):
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]

    relay = relay(mini_sentry)

    relay.send_minidump(
        project_id=project_id, files=[MINIDUMP, scope_attachment(), dump]
    )

    envelopes = [mini_sentry.get_captured_envelope() for _ in range(2)]
    assert mini_sentry.captured_envelopes.empty()
    gpu = [e for e in envelopes if "event.nv_cudmp" in attachment_types(e)]
    cpu = [e for e in envelopes if "event.minidump" in attachment_types(e)]
    assert len(gpu) == 1 and len(cpu) == 1
    assert "event.minidump" not in attachment_types(gpu[0])
    assert "event.nv_cudmp" not in attachment_types(cpu[0])

    # The dump is forwarded as is, Relay does not decompress it.
    [item] = [
        item
        for item in gpu[0].items
        if item.headers.get("attachment_type") == "event.nv_cudmp"
    ]
    assert item.headers["filename"] == dump[1]
    assert item.payload.get_bytes() == dump[2]


def test_cuda_core_dump_stays_on_the_crash_without_the_feature(mini_sentry, relay):
    project_id = 42
    mini_sentry.add_full_project_config(project_id)

    relay = relay(mini_sentry)

    relay.send_minidump(
        project_id=project_id, files=[MINIDUMP, scope_attachment(), CUDA_DUMP]
    )

    types = attachment_types(mini_sentry.get_captured_envelope())
    assert {"event.minidump", "event.nv_cudmp"} <= types
    assert mini_sentry.captured_envelopes.empty()


def test_gpu_crash_split_with_processing(
    mini_sentry, relay_with_processing, attachments_consumer
):
    """The split survives full processing: both events reach the store."""
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]

    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()

    relay.send_minidump(
        project_id=project_id,
        files=[MINIDUMP, scope_attachment(), GPU_DUMP, SHADER_DBG, SHADER_CSO],
    )

    # Both events reach processing with references to their stored attachments.
    events = {}
    for _ in range(2):
        message, event = attachments_consumer.get_event_only()
        names = {att["name"] for att in message.get("attachments", [])}
        kind = "gpu" if "crash.nv-gpudmp" in names else "cpu"
        events[kind] = (event, message)
    assert set(events) == {"cpu", "gpu"}

    cpu_event, _ = events["cpu"]
    gpu_event, gpu_message = events["gpu"]

    # The CPU event is the minidump crash.
    assert cpu_event["exception"]["values"][0]["mechanism"]["type"] == "minidump"

    # The GPU event is the copied scope, carrying the GPU crash attachments.
    assert gpu_event["event_id"] != cpu_event["event_id"]
    assert gpu_event["release"] == "game@1.0.0"
    assert_gpu_placeholder(gpu_event)
    gpu_names = {att["name"] for att in gpu_message.get("attachments", [])}
    assert {"crash.nv-gpudmp", "shader-abc.nvdbg", "shader-abc.cso"} <= gpu_names
    assert "minidump.dmp" not in gpu_names


@pytest.mark.parametrize("has_trace_context", [False, True])
def test_gpu_crash_splits_into_two_events_from_unreal(
    mini_sentry, relay_with_processing, attachments_consumer, has_trace_context
):
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()

    scope = msgpack.unpackb(scope_attachment()[2])
    if not has_trace_context:
        del scope["contexts"]["trace"]
    context = (
        "<FGenericCrashContext>"
        "<RuntimeProperties><CrashType>GPUCrash</CrashType></RuntimeProperties>"
        f"<GameData><__sentry>{json.dumps(scope)}</__sentry></GameData>"
        "</FGenericCrashContext>"
    ).encode()
    files = [
        (MINIDUMP[1], MINIDUMP[2].encode()),
        ("CrashContext.runtime-xml", context),
        (GPU_DUMP[1], GPU_DUMP[2]),
        (SHADER_DBG[1], SHADER_DBG[2]),
        (SHADER_CSO[1], SHADER_CSO[2]),
    ]

    response = relay.send_unreal_request(project_id, unreal_crash(files))
    cpu_event_id = response.text.strip().replace("-", "")

    events = {}
    for _ in range(2):
        message, event = attachments_consumer.get_event_only()
        names = {attachment["name"] for attachment in message["attachments"]}
        kind = "gpu" if "crash.nv-gpudmp" in names else "cpu"
        events[kind] = (event, message)
    assert set(events) == {"cpu", "gpu"}

    cpu_event, cpu_message = events["cpu"]
    gpu_event, gpu_message = events["gpu"]

    cpu_types = {
        attachment["attachment_type"] for attachment in cpu_message["attachments"]
    }
    assert "event.minidump" in cpu_types
    assert "event.nv_gpudmp" not in cpu_types
    assert "event.nv_shader_debug" not in cpu_types
    assert "event.compiled_shader" not in cpu_types

    gpu_types = {
        attachment["attachment_type"] for attachment in gpu_message["attachments"]
    }
    assert {
        "event.nv_gpudmp",
        "event.nv_shader_debug",
        "event.compiled_shader",
    } <= gpu_types
    assert "event.minidump" not in gpu_types

    assert cpu_event["event_id"] == cpu_event_id
    assert cpu_event["event_id"] != gpu_event["event_id"]

    assert gpu_event["release"] == "game@1.0.0"
    assert gpu_event["environment"] == "prod"
    assert gpu_event["tags"] == cpu_event["tags"]
    assert_gpu_placeholder(gpu_event)

    cpu_trace = cpu_event["contexts"]["trace"]
    gpu_trace = gpu_event["contexts"]["trace"]
    assert cpu_trace["trace_id"]
    assert cpu_trace["span_id"]
    assert gpu_trace["trace_id"] == cpu_trace["trace_id"]
    if has_trace_context:
        assert cpu_trace["trace_id"] == SCOPE_TRACE_ID
        assert cpu_trace["span_id"] == "cccccccccccccccc"


@pytest.mark.parametrize("dump", [CUDA_DUMP, CUDA_DUMP_GZ], ids=["raw", "gzip"])
def test_cuda_core_dump_is_split_off_from_unreal(
    mini_sentry, relay_with_processing, attachments_consumer, dump
):
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()

    files = [(MINIDUMP[1], MINIDUMP[2].encode()), (dump[1], dump[2])]
    relay.send_unreal_request(project_id, unreal_crash(files))

    types = []
    for _ in range(2):
        message, _ = attachments_consumer.get_event_only()
        types.append({att["attachment_type"] for att in message["attachments"]})
    assert sorted(types, key=sorted) == [{"event.minidump"}, {"event.nv_cudmp"}]


def test_gpu_crash_placeholder_from_unreal_without_event(
    mini_sentry, relay_with_processing, attachments_consumer
):
    """Relay creates a placeholder event for the GPU crash in a report without an event."""
    project_id = 42
    config = mini_sentry.add_full_project_config(project_id)
    config["config"]["features"] = [GPU_FEATURE]
    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()

    files = [(MINIDUMP[1], MINIDUMP[2].encode()), (GPU_DUMP[1], GPU_DUMP[2])]
    relay.send_unreal_request(project_id, unreal_crash(files))

    events = {}
    for _ in range(2):
        message, event = attachments_consumer.get_event_only()
        names = {attachment["name"] for attachment in message["attachments"]}
        events["gpu" if "crash.nv-gpudmp" in names else "cpu"] = event
    assert set(events) == {"cpu", "gpu"}

    assert events["cpu"]["exception"]["values"][0]["mechanism"]["type"] == "minidump"
    assert_gpu_placeholder(events["gpu"])
    assert len(events["gpu"]["exception"]["values"]) == 1


def test_gpu_crash_placeholder_without_event(
    mini_sentry, relay_with_processing, attachments_consumer
):
    """Relay creates a placeholder event for a GPU dump sent alone in an envelope."""
    project_id = 42
    mini_sentry.add_full_project_config(project_id)
    relay = relay_with_processing()
    attachments_consumer = attachments_consumer()

    envelope = Envelope()
    envelope.add_item(
        Item(
            PayloadRef(bytes=GPU_DUMP[2]),
            type="attachment",
            filename=GPU_DUMP[1],
            headers={"attachment_type": "event.nv_gpudmp"},
        )
    )
    relay.send_envelope(project_id, envelope)

    _, event = attachments_consumer.get_event_only()
    assert_gpu_placeholder(event)
