"""DLQ 入参防护：脱敏、体积上限、Stream 裁剪与异常短串，全部离线可跑。"""
from __future__ import annotations

import hashlib
import json

from member_space_events.bus import (
    DLQ_MAXLEN,
    MAX_DLQ_FIELDS,
    MAX_FIELD_CHARS,
    MAX_RAW_BYTES,
    EventBus,
    redact_raw,
    redact_sensitive,
)
from member_space_events.consumers.base import DomainEventConsumer
from member_space_events.transport import MemoryStreamTransport


def new_bus() -> EventBus:
    return EventBus(MemoryStreamTransport(), prefix="dlq-test")


def test_helpers_and_limits_are_importable_offline():
    assert MAX_RAW_BYTES == 64 * 1024
    assert DLQ_MAXLEN == 1000
    assert MAX_DLQ_FIELDS >= 11
    assert MAX_FIELD_CHARS >= 512
    redacted, hits = redact_sensitive({"payload": {"api_key": "k-1", "plain": 1}})
    assert redacted["payload"]["api_key"] == "***"
    assert redacted["payload"]["plain"] == 1
    assert hits == ["payload.api_key"]


def test_sensitive_keys_are_redacted_before_dead_letter():
    bus = new_bus()
    event = {
        "event_id": "e-secret",
        "event_type": "contract.signed",
        "payload": {
            "member_id": "m-1",
            "password": "demo-password-value",
            "credentials": {"refresh_token": "demo-token-value", "cookie": "demo-cookie-value"},
            "api-key": "demo-api-key-value",
            "note": "keep-me",
        },
    }
    raw = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
    bus.to_dead_letter(consumer="sop-dispatch", reason="envelope: org_id 缺失", raw=raw)
    item = bus.dead_letters()[0]
    assert "demo-password-value" not in item["raw"]
    assert "demo-token-value" not in item["raw"]
    assert "demo-cookie-value" not in item["raw"]
    assert "demo-api-key-value" not in item["raw"]
    assert item["raw"].count('"***"') == 4
    assert json.loads(item["raw"])["payload"]["note"] == "keep-me"
    assert set(json.loads(item["redacted_keys"])) == {
        "payload.password",
        "payload.credentials.refresh_token",
        "payload.credentials.cookie",
        "payload.api-key",
    }
    assert item["raw_truncated"] == "false"
    assert item["raw_bytes"] == str(len(raw.encode("utf-8")))
    assert item["raw_sha256"] == hashlib.sha256(raw.encode("utf-8")).hexdigest()


def test_oversized_raw_is_truncated_but_traceable():
    bus = new_bus()
    raw = json.dumps(
        {"event_id": "e-big", "event_type": "contract.signed", "payload": {"blob": "x" * (MAX_RAW_BYTES + 5000)}},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    bus.to_dead_letter(consumer="payment-plan", reason="envelope: 事件必须是 JSON 对象", raw=raw)
    item = bus.dead_letters()[0]
    assert item["raw_truncated"] == "true"
    assert len(item["raw"].encode("utf-8")) <= MAX_RAW_BYTES
    assert item["raw"].startswith('{"event_id":"e-big"')
    assert item["raw_bytes"] == str(len(raw.encode("utf-8")))
    assert item["raw_sha256"] == hashlib.sha256(raw.encode("utf-8")).hexdigest()


def test_dlq_stream_length_is_capped():
    bus = new_bus()
    for index in range(DLQ_MAXLEN + 5):
        bus.to_dead_letter(
            consumer="room-status",
            reason="envelope: org_id 缺失",
            raw=f'{{"event_id":"e{index}"}}',
            event={"event_id": f"e{index}"},
        )
    items = bus.dead_letters()
    assert len(items) == DLQ_MAXLEN
    assert items[0]["event_id"] == "e5"
    assert items[-1]["event_id"] == f"e{DLQ_MAXLEN + 4}"


def test_normal_raw_is_left_byte_for_byte():
    bus = new_bus()
    raw = json.dumps(
        {"event_id": "e-ok", "event_type": "contract.signed", "org_id": "o-1", "payload": {"member_id": "m-1"}},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    bus.to_dead_letter(consumer="sop-dispatch", reason="handler: ValueError: 非法房态流转", raw=raw)
    item = bus.dead_letters()[0]
    assert item["raw"] == raw
    assert item["raw_truncated"] == "false"
    assert item["redacted_keys"] == "[]"
    assert len(item["reason"]) <= MAX_FIELD_CHARS
    assert len(item) <= MAX_DLQ_FIELDS


def test_parse_error_keeps_only_short_reason_and_truncated_text():
    bus = new_bus()
    bad = "{" + "y" * (MAX_RAW_BYTES + 100)
    bus.transport.add(bus.stream, {"event": bad})

    class ProbeConsumer(DomainEventConsumer):
        name = "probe-consumer"
        handles = frozenset({"contract.signed"})

        def handle(self, event):  # pragma: no cover - 不会走到
            return {}

    consumer = ProbeConsumer(bus)
    records = consumer.drain()
    assert [record.status for record in records] == ["dead_lettered"]
    assert "JSON 解析失败" in records[0].reason
    assert len(records[0].reason) <= MAX_FIELD_CHARS
    item = bus.dead_letters()[0]
    assert item["raw_truncated"] == "true"
    assert len(item["raw"].encode("utf-8")) <= MAX_RAW_BYTES
    assert "<" not in item["reason"] and "Traceback" not in item["reason"]
