"""消费方基类：入站校验 → 幂等领取 → 未知字段登记 → 处理 → 记录/死信 → ACK。"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from uuid import uuid4

from ..bus import EventBus
from ..envelope import utcnow_iso


@dataclass(slots=True)
class ProcessedRecord:
    consumer: str
    event_id: str | None
    event_type: str | None
    status: str
    reason: str | None
    ignored_fields: list[str]
    result: dict
    message_id: str
    handled_at: str


class DomainEventConsumer:
    """一条事件只处理一次；坏事件进死信后继续消费后续消息。"""

    name = "domain-event-consumer"
    handles: frozenset[str] = frozenset()

    def __init__(self, bus: EventBus, *, group: str | None = None) -> None:
        self.bus = bus
        self.group = group or self.name
        self.consumer_token = f"{self.name}-{uuid4().hex[:8]}"
        self.records = bus.records(self.name)

    def run_once(self, *, count: int = 50, block_ms: int = 10) -> list[ProcessedRecord]:
        self.bus.ensure_group(self.group)
        messages = self.bus.read(self.group, self.consumer_token, count=count, block_ms=block_ms)
        return [self.process(message_id, fields) for message_id, fields in messages]

    def drain(self, *, max_batches: int = 10, count: int = 50) -> list[ProcessedRecord]:
        processed: list[ProcessedRecord] = []
        for _ in range(max_batches):
            batch = self.run_once(count=count, block_ms=1)
            if not batch:
                break
            processed.extend(batch)
        return processed

    def process(self, message_id: str, fields: dict[str, str]) -> ProcessedRecord:
        raw = fields.get("event", "")
        try:
            event = json.loads(raw)
        except json.JSONDecodeError as exc:
            return self._reject(message_id, raw, None, f"envelope: JSON 解析失败（{exc.msg}）")
        if not isinstance(event, dict):
            return self._reject(message_id, raw, None, "envelope: 事件必须是 JSON 对象")
        violations = self.bus.contracts.validate(event)
        if violations:
            return self._reject(message_id, raw, event, "; ".join(violations))
        event_id = event["event_id"]
        if not self.records.claim(self.name, event_id):
            self.bus.ack(self.group, message_id)
            return ProcessedRecord(
                consumer=self.name, event_id=event_id, event_type=event["event_type"], status="duplicate",
                reason="event_id 已处理过", ignored_fields=[], result={}, message_id=message_id,
                handled_at=utcnow_iso(),
            )
        ignored = self.bus.contracts.unknown_fields(event)
        if event["event_type"] not in self.handles:
            return self._finish(message_id, event, ignored, status="ignored", reason="未订阅该事件类型", result={})
        try:
            result = self.handle(event)
        except Exception as exc:
            reason = f"handler: {type(exc).__name__}: {exc}"
            self.bus.to_dead_letter(consumer=self.name, reason=reason, raw=raw, event=event, source_id=message_id)
            return self._finish(message_id, event, ignored, status="failed", reason=reason, result={})
        return self._finish(message_id, event, ignored, status="handled", reason=None, result=result)

    def handle(self, event: dict) -> dict:
        raise NotImplementedError

    def _reject(self, message_id: str, raw: str, event: dict | None, reason: str) -> ProcessedRecord:
        self.bus.to_dead_letter(consumer=self.name, reason=reason, raw=raw, event=event, source_id=message_id)
        self.bus.ack(self.group, message_id)
        return ProcessedRecord(
            consumer=self.name,
            event_id=(event or {}).get("event_id"),
            event_type=(event or {}).get("event_type"),
            status="dead_lettered",
            reason=reason,
            ignored_fields=[],
            result={},
            message_id=message_id,
            handled_at=utcnow_iso(),
        )

    def _finish(
        self, message_id: str, event: dict, ignored: list[str], *, status: str, reason: str | None, result: dict
    ) -> ProcessedRecord:
        record = ProcessedRecord(
            consumer=self.name,
            event_id=event.get("event_id"),
            event_type=event.get("event_type"),
            status=status,
            reason=reason,
            ignored_fields=ignored,
            result=result,
            message_id=message_id,
            handled_at=utcnow_iso(),
        )
        self.records.save(self.name, asdict(record))
        self.bus.ack(self.group, message_id)
        return record
