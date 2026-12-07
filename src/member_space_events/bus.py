"""事件总线：发布（Redis Stream XADD）、消费组读取、死信入队。"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from .contracts import ContractError, ContractRegistry
from .transport import StreamTransport


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class EventBus:
    """一条 Stream 承载全部领域事件，字段 event 为信封 JSON；死信在独立 Stream。"""

    def __init__(
        self,
        transport: StreamTransport,
        *,
        prefix: str = "mse",
        contracts: ContractRegistry | None = None,
        group: str = "domain-events",
    ) -> None:
        self.transport = transport
        self.prefix = prefix
        self.stream = f"{prefix}:events"
        self.dlq_stream = f"{prefix}:events:dlq"
        self.group = group
        self.contracts = contracts or ContractRegistry()

    def publish(self, event: dict) -> str:
        """校验后发布；不合契约的事件不允许进入总线，返回 Stream 消息 ID。"""
        self.contracts.validate_or_raise(event)
        fields = {
            "event": json.dumps(event, ensure_ascii=False, separators=(",", ":")),
            "event_id": event["event_id"],
            "event_type": event["event_type"],
            "version": str(event["version"]),
        }
        return self.transport.add(self.stream, fields)

    def inject_raw(self, event: dict) -> str:
        """跳过校验直接写入，只用于回放历史缺陷事件或构造死信场景。"""
        return self.transport.add(self.stream, {"event": json.dumps(event, ensure_ascii=False)})

    def ensure_group(self, group: str | None = None) -> None:
        self.transport.ensure_group(self.stream, group or self.group)

    def read(
        self, group: str, consumer: str, *, count: int = 50, block_ms: int = 10
    ) -> list[tuple[str, dict[str, str]]]:
        return self.transport.read_group(self.stream, group, consumer, count=count, block_ms=block_ms)

    def ack(self, group: str, message_id: str) -> int:
        return self.transport.ack(self.stream, group, message_id)

    def pending(self, group: str | None = None) -> int:
        return self.transport.pending(self.stream, group or self.group)

    def events(self) -> list[dict]:
        return [json.loads(fields["event"]) for _, fields in self.transport.range(self.stream)]

    def to_dead_letter(
        self, *, consumer: str, reason: str, raw: str, event: dict | None = None, source_id: str = ""
    ) -> str:
        """死信记录原因、原始报文与消费者，便于人工回放；不阻断后续事件。"""
        event = event or {}
        fields = {
            "event_id": str(event.get("event_id") or ""),
            "event_type": str(event.get("event_type") or ""),
            "consumer": consumer,
            "reason": reason,
            "raw": raw,
            "source_id": source_id,
            "failed_at": utcnow_iso(),
        }
        return self.transport.add(self.dlq_stream, fields)

    def dead_letters(self) -> list[dict]:
        return [dict(fields) for _, fields in self.transport.range(self.dlq_stream)]

    def records(self, consumer: str):
        return self.transport.create_record_store(self.prefix, consumer)

    def close(self) -> None:
        self.transport.close()
