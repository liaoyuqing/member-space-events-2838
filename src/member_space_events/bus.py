"""事件总线：发布（Redis Stream XADD）、消费组读取、死信入队。"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any

from .contracts import ContractError, ContractRegistry
from .transport import StreamTransport

# 死信入参防护：单条死信最多保留 64 KiB 原始报文，Stream 近似裁剪到 1000 条，
# 字段数/单字段长度都有上限，避免畸形或超大事件把 DLQ 撑爆。
MAX_RAW_BYTES = 64 * 1024
MAX_DLQ_FIELDS = 16
MAX_FIELD_CHARS = 2048
DLQ_MAXLEN = 1000
REDACTED = "***"
SENSITIVE_KEY_RE = re.compile(
    r"(password|passwd|token|secret|authorization|cookie|api[_-]?key)", re.IGNORECASE
)


def _truncate_utf8(text: str, limit: int) -> str:
    """按 UTF-8 字节截断，回退到完整字符边界，避免半截多字节字符。"""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    return encoded[:limit].decode("utf-8", errors="ignore")


def _clip_field(value: str) -> str:
    """把 reason/consumer/event_id 这类短字段限制在单字段上限内。"""
    return _truncate_utf8(str(value), MAX_FIELD_CHARS)


def redact_sensitive(value: Any, path: str = "") -> tuple[Any, list[str]]:
    """递归替换敏感键的值，返回（脱敏后的副本，命中的字段路径列表）。

    键名命中 password/passwd/token/secret/authorization/cookie/api_key 时，
    整个值替换为 ***，不保留原文；命中路径写入 redacted_keys 便于审计。
    """
    hits: list[str] = []
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            child_path = f"{path}.{key}" if path else str(key)
            if SENSITIVE_KEY_RE.search(str(key)):
                out[key] = REDACTED
                hits.append(child_path)
            else:
                out[key], child_hits = redact_sensitive(item, child_path)
                hits.extend(child_hits)
        return out, hits
    if isinstance(value, list):
        out_list: list[Any] = []
        for index, item in enumerate(value):
            child_path = f"{path}[{index}]"
            out_item, child_hits = redact_sensitive(item, child_path)
            out_list.append(out_item)
            hits.extend(child_hits)
        return out_list, hits
    return value, hits


def redact_raw(raw: str) -> tuple[str, list[str]]:
    """对 JSON 报文脱敏；报文不可解析时原样返回（截断逻辑仍会生效）。"""
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return raw, []
    redacted, hits = redact_sensitive(parsed)
    if not hits:
        return raw, []
    return json.dumps(redacted, ensure_ascii=False, separators=(",", ":")), hits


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
        """死信记录原因、脱敏并截断后的报文与消费者；写入量受硬上限约束。"""
        event = event or {}
        original = str(raw)
        original_bytes = original.encode("utf-8")
        raw_bytes = len(original_bytes)
        raw_sha256 = hashlib.sha256(original_bytes).hexdigest()
        redacted, redacted_keys = redact_raw(original)
        truncated = raw_bytes > MAX_RAW_BYTES
        if truncated:
            redacted = _truncate_utf8(redacted, MAX_RAW_BYTES)
        fields = {
            "event_id": _clip_field(event.get("event_id") or ""),
            "event_type": _clip_field(event.get("event_type") or ""),
            "consumer": _clip_field(consumer),
            "reason": _clip_field(reason),
            "raw": redacted,
            "raw_truncated": "true" if truncated else "false",
            "raw_sha256": raw_sha256,
            "raw_bytes": str(raw_bytes),
            "redacted_keys": json.dumps(redacted_keys, ensure_ascii=False),
            "source_id": _clip_field(source_id),
            "failed_at": utcnow_iso(),
        }
        if len(fields) > MAX_DLQ_FIELDS:
            raise ValueError(f"死信字段数 {len(fields)} 超过上限 {MAX_DLQ_FIELDS}")
        return self.transport.add(self.dlq_stream, fields, maxlen=DLQ_MAXLEN)

    def dead_letters(self) -> list[dict]:
        return [dict(fields) for _, fields in self.transport.range(self.dlq_stream)]

    def records(self, consumer: str):
        return self.transport.create_record_store(self.prefix, consumer)

    def close(self) -> None:
        self.transport.close()
