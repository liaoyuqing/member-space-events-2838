"""v1 事件信封的构造工具。信封字段固定为 7 个，payload 由各事件契约约束。"""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4


def utcnow_iso() -> str:
    """返回毫秒精度、带 Z 后缀的 UTC 时间戳，满足 RFC 3339。"""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_envelope(
    *,
    event_type: str,
    org_id: str,
    site_id: str | None,
    payload: dict,
    occurred_at: str | None = None,
    event_id: str | None = None,
    version: int = 1,
) -> dict:
    """构造一条待发布事件；event_id 与 occurred_at 缺省时自动生成。"""
    event = {
        "event_id": event_id or str(uuid4()),
        "event_type": event_type,
        "version": version,
        "occurred_at": occurred_at or utcnow_iso(),
        "org_id": org_id,
        "site_id": site_id,
        "payload": payload,
    }
    return event
