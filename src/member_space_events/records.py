"""处理记录：消费幂等去重与“每个消费者各处理一次”的断言依据。"""
from __future__ import annotations

import json
from typing import Protocol

import redis


class RecordStore(Protocol):
    def claim(self, consumer: str, event_id: str) -> bool: ...

    def save(self, consumer: str, record: dict) -> None: ...

    def records(self, consumer: str) -> list[dict]: ...

    def count(self, consumer: str) -> int: ...


class MemoryRecordStore:
    """进程内记录表，只在未配置 Redis 的本地/测试运行中使用。"""

    def __init__(self) -> None:
        self._data: dict[str, dict[str, dict]] = {}

    def claim(self, consumer: str, event_id: str) -> bool:
        bucket = self._data.setdefault(consumer, {})
        if event_id in bucket:
            return False
        bucket[event_id] = {"status": "claimed"}
        return True

    def save(self, consumer: str, record: dict) -> None:
        self._data.setdefault(consumer, {})[record["event_id"]] = record

    def records(self, consumer: str) -> list[dict]:
        items = [item for item in self._data.get(consumer, {}).values() if item.get("status") != "claimed"]
        return sorted(items, key=lambda item: (item.get("handled_at") or "", item.get("event_id") or ""))

    def count(self, consumer: str) -> int:
        return len([item for item in self._data.get(consumer, {}).values() if item.get("status") != "claimed"])


class RedisRecordStore:
    """Redis hash 存储：字段 event_id，值是 JSON 记录；HSETNX 保证幂等领取。"""

    def __init__(self, client: redis.Redis, prefix: str, consumer: str) -> None:
        self.client = client
        self.key = f"{prefix}:records:{consumer}"

    def claim(self, consumer: str, event_id: str) -> bool:
        return bool(self.client.hsetnx(self.key, event_id, json.dumps({"status": "claimed"})))

    def save(self, consumer: str, record: dict) -> None:
        self.client.hset(self.key, record["event_id"], json.dumps(record, ensure_ascii=False))

    def records(self, consumer: str) -> list[dict]:
        items = [json.loads(raw) for raw in self.client.hvals(self.key)]
        items = [item for item in items if item.get("status") != "claimed"]
        return sorted(items, key=lambda item: (item.get("handled_at") or "", item.get("event_id") or ""))

    def count(self, consumer: str) -> int:
        return len(self.records(consumer))
