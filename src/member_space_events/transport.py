"""事件传输：生产用 Redis Stream，测试可用内存实现；两者接口一致。"""
from __future__ import annotations

import itertools
import threading
from typing import Protocol

import redis

from .records import MemoryRecordStore, RecordStore, RedisRecordStore


class StreamTransport(Protocol):
    def add(self, stream: str, fields: dict[str, str], *, maxlen: int | None = None) -> str: ...

    def ensure_group(self, stream: str, group: str) -> None: ...

    def read_group(
        self, stream: str, group: str, consumer: str, *, count: int, block_ms: int
    ) -> list[tuple[str, dict[str, str]]]: ...

    def ack(self, stream: str, group: str, message_id: str) -> int: ...

    def pending(self, stream: str, group: str) -> int: ...

    def length(self, stream: str) -> int: ...

    def range(self, stream: str) -> list[tuple[str, dict[str, str]]]: ...

    def create_record_store(self, prefix: str, consumer: str) -> RecordStore: ...

    def close(self) -> None: ...


class RedisStreamTransport:
    """Redis Stream 传输：XADD 发布，XREADGROUP 消费，XACK 确认，XPENDING 观测积压。"""

    def __init__(self, client: redis.Redis) -> None:
        self.client = client

    @classmethod
    def from_url(cls, url: str) -> "RedisStreamTransport":
        return cls(redis.Redis.from_url(url, decode_responses=True))

    def add(self, stream: str, fields: dict[str, str], *, maxlen: int | None = None) -> str:
        if maxlen is None:
            return str(self.client.xadd(stream, fields))
        return str(self.client.xadd(stream, fields, maxlen=maxlen, approximate=True))

    def ensure_group(self, stream: str, group: str) -> None:
        try:
            self.client.xgroup_create(stream, group, id="0", mkstream=True)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def read_group(
        self, stream: str, group: str, consumer: str, *, count: int, block_ms: int
    ) -> list[tuple[str, dict[str, str]]]:
        response = self.client.xreadgroup(group, consumer, {stream: ">"}, count=count, block=block_ms)
        if not response:
            return []
        return [(message_id, dict(fields)) for _, entries in response for message_id, fields in entries]

    def ack(self, stream: str, group: str, message_id: str) -> int:
        return int(self.client.xack(stream, group, message_id))

    def pending(self, stream: str, group: str) -> int:
        summary = self.client.xpending(stream, group)
        return int(summary["pending"]) if isinstance(summary, dict) else int(summary)

    def length(self, stream: str) -> int:
        return int(self.client.xlen(stream))

    def range(self, stream: str) -> list[tuple[str, dict[str, str]]]:
        return [(message_id, dict(fields)) for message_id, fields in self.client.xrange(stream)]

    def create_record_store(self, prefix: str, consumer: str) -> RecordStore:
        return RedisRecordStore(self.client, prefix, consumer)

    def close(self) -> None:
        self.client.close()


class MemoryStreamTransport:
    """内存实现，语义对齐 Redis Stream 的“消费组游标 + pending + ack”，仅用于无外部服务的复跑。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self._groups: dict[tuple[str, str], dict] = {}
        self._stores: dict[tuple[str, str], MemoryRecordStore] = {}
        self._sequence = itertools.count(1)

    def add(self, stream: str, fields: dict[str, str], *, maxlen: int | None = None) -> str:
        with self._lock:
            message_id = f"{next(self._sequence)}-0"
            entries = self._streams.setdefault(stream, [])
            entries.append((message_id, dict(fields)))
            if maxlen is not None and len(entries) > maxlen:
                del entries[: len(entries) - maxlen]
            return message_id

    def ensure_group(self, stream: str, group: str) -> None:
        with self._lock:
            self._groups.setdefault((stream, group), {"cursor": 0, "pending": {}})

    def read_group(
        self, stream: str, group: str, consumer: str, *, count: int, block_ms: int
    ) -> list[tuple[str, dict[str, str]]]:
        with self._lock:
            state = self._groups.setdefault((stream, group), {"cursor": 0, "pending": {}})
            entries = self._streams.get(stream, [])[state["cursor"] : state["cursor"] + count]
            state["cursor"] += len(entries)
            for message_id, _ in entries:
                state["pending"][message_id] = consumer
            return [(message_id, dict(fields)) for message_id, fields in entries]

    def ack(self, stream: str, group: str, message_id: str) -> int:
        with self._lock:
            state = self._groups.setdefault((stream, group), {"cursor": 0, "pending": {}})
            return 1 if state["pending"].pop(message_id, None) is not None else 0

    def pending(self, stream: str, group: str) -> int:
        with self._lock:
            state = self._groups.setdefault((stream, group), {"cursor": 0, "pending": {}})
            return len(state["pending"])

    def length(self, stream: str) -> int:
        return len(self._streams.get(stream, []))

    def range(self, stream: str) -> list[tuple[str, dict[str, str]]]:
        return [(message_id, dict(fields)) for message_id, fields in self._streams.get(stream, [])]

    def create_record_store(self, prefix: str, consumer: str) -> RecordStore:
        with self._lock:
            return self._stores.setdefault((prefix, consumer), MemoryRecordStore())

    def close(self) -> None:
        return None


def make_transport(redis_url: str | None = None) -> StreamTransport:
    """有 EVENT_BUS_REDIS_URL 时用 Redis Stream，否则退回内存实现便于本地复跑。"""
    if redis_url:
        return RedisStreamTransport.from_url(redis_url)
    return MemoryStreamTransport()
