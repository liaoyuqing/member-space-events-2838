"""测试夹具：同一套用例在内存传输与真实 Redis Stream 上各跑一遍。"""
from __future__ import annotations

import os
import uuid

import pytest

from member_space_events import EventBus, MemoryStreamTransport, make_transport

REDIS_URL = (os.environ.get("EVENT_BUS_REDIS_URL") or "").strip()
BACKENDS = ["memory"] + (["redis"] if REDIS_URL else [])


@pytest.fixture(params=BACKENDS)
def backend(request):
    return request.param


def _drop_keys(transport, prefix: str) -> None:
    for key in transport.client.scan_iter(f"{prefix}:*"):
        transport.client.delete(key)


@pytest.fixture
def bus_factory(backend):
    opened = []

    def factory(prefix: str | None = None) -> EventBus:
        prefix = prefix or f"mse:test:{uuid.uuid4().hex[:10]}"
        if backend == "redis":
            transport = make_transport(REDIS_URL)
            _drop_keys(transport, prefix)
        else:
            transport = MemoryStreamTransport()
        bus = EventBus(transport, prefix=prefix)
        bus.backend = backend
        opened.append((transport, prefix))
        return bus

    yield factory
    for transport, prefix in opened:
        if backend == "redis":
            _drop_keys(transport, prefix)
        transport.close()


@pytest.fixture
def producer(bus_factory):
    from member_space_events.producers import BusinessEventProducer

    bus = bus_factory()
    return BusinessEventProducer(bus, org_id=ORG_ID, site_id=SITE_ID)


ORG_ID = "3f8a1c2e-5b7d-4e9f-8a1b-0c2d3e4f5a6b"
SITE_ID = "4a9b2d3f-6c8e-4f0a-9b2c-1d3e4f5a6b7c"
