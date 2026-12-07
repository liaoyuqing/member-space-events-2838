"""端到端：一次跑完生产→3 消费者→未知字段→死信→后续事件，断言 AC1–AC4。"""
from __future__ import annotations

import os

import pytest

from member_space_events.demo import main, run_scenarios
from member_space_events.transport import MemoryStreamTransport, RedisStreamTransport

REDIS_URL = (os.environ.get("EVENT_BUS_REDIS_URL") or "").strip()


def test_scenarios_satisfy_four_acceptance_criteria(capsys):
    transport = MemoryStreamTransport()
    report = run_scenarios(transport, "mse:test:e2e-memory")
    out = capsys.readouterr().out
    assert report["backend"] == "memory"
    assert report["produced"] == 7
    assert report["schema_passed"] == 7
    assert "[ok] contract.signed" in out
    assert set(report["per_consumer"]) == {"sop-dispatch", "room-status", "payment-plan"}
    assert {item["handled"] for item in report["per_consumer"].values()} == {1}
    assert {item["status"] for item in report["unknown"].values()} == {"handled"}
    assert all(len(item["ignored_fields"]) == 4 for item in report["unknown"].values())
    assert report["dead_letter"]["count"] == 3
    assert report["dead_letter"]["dlq_len"] == 3
    assert "org_id" in report["dead_letter"]["reason"]
    assert all(statuses == ["handled"] for statuses in report["follow_up"].values())
    assert report["pending_total"] == 0


@pytest.mark.skipif(not REDIS_URL, reason="未设置 EVENT_BUS_REDIS_URL，跳过真实 Redis 复跑")
def test_scenarios_on_real_redis_stream(capsys):
    transport = RedisStreamTransport.from_url(REDIS_URL)
    try:
        report = run_scenarios(transport, "mse:test:e2e-redis")
        out = capsys.readouterr().out
        assert report["backend"].startswith("redis ")
        assert report["produced"] == 7
        assert {item["handled"] for item in report["per_consumer"].values()} == {1}
        assert "stream_id=" in out
        assert report["pending_total"] == 0
    finally:
        transport.close()


def test_cli_writes_ac_log(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("EVENT_BUS_REDIS_URL", raising=False)
    log = tmp_path / "ac-states.log"
    code = main(["--ac-log", str(log), "--prefix", "mse:test:e2e-cli"])
    assert code == 0
    text = log.read_text(encoding="utf-8")
    for number in (1, 2, 3, 4):
        assert f"AC={number} " in text
    assert 'measured="7/7"' in text
    assert "dead=3 dlq=3" in text
