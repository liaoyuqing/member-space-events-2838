"""演示与运行报告：7 类事件生产 → 3 个消费者处理 → 未知字段与死信场景。

用法：
    python -m member_space_events.demo                       # 内存传输，无外部依赖
    EVENT_BUS_REDIS_URL=... python -m member_space_events.demo --ac-log docs/checks/ac-states.log
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from .bus import EventBus
from .consumers import PaymentPlanConsumer, RoomStatusConsumer, SopDispatchConsumer
from .contracts import ContractRegistry
from .producers import BusinessEventProducer
from .transport import MemoryStreamTransport, RedisStreamTransport, make_transport

ORG_ID = "3f8a1c2e-5b7d-4e9f-8a1b-0c2d3e4f5a6b"
SITE_ID = "4a9b2d3f-6c8e-4f0a-9b2c-1d3e4f5a6b7c"
MEMBER_ID = "5b0c3e4a-7d9f-4a1b-8c3d-2e4f5a6b7c8d"
LEAD_ID = "7d2e5a6c-9f1b-4c3d-8e5f-4a6b7c8d9e0f"
QUOTE_ID = "8e3f6b7d-0a2c-4d4e-9f6a-5b7c8d9e0f1a"
ROOM_ID = "9f4a7c8e-1b3d-4e5f-8a7b-6c8d9e0f1a2b"
DEMAND_ID = "a05b8d9f-2c4e-4f6a-9b8c-7d9e0f1a2b3c"
USER_A = "c27d0f1b-4e6a-4b8c-9d0e-9f1a2b3c4d5e"
USER_B = "d38e1a2c-5f7b-4c9d-8e1f-0a2b3c4d5e6f"

SAMPLES = Path(__file__).resolve().parents[2] / "samples" / "events"


def _produce_all(producer: BusinessEventProducer) -> list[dict]:
    events = [
        producer.contracts.sign_contract(
            member_id=MEMBER_ID, package_code="BIZ-GROWTH-2026",
            term_months=12, amount_cents=12800000, signed_at="2026-12-01T01:28:00Z",
        ),
        producer.leads.assign_lead(
            lead_id=LEAD_ID, assignee_id=USER_A, assigned_by=USER_B, channel="expo", score=82,
        ),
        producer.leads.recycle_lead(
            lead_id=LEAD_ID, previous_assignee_id=USER_A, recycled_by=USER_B,
            reason_code="no_contact_14d", pool="public",
        ),
        producer.quotes.approve_quote(
            quote_id=QUOTE_ID, lead_id=LEAD_ID, approved_by=USER_B,
            amount_cents=9600000, discount_bps=500,
        ),
        producer.rooms.change_status(
            room_id=ROOM_ID, from_status="available", to_status="reserved", changed_by=USER_A,
        ),
        producer.demands.publish_demand(
            demand_id=DEMAND_ID, title="会员企业来访接待场地需求",
            category_code="venue", budget_cents=4800000, published_by=USER_A,
        ),
        producer.certifications.approve(
            member_id=MEMBER_ID, certification_type="high_tech", reviewer_id=USER_B,
        ),
    ]
    return events


def run_scenarios(transport, prefix: str) -> dict:
    registry = ContractRegistry()
    bus = EventBus(transport, prefix=prefix, contracts=registry)
    backend = "memory"
    if isinstance(transport, RedisStreamTransport):
        backend = f"redis {transport.client.info('server').get('redis_version')}"
    if isinstance(transport, RedisStreamTransport):
        for key in transport.client.scan_iter(f"{prefix}:*"):
            transport.client.delete(key)
    print(f"backend={backend} prefix={prefix}")

    producer = BusinessEventProducer(bus, org_id=ORG_ID, site_id=SITE_ID)
    events = _produce_all(producer)
    print("== 1. 生产方：业务动作 → 事件总线 ==")
    for event, (message_id, _) in zip(events, bus.transport.range(bus.stream)):
        violations = registry.validate(event)
        print(f"[{'ok' if not violations else 'FAIL'}] {event['event_type']:<24} event_id={event['event_id'][:8]} stream_id={message_id} schema={'pass' if not violations else violations}")
    stored = bus.events()
    stored_types = sorted(item["event_type"] for item in stored)
    expected_types = sorted(registry.event_types())
    print(f"stream_len={len(stored)} types_match={stored_types == expected_types}")

    consumers = [SopDispatchConsumer(bus), RoomStatusConsumer(bus), PaymentPlanConsumer(bus)]
    print("== 2. 消费方：签约事件被 3 个消费者各处理一次 ==")
    for consumer in consumers:
        consumer.drain()
    contract_event_id = events[0]["event_id"]
    per_consumer = {}
    for consumer in consumers:
        rows = consumer.records.records(consumer.name)
        matched = [row for row in rows if row["event_id"] == contract_event_id and row["status"] == "handled"]
        per_consumer[consumer.name] = {"handled": len(matched), "records": len(rows)}
        print(f"consumer={consumer.name:<14} contract.signed_handled={len(matched)} records={len(rows)} pending={bus.pending(consumer.group)}")

    print("== 3. 未知字段：v1 消费者忽略并登记 ==")
    bus.publish(json.loads((SAMPLES / "08-contract.signed-unknown-fields.json").read_text(encoding="utf-8")))
    unknown_status = {}
    for consumer in consumers:
        processed = consumer.drain()
        row = [item for item in processed if item.status in {"handled", "ignored"}][0]
        unknown_status[consumer.name] = {"status": row.status, "ignored_fields": row.ignored_fields}
        print(f"consumer={consumer.name:<14} status={row.status} ignored_fields={row.ignored_fields}")

    print("== 4. 死信：缺少 org_id 的事件不阻塞后续事件 ==")
    bus.inject_raw(json.loads((SAMPLES / "09-contract.signed-missing-org-id.json").read_text(encoding="utf-8")))
    bad_records = []
    for consumer in consumers:
        bad_records.extend(consumer.drain())
    dead = [item for item in bad_records if item.status == "dead_lettered"]
    dead_letters = bus.dead_letters()
    print(f"dead_lettered={len(dead)} reason={dead[0].reason if dead else ''}")
    print(f"dlq_len={len(dead_letters)} dlq_reason={dead_letters[0]['reason'] if dead_letters else ''}")

    follow_up = producer.contracts.sign_contract(
        member_id=MEMBER_ID, package_code="BIZ-STARTER-2026", term_months=6, amount_cents=3600000,
    )
    follow_status = {}
    for consumer in consumers:
        processed = consumer.drain()
        follow_status[consumer.name] = [item.status for item in processed]
    print(f"follow_up_event={follow_up['event_id'][:8]} consumer_status={follow_status}")

    pending_total = sum(bus.pending(consumer.group) for consumer in consumers)
    print(f"pending_total={pending_total} dlq_total={len(bus.dead_letters())}")

    report = {
        "backend": backend,
        "produced": len(stored),
        "schema_passed": len([item for item in stored if not registry.validate(item)]),
        "contract_event_id": contract_event_id,
        "per_consumer": per_consumer,
        "unknown": unknown_status,
        "dead_letter": {
            "count": len(dead),
            "reason": dead[0].reason if dead else "",
            "dlq_len": len(dead_letters),
        },
        "follow_up": follow_status,
        "pending_total": pending_total,
    }
    return report


def write_ac_log(report: dict, path: Path) -> None:
    lines = [
        "# AC 状态日志：由 python -m member_space_events.demo --ac-log 现场生成",
        f'backend={report["backend"]} produced={report["produced"]} schema_passed={report["schema_passed"]}',
        f'AC=1 item="7 类事件 schema 与生产方用例" expected="7/7 通过" measured="{report["schema_passed"]}/{report["produced"]}" evidence="docs/run-report.md"',
        f'AC=2 item="contract.signed 被 3 个消费者各处理 1 次" expected="每个消费者 1 条 handled 记录" measured="{ {k: v["handled"] for k, v in report["per_consumer"].items()} }" evidence="docs/run-report.md"',
        f'AC=3 item="带未知字段的事件被正常处理" expected="3 个消费者均 handled 且登记忽略字段" measured="{ {k: v["status"] for k, v in report["unknown"].items()} }" evidence="docs/run-report.md"',
        f'AC=4 item="缺少 org_id 进入死信且后续事件照常处理" expected="每个消费者各 1 条死信、原因非空、后续事件 handled" measured="dead={report["dead_letter"]["count"]} dlq={report["dead_letter"]["dlq_len"]} follow_up={report["follow_up"]} pending={report["pending_total"]}" evidence="docs/run-report.md"',
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"ac_log={path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="会员空间领域事件演示")
    parser.add_argument("--ac-log", type=Path, default=None, help="把 AC 状态日志写入指定路径")
    parser.add_argument("--prefix", default="mse:demo", help="Redis key 前缀，避免与其它环境冲突")
    args = parser.parse_args(argv)
    url = (os.environ.get("EVENT_BUS_REDIS_URL") or "").strip() or None
    transport = make_transport(url)
    try:
        report = run_scenarios(transport, args.prefix)
        if args.ac_log:
            write_ac_log(report, args.ac_log)
    finally:
        transport.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
