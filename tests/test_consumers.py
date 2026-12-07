"""消费方：幂等处理、未知字段容忍、死信不阻塞、房态非法流转进死信。"""
from __future__ import annotations

import json
from pathlib import Path

from member_space_events.consumers import PaymentPlanConsumer, RoomStatusConsumer, SopDispatchConsumer
from member_space_events.consumers.payment_plan import build_installments
from member_space_events.envelope import build_envelope

SAMPLES = Path(__file__).resolve().parents[1] / "samples" / "events"
ORG_ID = "3f8a1c2e-5b7d-4e9f-8a1b-0c2d3e4f5a6b"
SITE_ID = "4a9b2d3f-6c8e-4f0a-9b2c-1d3e4f5a6b7c"
MEMBER_ID = "5b0c3e4a-7d9f-4a1b-8c3d-2e4f5a6b7c8d"
ROOM_ID = "9f4a7c8e-1b3d-4e5f-8a7b-6c8d9e0f1a2b"
USER_A = "c27d0f1b-4e6a-4b8c-9d0e-9f1a2b3c4d5e"

EXPECTED_UNKNOWN = ["payload.crm_ref", "payload.legacy_code", "source_system", "trace_id"]


def load(name: str) -> dict:
    return json.loads((SAMPLES / name).read_text(encoding="utf-8"))


def sign(bus) -> dict:
    from member_space_events.producers import BusinessEventProducer

    producer = BusinessEventProducer(bus, org_id=ORG_ID, site_id=SITE_ID)
    return producer.contracts.sign_contract(
        member_id=MEMBER_ID, package_code="BIZ-GROWTH-2026",
        term_months=12, amount_cents=12800000, signed_at="2026-12-01T01:28:00Z",
    )


def new_consumers(bus):
    return [SopDispatchConsumer(bus), RoomStatusConsumer(bus), PaymentPlanConsumer(bus)]


def test_contract_signed_handled_once_per_consumer(bus_factory):
    bus = bus_factory()
    event = sign(bus)
    consumers = new_consumers(bus)
    for consumer in consumers:
        assert consumer.drain() != []
        rows = consumer.records.records(consumer.name)
        matched = [row for row in rows if row["event_id"] == event["event_id"]]
        assert [row["status"] for row in matched] == ["handled"]
        assert bus.pending(consumer.group) == 0
    sop, room, plan = consumers
    sop_row = [row for row in sop.records.records(sop.name) if row["event_id"] == event["event_id"]][0]
    assert sop_row["result"]["template"] == "member-onboarding"
    room_row = [row for row in room.records.records(room.name) if row["event_id"] == event["event_id"]][0]
    assert room_row["result"]["status"] == "held"
    plan_row = [row for row in plan.records.records(plan.name) if row["event_id"] == event["event_id"]][0]
    assert len(plan_row["result"]["installments"]) == 4
    assert plan_row["result"]["total_cents"] == 12800000


def test_redelivery_is_duplicate_not_reprocessed(bus_factory):
    bus = bus_factory()
    event = sign(bus)
    consumers = new_consumers(bus)
    for consumer in consumers:
        consumer.drain()
    bus.inject_raw(event)
    for consumer in consumers:
        statuses = [record.status for record in consumer.drain()]
        assert statuses == ["duplicate"]
        rows = [row for row in consumer.records.records(consumer.name) if row["event_id"] == event["event_id"]]
        assert len(rows) == 1
        assert rows[0]["status"] == "handled"


def test_unknown_fields_are_ignored_and_logged(bus_factory):
    bus = bus_factory()
    event = load("08-contract.signed-unknown-fields.json")
    bus.publish(event)
    consumers = new_consumers(bus)
    for consumer in consumers:
        records = [record for record in consumer.drain() if record.event_id == event["event_id"]]
        assert [record.status for record in records] == ["handled"]
        assert records[0].ignored_fields == EXPECTED_UNKNOWN


def test_missing_org_id_goes_to_dead_letter_and_next_event_survives(bus_factory):
    bus = bus_factory()
    bad = load("09-contract.signed-missing-org-id.json")
    bus.inject_raw(bad)
    consumers = new_consumers(bus)
    for consumer in consumers:
        records = consumer.drain()
        assert [record.status for record in records] == ["dead_lettered"]
        assert "org_id" in records[0].reason
    dead = bus.dead_letters()
    assert len(dead) == 3
    assert {item["consumer"] for item in dead} == {"sop-dispatch", "room-status", "payment-plan"}
    assert all(item["reason"].strip() for item in dead)
    assert all(item["event_id"] == bad["event_id"] for item in dead)

    follow_up = sign(bus)
    for consumer in consumers:
        records = consumer.drain()
        assert [record.status for record in records] == ["handled"]
        assert records[0].event_id == follow_up["event_id"]
        assert bus.pending(consumer.group) == 0


def test_invalid_room_transition_lands_in_dead_letter(bus_factory):
    bus = bus_factory()
    event = build_envelope(
        event_type="room.status_changed",
        org_id=ORG_ID,
        site_id=SITE_ID,
        payload={
            "room_id": ROOM_ID,
            "from_status": "available",
            "to_status": "cleaning",
            "changed_by": USER_A,
            "booking_id": None,
            "effective_at": "2026-12-03T01:00:00Z",
        },
    )
    bus.publish(event)
    room = RoomStatusConsumer(bus)
    records = room.drain()
    assert [record.status for record in records] == ["failed"]
    assert records[0].reason.startswith("handler: ValueError: 非法房态流转")
    dead = bus.dead_letters()
    assert len(dead) == 1
    assert dead[0]["consumer"] == "room-status"
    assert "available -> cleaning" in dead[0]["reason"]


def test_installments_split_by_quarter_and_keep_total():
    plan = build_installments(12800000, 12, "2026-12-01T01:28:00Z")
    assert [item["amount_cents"] for item in plan] == [3200000, 3200000, 3200000, 3200000]
    assert [item["due_at"] for item in plan] == [
        "2026-12-01T01:28:00Z",
        "2027-03-01T01:28:00Z",
        "2027-06-01T01:28:00Z",
        "2027-09-01T01:28:00Z",
    ]
    odd = build_installments(10000001, 13, "2026-11-30T01:28:00Z")
    assert len(odd) == 5
    assert odd[0]["amount_cents"] == 2000001
    assert sum(item["amount_cents"] for item in odd) == 10000001
    assert odd[1]["due_at"] == "2027-02-28T01:28:00Z"
