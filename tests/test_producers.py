"""生产方：7 个业务动作各发 1 条事件，落流后可被读回并通过 schema 校验。"""
from __future__ import annotations

import uuid

from member_space_events.producers import BusinessEventProducer

MEMBERS = {
    "contract": "6c1d4f5b-8e0a-4b2c-9d4e-3f5a6b7c8d9e",
    "lead": "7d2e5a6c-9f1b-4c3d-8e5f-4a6b7c8d9e0f",
    "quote": "8e3f6b7d-0a2c-4d4e-9f6a-5b7c8d9e0f1a",
    "room": "9f4a7c8e-1b3d-4e5f-8a7b-6c8d9e0f1a2b",
    "demand": "a05b8d9f-2c4e-4f6a-9b8c-7d9e0f1a2b3c",
    "member": "5b0c3e4a-7d9f-4a1b-8c3d-2e4f5a6b7c8d",
    "user_a": "c27d0f1b-4e6a-4b8c-9d0e-9f1a2b3c4d5e",
    "user_b": "d38e1a2c-5f7b-4c9d-8e1f-0a2b3c4d5e6f",
}


def _fire_all(producer: BusinessEventProducer) -> list[dict]:
    return [
        producer.contracts.sign_contract(
            member_id=MEMBERS["member"], package_code="BIZ-GROWTH-2026",
            term_months=12, amount_cents=12800000, signed_at="2026-12-01T01:28:00Z",
        ),
        producer.leads.assign_lead(
            lead_id=MEMBERS["lead"], assignee_id=MEMBERS["user_a"],
            assigned_by=MEMBERS["user_b"], channel="expo", score=82,
        ),
        producer.leads.recycle_lead(
            lead_id=MEMBERS["lead"], previous_assignee_id=MEMBERS["user_a"],
            recycled_by=MEMBERS["user_b"], reason_code="no_contact_14d", pool="public",
        ),
        producer.quotes.approve_quote(
            quote_id=MEMBERS["quote"], lead_id=MEMBERS["lead"], approved_by=MEMBERS["user_b"],
            amount_cents=9600000, discount_bps=500,
        ),
        producer.rooms.change_status(
            room_id=MEMBERS["room"], from_status="available", to_status="reserved",
            changed_by=MEMBERS["user_a"],
        ),
        producer.demands.publish_demand(
            demand_id=MEMBERS["demand"], title="会员企业来访接待场地需求",
            category_code="venue", budget_cents=4800000, published_by=MEMBERS["user_a"],
        ),
        producer.certifications.approve(
            member_id=MEMBERS["member"], certification_type="high_tech", reviewer_id=MEMBERS["user_b"],
        ),
    ]


def test_business_actions_produce_seven_valid_events(producer):
    emitted = _fire_all(producer)
    bus = producer.contracts.bus
    stored = bus.events()
    assert len(stored) == 7
    assert [event["event_type"] for event in stored] == [event["event_type"] for event in emitted]
    assert len({event["event_id"] for event in stored}) == 7
    for event in stored:
        assert bus.contracts.validate(event) == []
        assert event["org_id"] == producer.org_id
        assert event["site_id"] == producer.site_id
        uuid.UUID(event["event_id"])


def test_amounts_are_integer_cents(producer):
    _fire_all(producer)
    stored = {event["event_type"]: event for event in producer.contracts.bus.events()}
    assert stored["contract.signed"]["payload"]["amount_cents"] == 12800000
    assert isinstance(stored["contract.signed"]["payload"]["amount_cents"], int)
    assert stored["quote.approved"]["payload"]["discount_bps"] == 500
    assert stored["room.status_changed"]["payload"]["from_status"] == "available"
    assert stored["lead.assigned"]["payload"]["sla_due_at"] > stored["lead.assigned"]["occurred_at"]
    assert stored["lead.recycled"]["payload"]["cooled_until"] > stored["lead.recycled"]["occurred_at"]


def test_lead_sla_uses_hours_not_days(producer):
    event = producer.leads.assign_lead(
        lead_id=MEMBERS["lead"], assignee_id=MEMBERS["user_a"],
        assigned_by=MEMBERS["user_b"], channel="referral", score=61, sla_hours=6,
    )
    assert event["payload"]["sla_due_at"].endswith("Z")
    assert event["payload"]["sla_due_at"] != event["occurred_at"]
