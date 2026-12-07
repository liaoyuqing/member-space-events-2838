"""契约层：7 类 v1 事件 schema、信封必填字段、类型错误路径、未知字段登记。"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from member_space_events import ContractError, ContractRegistry

SAMPLES = Path(__file__).resolve().parents[1] / "samples" / "events"
EVENT_TYPES = [
    "certification.approved",
    "contract.signed",
    "demand.published",
    "lead.assigned",
    "lead.recycled",
    "quote.approved",
    "room.status_changed",
]


def load(name: str) -> dict:
    return json.loads((SAMPLES / name).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def registry() -> ContractRegistry:
    return ContractRegistry()


def test_seven_event_contracts_registered(registry):
    assert registry.event_types() == EVENT_TYPES
    for event_type in EVENT_TYPES:
        schema = registry.schemas[event_type]
        assert schema["$id"] == f"urn:mse:events:{event_type}:v1"
        assert schema["properties"]["event_type"]["const"] == event_type


def test_envelope_has_seven_fixed_fields(registry):
    expected = {"event_id", "event_type", "version", "occurred_at", "org_id", "site_id", "payload"}
    assert set(registry.envelope_schema["required"]) == expected
    assert set(registry.envelope_schema["properties"]) == expected


@pytest.mark.parametrize("name", [path.name for path in sorted(SAMPLES.glob("0[1-7]-*.json"))])
def test_each_event_type_validates_against_its_schema(registry, name):
    event = load(name)
    assert registry.validate(event) == []
    assert event["event_type"] in registry.event_types()
    assert event["version"] == 1
    assert event["occurred_at"].endswith("Z")
    assert event["event_id"] == str(event["event_id"])


def test_seven_samples_cover_seven_distinct_types(registry):
    covered = {load(path.name)["event_type"] for path in sorted(SAMPLES.glob("0[1-7]-*.json"))}
    assert covered == set(registry.event_types())


def test_missing_org_id_reports_envelope_path(registry):
    violations = registry.validate(load("09-contract.signed-missing-org-id.json"))
    assert any(item.startswith("envelope: ") and "org_id" in item for item in violations)


def test_wrong_payload_type_reports_field_path(registry):
    violations = registry.validate(load("10-contract.signed-bad-term.json"))
    assert any(item.startswith("payload.term_months: ") and "integer" in item for item in violations)


def test_unknown_fields_are_listed_not_rejected(registry):
    event = load("08-contract.signed-unknown-fields.json")
    assert registry.validate(event) == []
    assert registry.unknown_fields(event) == [
        "payload.crm_ref",
        "payload.legacy_code",
        "source_system",
        "trace_id",
    ]


def test_unknown_event_type_is_rejected(registry):
    violations = registry.validate({"event_type": "invoice.issued", "version": 1})
    assert violations == ["event_type: 未注册的事件类型 'invoice.issued'"]


def test_publish_refuses_invalid_event(bus_factory):
    bus = bus_factory()
    with pytest.raises(ContractError) as excinfo:
        bus.publish(load("09-contract.signed-missing-org-id.json"))
    assert "org_id" in str(excinfo.value)
    assert bus.transport.length(bus.stream) == 0
