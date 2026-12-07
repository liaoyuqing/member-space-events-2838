"""契约注册表：加载 contracts/events/*.schema.json，校验事件并列出未声明字段。"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterator

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource

CONTRACT_DIR = Path(__file__).resolve().parents[2] / "contracts" / "events"
ENVELOPE_ID = "urn:mse:events:envelope:v1"


class ContractError(ValueError):
    """事件不满足 v1 契约时抛出；violations 是可直接写进死信原因的文本。"""

    def __init__(self, event_type: str | None, violations: list[str]) -> None:
        self.event_type = event_type
        self.violations = violations
        super().__init__(f"{event_type}: " + "; ".join(violations))


def _pointer(path: Iterator[Any]) -> str:
    parts = [str(part) for part in path]
    return ".".join(parts) if parts else "envelope"


class ContractRegistry:
    """按事件类型索引契约；同一份 schema 既给生产方预检，也给消费方入站校验。"""

    def __init__(self, contract_dir: Path | str | None = None) -> None:
        self.contract_dir = Path(contract_dir or CONTRACT_DIR)
        self.schemas: dict[str, dict] = {}
        self.envelope_schema: dict = {}
        resources: list[tuple[str, dict]] = []
        for path in sorted(self.contract_dir.glob("*.schema.json")):
            schema = json.loads(path.read_text(encoding="utf-8"))
            resources.append((schema["$id"], schema))
            if path.name == "envelope.v1.schema.json":
                self.envelope_schema = schema
                continue
            event_type = schema["properties"]["event_type"]["const"]
            self.schemas[event_type] = schema
        registry = Registry()
        for uri, schema in resources:
            registry = registry.with_resource(uri, Resource.from_contents(schema))
        self._validators = {
            event_type: Draft202012Validator(schema, registry=registry, format_checker=FormatChecker())
            for event_type, schema in self.schemas.items()
        }

    def event_types(self) -> list[str]:
        return sorted(self.schemas)

    def validate(self, event: Any) -> list[str]:
        """返回违规列表；空列表表示通过。每条形如 "payload.term_months: 'twelve' is not of type 'integer'"。"""
        event_type = event.get("event_type") if isinstance(event, dict) else None
        validator = self._validators.get(event_type or "")
        if validator is None:
            return [f"event_type: 未注册的事件类型 {event_type!r}"]
        errors = sorted(validator.iter_errors(event), key=lambda error: (list(error.absolute_path), error.message))
        return [f"{_pointer(error.absolute_path)}: {error.message}" for error in errors]

    def validate_or_raise(self, event: Any) -> None:
        violations = self.validate(event)
        if violations:
            raise ContractError(event.get("event_type") if isinstance(event, dict) else None, violations)

    def unknown_fields(self, event: dict) -> list[str]:
        """v1 允许上游加字段：返回未在契约里声明的字段路径，消费方登记后忽略。"""
        schema = self.schemas[event["event_type"]]
        known_top = set(self.envelope_schema.get("properties", {})) | set(schema.get("properties", {}))
        unknown = [key for key in event if key not in known_top]
        payload_schema = schema.get("properties", {}).get("payload", {})
        known_payload = set(payload_schema.get("properties", {}))
        payload = event.get("payload") or {}
        unknown.extend(f"payload.{key}" for key in payload if key not in known_payload)
        return sorted(unknown)
