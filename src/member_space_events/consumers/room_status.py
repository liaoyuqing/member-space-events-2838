"""房态消费者：处理房态变更，并在签约后为会员占房（对接房态表，内存桩）。"""
from __future__ import annotations

from .base import DomainEventConsumer

ALLOWED_TRANSITIONS = frozenset({
    ("available", "reserved"),
    ("reserved", "available"),
    ("reserved", "occupied"),
    ("occupied", "cleaning"),
    ("cleaning", "available"),
    ("available", "maintenance"),
    ("maintenance", "available"),
})


class RoomStatusConsumer(DomainEventConsumer):
    name = "room-status"
    handles = frozenset({"room.status_changed", "contract.signed"})

    def __init__(self, bus, *, group: str | None = None) -> None:
        super().__init__(bus, group=group)
        self.room_state: dict[str, str] = {}
        self.holds: dict[str, dict] = {}

    def handle(self, event: dict) -> dict:
        if event["event_type"] == "contract.signed":
            return self._hold_room(event)
        return self._apply_transition(event)

    def _hold_room(self, event: dict) -> dict:
        payload = event["payload"]
        if event["site_id"] is None:
            return {"hold_id": None, "status": "deferred", "note": "集团级签约无 site_id，不占房"}
        hold_id = f"hold-{event['event_id'][:8]}"
        self.holds[hold_id] = {
            "member_id": payload["member_id"],
            "contract_id": payload["contract_id"],
            "site_id": event["site_id"],
        }
        return {"hold_id": hold_id, "site_id": event["site_id"], "status": "held"}

    def _apply_transition(self, event: dict) -> dict:
        payload = event["payload"]
        transition = (payload["from_status"], payload["to_status"])
        if transition not in ALLOWED_TRANSITIONS:
            raise ValueError(f"非法房态流转 {payload['from_status']} -> {payload['to_status']}")
        self.room_state[payload["room_id"]] = payload["to_status"]
        return {
            "room_id": payload["room_id"],
            "from_status": payload["from_status"],
            "to_status": payload["to_status"],
            "booking_id": payload.get("booking_id"),
        }
