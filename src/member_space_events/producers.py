"""生产方：业务动作先落库，再发领域事件。真实部署里由各业务服务调用对应方法。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from .bus import EventBus
from .envelope import build_envelope, utcnow_iso


def _shift(base_iso: str, *, days: int = 0, hours: int = 0) -> str:
    moment = datetime.fromisoformat(base_iso.replace("Z", "+00:00")) + timedelta(days=days, hours=hours)
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class _DomainService:
    name = "domain-service"

    def __init__(self, bus: EventBus, *, org_id: str, site_id: str | None) -> None:
        self.bus = bus
        self.org_id = org_id
        self.site_id = site_id

    def emit(self, event_type: str, payload: dict, *, occurred_at: str | None = None) -> dict:
        event = build_envelope(
            event_type=event_type,
            org_id=self.org_id,
            site_id=self.site_id,
            payload=payload,
            occurred_at=occurred_at,
        )
        self.bus.publish(event)
        return event


class ContractService(_DomainService):
    """S3-SOP / CRM 侧的合同服务；签约成功后发 contract.signed。"""

    name = "contract-service"

    def __init__(self, bus: EventBus, *, org_id: str, site_id: str | None) -> None:
        super().__init__(bus, org_id=org_id, site_id=site_id)
        self.contracts: dict[str, dict] = {}

    def sign_contract(
        self,
        *,
        member_id: str,
        package_code: str,
        term_months: int,
        amount_cents: int,
        currency: str = "CNY",
        signer_role: str = "legal_representative",
        signed_at: str | None = None,
    ) -> dict:
        contract_id = str(uuid4())
        signed_at = signed_at or utcnow_iso()
        payload = {
            "contract_id": contract_id,
            "member_id": member_id,
            "package_code": package_code,
            "signed_at": signed_at,
            "term_months": term_months,
            "amount_cents": amount_cents,
            "currency": currency,
            "signer_role": signer_role,
            "renewal_of": None,
        }
        self.contracts[contract_id] = {"contract_id": contract_id, "member_id": member_id, "status": "signed"}
        return self.emit("contract.signed", payload, occurred_at=signed_at)


class LeadService(_DomainService):
    """S3-SALES 线索池；分派与回收各发一条事件。"""

    name = "lead-service"

    def assign_lead(
        self,
        *,
        lead_id: str,
        assignee_id: str,
        assigned_by: str,
        channel: str,
        score: int,
        sla_hours: int = 24,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "lead_id": lead_id,
            "assignee_id": assignee_id,
            "assigned_by": assigned_by,
            "channel": channel,
            "score": score,
            "sla_due_at": _shift(now, hours=sla_hours),
        }
        return self.emit("lead.assigned", payload, occurred_at=now)

    def recycle_lead(
        self,
        *,
        lead_id: str,
        previous_assignee_id: str,
        recycled_by: str,
        reason_code: str,
        pool: str,
        cooled_days: int = 7,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "lead_id": lead_id,
            "previous_assignee_id": previous_assignee_id,
            "recycled_by": recycled_by,
            "reason_code": reason_code,
            "pool": pool,
            "cooled_until": _shift(now, days=cooled_days),
        }
        return self.emit("lead.recycled", payload, occurred_at=now)


class QuoteService(_DomainService):
    """报价审批；审批通过发 quote.approved。"""

    name = "quote-service"

    def approve_quote(
        self,
        *,
        quote_id: str,
        lead_id: str,
        approved_by: str,
        amount_cents: int,
        discount_bps: int,
        currency: str = "CNY",
        valid_days: int = 14,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "quote_id": quote_id,
            "lead_id": lead_id,
            "approved_by": approved_by,
            "amount_cents": amount_cents,
            "currency": currency,
            "discount_bps": discount_bps,
            "valid_until": _shift(now, days=valid_days),
        }
        return self.emit("quote.approved", payload, occurred_at=now)


class RoomService(_DomainService):
    """场地房态；每次状态变更发 room.status_changed。"""

    name = "room-service"

    def __init__(self, bus: EventBus, *, org_id: str, site_id: str | None) -> None:
        super().__init__(bus, org_id=org_id, site_id=site_id)
        self.rooms: dict[str, str] = {}

    def change_status(
        self,
        *,
        room_id: str,
        from_status: str,
        to_status: str,
        changed_by: str,
        booking_id: str | None = None,
        effective_at: str | None = None,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "room_id": room_id,
            "from_status": from_status,
            "to_status": to_status,
            "changed_by": changed_by,
            "booking_id": booking_id,
            "effective_at": effective_at or now,
        }
        self.rooms[room_id] = to_status
        return self.emit("room.status_changed", payload, occurred_at=now)


class DemandService(_DomainService):
    """资源对接；需求发布成功发 demand.published。"""

    name = "demand-service"

    def publish_demand(
        self,
        *,
        demand_id: str,
        title: str,
        category_code: str,
        budget_cents: int,
        published_by: str,
        currency: str = "CNY",
        expires_days: int = 17,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "demand_id": demand_id,
            "title": title,
            "category_code": category_code,
            "budget_cents": budget_cents,
            "currency": currency,
            "published_by": published_by,
            "expires_at": _shift(now, days=expires_days),
        }
        return self.emit("demand.published", payload, occurred_at=now)


class CertificationService(_DomainService):
    """资质认证；审核通过发 certification.approved（集团级事件，site_id 允许为空）。"""

    name = "certification-service"

    def approve(
        self,
        *,
        member_id: str,
        certification_type: str,
        reviewer_id: str,
        valid_years: int = 3,
    ) -> dict:
        now = utcnow_iso()
        payload = {
            "certification_id": str(uuid4()),
            "member_id": member_id,
            "certification_type": certification_type,
            "reviewer_id": reviewer_id,
            "valid_from": now,
            "valid_to": _shift(now, days=365 * valid_years),
        }
        return self.emit("certification.approved", payload, occurred_at=now)


class BusinessEventProducer:
    """生产方门面：一个实例装配 6 个业务服务，共 7 类领域事件。"""

    def __init__(self, bus: EventBus, *, org_id: str, site_id: str | None) -> None:
        self.org_id = org_id
        self.site_id = site_id
        self.contracts = ContractService(bus, org_id=org_id, site_id=site_id)
        self.leads = LeadService(bus, org_id=org_id, site_id=site_id)
        self.quotes = QuoteService(bus, org_id=org_id, site_id=site_id)
        self.rooms = RoomService(bus, org_id=org_id, site_id=site_id)
        self.demands = DemandService(bus, org_id=org_id, site_id=site_id)
        self.certifications = CertificationService(bus, org_id=org_id, site_id=site_id)
