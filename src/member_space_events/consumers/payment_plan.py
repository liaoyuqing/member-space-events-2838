"""回款计划消费者：签约后按季度生成回款计划，报价通过后登记报价额度。"""
from __future__ import annotations

import calendar
from datetime import datetime, timezone

from .base import DomainEventConsumer


def _add_months(base_iso: str, months: int) -> str:
    moment = datetime.fromisoformat(base_iso.replace("Z", "+00:00"))
    month_index = moment.month - 1 + months
    year = moment.year + month_index // 12
    month = month_index % 12 + 1
    day = min(moment.day, calendar.monthrange(year, month)[1])
    shifted = moment.replace(year=year, month=month, day=day)
    return shifted.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def build_installments(amount_cents: int, term_months: int, signed_at: str) -> list[dict]:
    """按季度拆分，首期承担余数，保证各期合计等于合同金额。"""
    count = max(1, (term_months + 2) // 3)
    base = amount_cents // count
    remainder = amount_cents - base * count
    return [
        {
            "seq": index + 1,
            "amount_cents": base + (remainder if index == 0 else 0),
            "due_at": _add_months(signed_at, 3 * index),
        }
        for index in range(count)
    ]


class PaymentPlanConsumer(DomainEventConsumer):
    name = "payment-plan"
    handles = frozenset({"contract.signed", "quote.approved"})

    def __init__(self, bus, *, group: str | None = None) -> None:
        super().__init__(bus, group=group)
        self.plans: dict[str, list[dict]] = {}
        self.quotes: dict[str, int] = {}

    def handle(self, event: dict) -> dict:
        if event["event_type"] == "quote.approved":
            payload = event["payload"]
            self.quotes[payload["quote_id"]] = payload["amount_cents"]
            return {"quote_id": payload["quote_id"], "amount_cents": payload["amount_cents"], "status": "recorded"}
        payload = event["payload"]
        installments = build_installments(payload["amount_cents"], payload["term_months"], payload["signed_at"])
        plan_id = f"plan-{event['event_id'][:8]}"
        self.plans[plan_id] = installments
        return {
            "plan_id": plan_id,
            "installments": installments,
            "total_cents": sum(item["amount_cents"] for item in installments),
        }
