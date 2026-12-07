"""SOP 派发消费者：对接 S3-SOP 引擎（本仓库用内存桩，README 标明对接点）。"""
from __future__ import annotations

from .base import DomainEventConsumer


class SopDispatchConsumer(DomainEventConsumer):
    name = "sop-dispatch"
    handles = frozenset({"contract.signed", "certification.approved", "demand.published"})

    def __init__(self, bus, *, group: str | None = None) -> None:
        super().__init__(bus, group=group)
        self.sop_calls: list[dict] = []

    def handle(self, event: dict) -> dict:
        event_type = event["event_type"]
        if event_type == "contract.signed":
            template = "member-onboarding"
            steps = ["建立会员档案", "分配客户成功经理", "生成入驻与场地清单"]
        elif event_type == "certification.approved":
            template = "certification-compliance"
            steps = ["登记资质有效期", "触发合规复核", "更新对外介绍素材"]
        else:
            template = "demand-matching"
            steps = ["抽取需求标签", "匹配会员能力库", "生成对接任务"]
        call = {
            "sop_id": f"sop-{event['event_id'][:8]}",
            "template": template,
            "source_event": event["event_id"],
            "steps": steps,
        }
        self.sop_calls.append(call)
        return {"sop_id": call["sop_id"], "template": template, "steps": steps}
