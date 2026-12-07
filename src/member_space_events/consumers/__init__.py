"""三个下游消费者：SOP 派发、房态更新、回款计划生成。"""

from .base import DomainEventConsumer, ProcessedRecord
from .payment_plan import PaymentPlanConsumer
from .room_status import RoomStatusConsumer
from .sop_dispatch import SopDispatchConsumer

__all__ = [
    "DomainEventConsumer",
    "PaymentPlanConsumer",
    "ProcessedRecord",
    "RoomStatusConsumer",
    "SopDispatchConsumer",
]
