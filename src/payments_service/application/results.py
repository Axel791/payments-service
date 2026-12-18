from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Self
from uuid import UUID

from payments_service.domain.payment import Payment
from payments_service.domain.types import Status


@dataclass(frozen=True, slots=True, kw_only=True)
class CreatePaymentResult:
    payment_id: UUID
    created_at: datetime
    replayed: bool
    status: Literal["pending"] = "pending"


@dataclass(frozen=True, slots=True, kw_only=True)
class PaymentDetailsResult:
    payment_id: UUID
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    status: Status
    created_at: datetime
    processed_at: datetime | None

    @classmethod
    def from_payment(cls, payment: Payment) -> Self:
        return cls(
            payment_id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            webhook_url=payment.webhook_url,
            status=payment.status,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
