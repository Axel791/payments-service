from dataclasses import dataclass

from payments_service.domain.payment import PaymentData


@dataclass(frozen=True, slots=True, kw_only=True)
class CreatePayment:
    idempotency_key: str
    data: PaymentData
