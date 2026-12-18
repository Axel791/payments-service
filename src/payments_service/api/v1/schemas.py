from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from payments_service.application.commands import CreatePayment
from payments_service.domain.payment import PaymentData
from payments_service.domain.types import Amount, Currency, Description, Status, WebhookUrl


class CreatePaymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    amount: Amount
    currency: Currency
    description: Description
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: WebhookUrl

    def to_command(self, key: str) -> CreatePayment:
        return CreatePayment(
            idempotency_key=key,
            data=PaymentData(
                amount=self.amount,
                currency=self.currency,
                description=self.description,
                metadata=self.metadata,
                webhook_url=self.webhook_url,
            ),
        )


# Streaming validation keeps the raw decimal token, so FastAPI cannot infer the body.
PAYMENT_BODY = {
    "required": True,
    "description": "Up to 64 KiB. Use a positive amount with up to 16 integer digits "
    "and two decimal places, without an exponent.",
    "content": {
        "application/json": {
            "schema": CreatePaymentRequest.model_json_schema(),
            "example": {
                "amount": "1490.00",
                "currency": "RUB",
                "description": "Order 4815",
                "metadata": {"order_id": "4815"},
                "webhook_url": "https://shop.example/hooks/payments",
            },
        }
    },
}


class PaymentReceipt(BaseModel):
    payment_id: UUID
    status: Literal["pending"]
    created_at: datetime


class PaymentDetails(BaseModel):
    payment_id: UUID
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    status: Status
    created_at: datetime
    processed_at: datetime | None
