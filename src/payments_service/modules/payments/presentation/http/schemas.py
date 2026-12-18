import json
import math
import re
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Never
from uuid import UUID

from pydantic import BaseModel, Field

from payments_service.modules.payments.domain.models import PaymentData, Status

# Streaming validation keeps the raw decimal token, so FastAPI cannot infer the body.
PAYMENT_BODY = {
    "required": True,
    "description": "Up to 64 KiB. Use a positive amount with up to 16 integer digits "
    "and two decimal places, without an exponent.",
    "content": {
        "application/json": {
            "schema": PaymentData.model_json_schema(),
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


class Problem(BaseModel):
    type: str
    title: str
    status: int
    code: str
    detail: str


def problem_responses(*statuses: int) -> dict[int | str, dict[str, Any]]:
    content = {"application/problem+json": {"schema": Problem.model_json_schema()}}
    return {status: {"content": content} for status in statuses}


class PaymentReceipt(BaseModel):
    payment_id: UUID
    status: Literal["pending"] = "pending"
    created_at: datetime


class PaymentDetails(BaseModel):
    payment_id: UUID = Field(validation_alias="id")
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    status: Status
    created_at: datetime
    processed_at: datetime | None


class _NumberToken(str):
    """Preserve the original decimal point and exponent until we know the field."""


def _reject_constant(_token: str) -> Never:
    raise ValueError("Non-finite JSON number")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return values


def _json_value(value: object, depth: int = 0) -> object:
    # Leave enough stack for JSONB encoding and subsequent HTTP serialization.
    if depth > 128:
        raise ValueError("JSON nesting is too deep")
    if isinstance(value, _NumberToken):
        number = float(value)
        if not math.isfinite(number) or Decimal(str(number)) != Decimal(value):
            raise ValueError("JSON number cannot round-trip")
        return number
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("NUL cannot be stored in PostgreSQL")
        value.encode("utf-8")  # Reject lone surrogates produced by JSON escapes.
    if isinstance(value, dict):
        return {_json_value(k): _json_value(v, depth + 1) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_value(item, depth + 1) for item in value]
    return value


def parse_payment(body: bytes) -> PaymentData:
    payload = json.loads(
        body.decode("utf-8"),
        parse_float=_NumberToken,
        parse_constant=_reject_constant,
        object_pairs_hook=_unique_object,
    )
    if not isinstance(payload, dict):
        raise ValueError("Expected a payment object")
    amount = payload.get("amount")
    if not isinstance(amount, str | int) or not re.fullmatch(
        r"[0-9]{1,16}(?:\.[0-9]{1,2})?", str(amount)
    ):
        raise ValueError("Invalid payment amount")
    payload["amount"] = Decimal(amount)
    return PaymentData.model_validate(_json_value(payload), strict=True)
