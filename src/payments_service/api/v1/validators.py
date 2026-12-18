import json
import math
import re
from decimal import Decimal, DecimalException
from typing import Annotated, Never

from fastapi import Depends, Header, HTTPException, Request

from payments_service.api.v1.schemas import CreatePaymentRequest
from payments_service.application.commands import CreatePayment
from payments_service.utils.json import reject_duplicate_keys

MAX_BODY_BYTES = 64 * 1024
IDEMPOTENCY_KEY = "Idempotency-Key"
IdempotencyKey = Annotated[str, Header(alias=IDEMPOTENCY_KEY, pattern=r"^[A-Za-z0-9._:-]{1,128}$")]


class _NumberToken(str):
    """Preserve the original decimal point and exponent until we know the field."""


def _reject_constant(_token: str) -> Never:
    raise ValueError("Non-finite JSON number")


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


def parse_payment(body: bytes) -> CreatePaymentRequest:
    payload = json.loads(
        body.decode("utf-8"),
        parse_float=_NumberToken,
        parse_constant=_reject_constant,
        object_pairs_hook=reject_duplicate_keys,
    )
    if not isinstance(payload, dict):
        raise ValueError("Expected a payment object")
    amount = payload.get("amount")
    if not isinstance(amount, str | int) or not re.fullmatch(
        r"[0-9]{1,16}(?:\.[0-9]{1,2})?", str(amount)
    ):
        raise ValueError("Invalid payment amount")
    payload["amount"] = Decimal(amount)
    return CreatePaymentRequest.model_validate(_json_value(payload))


async def read_create_payment(request: Request, idempotency_key: IdempotencyKey) -> CreatePayment:
    if len(request.headers.getlist(IDEMPOTENCY_KEY)) != 1:
        raise HTTPException(422, "A single valid Idempotency-Key is required.")
    content_types = request.headers.getlist("Content-Type")
    if len(content_types) > 1 or (
        content_types and content_types[0].partition(";")[0].strip().lower() != "application/json"
    ):
        raise HTTPException(415, "Use a single application/json Content-Type.")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY_BYTES:
            raise HTTPException(413, "Payment requests must not exceed 64 KiB.")
        body.extend(chunk)
    try:
        return parse_payment(bytes(body)).to_command(idempotency_key)
    except (ValueError, DecimalException, RecursionError) as exc:
        raise HTTPException(422, "Invalid payment data.") from exc


CreatePaymentBody = Annotated[CreatePayment, Depends(read_create_payment)]
