import re
from decimal import DecimalException
from secrets import compare_digest
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.application.ports import Webhooks
from payments_service.modules.payments.domain.models import PaymentData
from payments_service.modules.payments.infrastructure.factory import build_payments
from payments_service.modules.payments.presentation.http.schemas import (
    PaymentDetails,
    PaymentReceipt,
    parse_payment,
)

PAYMENTS = "/api/v1/payments"
MAX_BODY_BYTES = 64 * 1024


async def _read_payment(request: Request) -> PaymentData:
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_BODY_BYTES:
            raise HTTPException(413, "Payment requests must not exceed 64 KiB.")
        body.extend(chunk)
    try:
        return parse_payment(bytes(body))
    except (ValueError, DecimalException, RecursionError) as exc:
        raise HTTPException(422, "Invalid payment data.") from exc


def build_router(
    *, sessions: async_sessionmaker[AsyncSession], api_key: str, webhooks: Webhooks
) -> APIRouter:
    async def require_api_key(request: Request) -> None:
        keys = request.headers.getlist("X-API-Key")
        if len(keys) != 1 or not compare_digest(keys[0].encode("latin-1"), api_key.encode()):
            raise HTTPException(401, "A valid API key is required.", {"WWW-Authenticate": "APIKey"})

    router = APIRouter(prefix=PAYMENTS, dependencies=[Depends(require_api_key)])

    @router.post("", status_code=202)
    async def create_payment(request: Request, response: Response) -> PaymentReceipt:
        keys = request.headers.getlist("Idempotency-Key")
        if len(keys) != 1 or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", keys[0]):
            raise HTTPException(422, "A single valid Idempotency-Key is required.")
        data = await _read_payment(request)
        async with sessions() as session:
            payments = build_payments(session, webhooks)
            payment, created = await payments.create(keys[0], data)
        response.headers["Location"] = f"{PAYMENTS}/{payment.id}"
        if not created:
            response.headers["Idempotent-Replayed"] = "true"
        return PaymentReceipt(payment_id=payment.id, created_at=payment.created_at)

    @router.get("/{payment_id}")
    async def get_payment(payment_id: UUID, response: Response) -> PaymentDetails:
        async with sessions() as session:
            payment = await build_payments(session, webhooks).get(payment_id)
        response.headers["Cache-Control"] = "no-store"
        return PaymentDetails.model_validate(payment, from_attributes=True)

    return router
