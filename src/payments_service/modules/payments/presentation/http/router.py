from collections.abc import Awaitable, Callable
from decimal import DecimalException
from secrets import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.modules.payments.application.ports import WebhookValidator
from payments_service.modules.payments.domain.models import PaymentData
from payments_service.modules.payments.infrastructure.factory import build_payments
from payments_service.modules.payments.presentation.http.schemas import (
    PAYMENT_BODY,
    PaymentDetails,
    PaymentReceipt,
    parse_payment,
    problem_responses,
)

PAYMENTS = "/api/v1/payments"
MAX_BODY_BYTES = 64 * 1024
_API_KEY = APIKeyHeader(name="X-API-Key", scheme_name="ApiKey", auto_error=False)
IdempotencyKey = Annotated[
    str, Header(alias="Idempotency-Key", pattern=r"^[A-Za-z0-9._:-]{1,128}$")
]


def require_api_key(api_key: str) -> Callable[..., Awaitable[None]]:
    async def authenticate(request: Request, key: Annotated[str | None, Depends(_API_KEY)]) -> None:
        if (
            key is None
            or len(request.headers.getlist("X-API-Key")) != 1
            or not compare_digest(key.encode("latin-1"), api_key.encode())
        ):
            raise HTTPException(401, "A valid API key is required.", {"WWW-Authenticate": "APIKey"})

    return authenticate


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
    *, sessions: async_sessionmaker[AsyncSession], api_key: str, webhook_policy: WebhookValidator
) -> APIRouter:
    router = APIRouter(
        prefix=PAYMENTS,
        dependencies=[Depends(require_api_key(api_key))],
        responses=problem_responses(401, 422, 500, 503),
    )

    @router.post(
        "",
        status_code=202,
        responses=problem_responses(409, 413),
        openapi_extra={"requestBody": PAYMENT_BODY},
    )
    async def create_payment(
        request: Request, response: Response, idempotency_key: IdempotencyKey
    ) -> PaymentReceipt:
        if len(request.headers.getlist("Idempotency-Key")) != 1:
            raise HTTPException(422, "A single valid Idempotency-Key is required.")
        data = await _read_payment(request)
        async with sessions() as session:
            payments = build_payments(session, webhook_policy)
            payment, created = await payments.create(idempotency_key, data)
        response.headers["Location"] = f"{PAYMENTS}/{payment.id}"
        if not created:
            response.headers["Idempotent-Replayed"] = "true"
        return PaymentReceipt(payment_id=payment.id, created_at=payment.created_at)

    @router.get("/{payment_id}", responses=problem_responses(404))
    async def get_payment(payment_id: UUID, response: Response) -> PaymentDetails:
        async with sessions() as session:
            payment = await build_payments(session, webhook_policy).get(payment_id)
        response.headers["Cache-Control"] = "no-store"
        return PaymentDetails.model_validate(payment, from_attributes=True)

    return router
