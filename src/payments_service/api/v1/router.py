from uuid import UUID

from fastapi import APIRouter, Depends, status

from payments_service.api.dependencies import PaymentServiceDep
from payments_service.api.schemas import problem_responses
from payments_service.api.v1.responses import (
    ACCEPTED_HEADERS,
    GET_PAYMENT_ROUTE,
    no_store,
    with_receipt_headers,
)
from payments_service.api.v1.schemas import PAYMENT_BODY, PaymentDetails, PaymentReceipt
from payments_service.api.v1.validators import CreatePaymentBody
from payments_service.application.results import CreatePaymentResult, PaymentDetailsResult

router = APIRouter(
    prefix="/api/v1", tags=["payments"], responses=problem_responses(401, 422, 500, 503)
)


@router.post(
    "/payments",
    name="create_payment",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentReceipt,
    responses={202: {"headers": ACCEPTED_HEADERS}, **problem_responses(409, 413, 415)},
    openapi_extra={"requestBody": PAYMENT_BODY},
)
@with_receipt_headers
async def create_payment(
    command: CreatePaymentBody, service: PaymentServiceDep
) -> CreatePaymentResult:
    return await service.create(command)


@router.get(
    "/payments/{payment_id}",
    name=GET_PAYMENT_ROUTE,
    response_model=PaymentDetails,
    dependencies=[Depends(no_store)],
    responses=problem_responses(404),
)
async def get_payment(payment_id: UUID, service: PaymentServiceDep) -> PaymentDetailsResult:
    return await service.get(payment_id)
