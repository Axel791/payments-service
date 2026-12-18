from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Request, Response

from payments_service.application.results import CreatePaymentResult

GET_PAYMENT_ROUTE = "get_payment_v1"
REPLAYED_HEADER = "Idempotent-Replayed"
ACCEPTED_HEADERS = {
    "Location": {
        "description": "Path to the current payment details.",
        "schema": {"type": "string", "format": "uri-reference"},
    },
    REPLAYED_HEADER: {
        "description": "Present only when the original receipt was replayed.",
        "schema": {"type": "boolean"},
    },
}


async def no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


def with_receipt_headers(
    create: Callable[..., Awaitable[CreatePaymentResult]],
) -> Callable[..., Awaitable[CreatePaymentResult]]:
    async def receipt_response(
        result: Annotated[CreatePaymentResult, Depends(create)],
        request: Request,
        response: Response,
    ) -> CreatePaymentResult:
        response.headers["Location"] = request.url_for(
            GET_PAYMENT_ROUTE, payment_id=result.payment_id
        ).path
        if result.replayed:
            response.headers[REPLAYED_HEADER] = str(result.replayed).lower()
        return result

    return receipt_response
