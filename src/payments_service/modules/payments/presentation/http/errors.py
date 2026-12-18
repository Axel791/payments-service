import logging
from collections.abc import Mapping

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from payments_service.modules.payments.domain.errors import (
    IdempotencyConflict,
    InvalidWebhook,
    PaymentNotFound,
)
from payments_service.modules.payments.infrastructure.postgres.errors import (
    DATABASE_ERRORS,
    is_transient,
)
from payments_service.modules.payments.presentation.http.schemas import Problem

logger = logging.getLogger(__name__)


def _problem(
    status: int,
    code: str,
    detail: str,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        media_type="application/problem+json",
        headers={"Cache-Control": "no-store", **(headers or {})},
        content=Problem(
            type="/problems/" + code.lower().replace("_", "-"),
            title=code.replace("_", " ").capitalize(),
            status=status,
            code=code,
            detail=detail,
        ).model_dump(),
    )


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(IdempotencyConflict)
    async def conflict(_request: Request, _exc: IdempotencyConflict) -> JSONResponse:
        return _problem(
            409, "IDEMPOTENCY_CONFLICT", "This key was used with different payment data."
        )

    @app.exception_handler(PaymentNotFound)
    async def not_found(_request: Request, _exc: PaymentNotFound) -> JSONResponse:
        return _problem(404, "PAYMENT_NOT_FOUND", "Payment not found.")

    @app.exception_handler(InvalidWebhook)
    async def invalid_webhook(_request: Request, _exc: InvalidWebhook) -> JSONResponse:
        return _problem(422, "INVALID_WEBHOOK", "This webhook URL is not allowed.")

    @app.exception_handler(RequestValidationError)
    async def invalid_input(_request: Request, _exc: RequestValidationError) -> JSONResponse:
        return _problem(422, "VALIDATION_ERROR", "Request validation failed.")

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        codes = {401: "UNAUTHORIZED", 413: "PAYLOAD_TOO_LARGE", 422: "VALIDATION_ERROR"}
        code = codes.get(exc.status_code, f"HTTP_{exc.status_code}")
        return _problem(exc.status_code, code, str(exc.detail), exc.headers)

    @app.exception_handler(Exception)
    async def internal_error(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Request failed (%s)", type(exc).__name__)
        return _problem(500, "INTERNAL_ERROR", "Internal server error.")

    async def database_error(request: Request, exc: Exception) -> JSONResponse:
        if not is_transient(exc):
            return await internal_error(request, exc)
        logger.warning("Database unavailable (%s)", type(exc).__name__)
        return _problem(503, "DATABASE_UNAVAILABLE", "Retry later.", {"Retry-After": "1"})

    for error_type in DATABASE_ERRORS:
        app.add_exception_handler(error_type, database_error)
