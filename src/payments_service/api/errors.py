import logging
from collections.abc import Mapping

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from payments_service.api.schemas import Problem
from payments_service.application.errors import (
    IdempotencyConflict,
    InvalidWebhook,
    PaymentNotFound,
    StorageError,
    StorageUnavailable,
)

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
        codes = {
            401: "UNAUTHORIZED",
            413: "PAYLOAD_TOO_LARGE",
            415: "UNSUPPORTED_MEDIA_TYPE",
            422: "VALIDATION_ERROR",
        }
        code = codes.get(exc.status_code, f"HTTP_{exc.status_code}")
        return _problem(exc.status_code, code, str(exc.detail), exc.headers)

    @app.exception_handler(Exception)
    async def internal_error(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Request failed (%s)", type(exc).__name__)
        return _problem(500, "INTERNAL_ERROR", "Internal server error.")

    @app.exception_handler(StorageUnavailable)
    async def unavailable(_request: Request, exc: StorageUnavailable) -> JSONResponse:
        logger.warning("Database unavailable (%s)", type(exc.__cause__).__name__)
        return _problem(503, "DATABASE_UNAVAILABLE", "Retry later.", {"Retry-After": "1"})

    app.add_exception_handler(StorageError, internal_error)
