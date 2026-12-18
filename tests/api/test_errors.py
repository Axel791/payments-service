import asyncpg
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy.exc import IntegrityError, ProgrammingError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.api.errors import register_exception_handlers
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (IntegrityError("private-query", {}, ValueError("private-value")), 500),
        (ProgrammingError("private-query", {}, ValueError("private-value")), 500),
        (asyncpg.InvalidPasswordError("private-value"), 500),
        (asyncpg.InterfaceError("private-value"), 500),
        (ConnectionRefusedError("private-value"), 503),
        (PoolTimeout("private-value"), 503),
    ],
)
async def test_only_transient_database_errors_request_a_retry(
    error: Exception, status: int, caplog: pytest.LogCaptureFixture
) -> None:
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/test")
    async def failing_route() -> None:
        async with AsyncSession() as session, SqlAlchemyUnitOfWork(session):
            raise error

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/test")
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    assert response.headers.get("Retry-After") == ("1" if status == 503 else None)
    assert response.json()["code"] == (
        "DATABASE_UNAVAILABLE" if status == 503 else "INTERNAL_ERROR"
    )
    assert "private-" not in response.text
    assert "private-" not in caplog.text
