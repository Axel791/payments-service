from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from payments_service.api.dependencies import get_payment_service
from payments_service.api.v1.router import router
from payments_service.application.commands import CreatePayment
from payments_service.application.results import CreatePaymentResult, PaymentDetailsResult
from payments_service.domain.types import Status


async def test_http_only_translates_commands_and_results(api_key: str) -> None:
    payment_id = uuid4()
    created_at = datetime(2026, 12, 18, 9, tzinfo=UTC)
    commands: list[CreatePayment] = []

    calls: list[str] = []

    class Service:
        async def create(self, command: CreatePayment) -> CreatePaymentResult:
            calls.append("create")
            commands.append(command)
            return CreatePaymentResult(payment_id=payment_id, created_at=created_at, replayed=True)

        async def get(self, requested_id: UUID) -> PaymentDetailsResult:
            calls.append("get")
            assert requested_id == payment_id
            return PaymentDetailsResult(
                **commands[0].data.model_dump(),
                payment_id=requested_id,
                status=Status.SUCCEEDED,
                created_at=created_at,
                processed_at=created_at,
            )

    # No application lifespan, container or session factory is installed here.
    api = FastAPI()
    api.include_router(router, prefix="/mounted")
    api.dependency_overrides[get_payment_service] = Service
    auth = {"X-API-Key": api_key}
    payload = {
        "amount": "19.20",
        "currency": "USD",
        "description": "Order",
        "webhook_url": "https://shop.example/paid",
        "metadata": {"order": 42},
    }
    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        response = await client.post(
            "/mounted/api/v1/payments", headers={**auth, "Idempotency-Key": "id-1"}, json=payload
        )
        assert response.status_code == 202
        assert calls == ["create"]
        (command,) = commands
        assert command.idempotency_key == "id-1" and command.data.amount == Decimal("19.20")
        assert response.json() == {
            "payment_id": str(payment_id),
            "created_at": "2026-12-18T09:00:00Z",
            "status": "pending",
        }
        assert response.headers["Idempotent-Replayed"] == "true"
        assert response.headers["Location"] == f"/mounted/api/v1/payments/{payment_id}"
        details = await client.get(response.headers["Location"], headers=auth)
        assert calls == ["create", "get"]
        assert details.status_code == 200
        assert details.json() == {
            **payload,
            **response.json(),
            "status": "succeeded",
            "processed_at": "2026-12-18T09:00:00Z",
        }
