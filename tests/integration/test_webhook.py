import asyncio
import base64
import hmac
import json
import socket
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer as LocalServer

from payments_service.domain.payment import Payment
from payments_service.domain.types import Status
from payments_service.infrastructure.http import webhook
from payments_service.infrastructure.http.security import WebhookPolicy
from payments_service.infrastructure.http.webhook import WebhookClient


def completed_payment(url: str, status: Status = Status.SUCCEEDED) -> Payment:
    return Payment(
        id=uuid4(),
        idempotency_key="order-4815",
        amount=Decimal("1490"),
        currency="RUB",
        description="Book",
        metadata={"order_id": 4815},
        webhook_url=url,
        status=status,
        created_at=datetime(2026, 12, 18, 9, tzinfo=UTC),
        processed_at=datetime(2026, 12, 18, 9, 0, 4, tzinfo=UTC),
    )


async def test_retry_preserves_event_and_signs_each_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[tuple[dict[str, str], bytes]] = []

    async def receive(request: web.Request) -> web.Response:
        requests.append((dict(request.headers), await request.read()))
        return web.Response(status=503 if len(requests) == 1 else 204)

    app = web.Application()
    app.router.add_post("/hooks", receive)
    times = iter([1797584404, 1797584406])
    monkeypatch.setattr(webhook, "time", lambda: next(times))
    async with LocalServer(app) as server:
        url = str(server.make_url("/hooks"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        payment = completed_payment(url)
        assert await client.send(payment) == "HOOK_503"
        assert await client.send(payment.model_copy(update={"attempts_done": 1})) is None

    assert len(requests) == 2
    assert requests[0][1] == requests[1][1]
    assert json.loads(requests[0][1]) == {
        "type": "payment.completed.v1",
        "payment_id": str(payment.id),
        "amount": "1490.00",
        "currency": "RUB",
        "status": "succeeded",
        "processed_at": "2026-12-18T09:00:04Z",
    }
    for (headers, body), timestamp in zip(requests, ["1797584404", "1797584406"], strict=True):
        assert {"x-api-key", "idempotency-key"}.isdisjoint(key.lower() for key in headers)
        assert headers["Content-Type"] == "application/json"
        assert headers["Webhook-Id"] == f"completed_{payment.id}"
        assert headers["Webhook-Timestamp"] == timestamp
        signed = f"completed_{payment.id}.{timestamp}.".encode() + body
        signature = headers["Webhook-Signature"]
        assert signature.startswith("v1,")
        digest = base64.b64decode(signature[3:], validate=True)
        assert hmac.compare_digest(digest, hmac.digest(b"test-secret", signed, "sha256"))
        tampered = signed.replace(b"succeeded", b"failed")
        assert not hmac.compare_digest(digest, hmac.digest(b"test-secret", tampered, "sha256"))


async def test_refusal_is_signed_and_redirect_not_followed() -> None:
    paths: list[str] = []

    async def receive(request: web.Request) -> web.Response:
        paths.append(request.path)
        assert request.headers["Webhook-Signature"].startswith("v1,")
        assert (await request.json())["status"] == "failed"
        return web.Response(status=307, headers={"Location": "/other"})

    app = web.Application()
    app.router.add_post("/{path}", receive)
    async with LocalServer(app) as server:
        url = str(server.make_url("/hooks"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        assert await client.send(completed_payment(url, Status.FAILED)) == "HOOK_307"
        assert (
            await client.send(completed_payment(str(server.make_url("/other"))))
            == "HOOK_INVALID_URL"
        )
    assert paths == ["/hooks"]


async def test_timeout_and_connection_failure_are_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def slow_receiver(request: web.Request) -> web.Response:
        await asyncio.sleep(0.25)
        return web.Response(status=200)

    async def disconnect(request: web.Request) -> web.Response:
        await request.read()
        assert request.transport is not None
        request.transport.close()
        return web.Response(status=200)

    app = web.Application()
    app.router.add_post("/hooks", slow_receiver)
    app.router.add_post("/disconnect", disconnect)
    async with LocalServer(app) as server:
        url = str(server.make_url("/disconnect"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        assert await client.send(completed_payment(url)) == "HOOK_NETWORK"

        monkeypatch.setattr(webhook, "_TIMEOUT_SECONDS", 0.05)
        url = str(server.make_url("/hooks"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        assert await client.send(completed_payment(url)) == "HOOK_TIMEOUT"


async def test_private_dns_answer_blocks_delivery(monkeypatch: pytest.MonkeyPatch) -> None:
    lookups: list[str] = []

    async def resolve(
        host: str, port: int, **kwargs: object
    ) -> list[tuple[int, int, int, str, tuple[str, int]]]:
        lookups.append(host)
        return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", port))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolve)
    client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=None), secret="test-secret")
    payment = completed_payment("https://shop.example/hooks")
    assert await client.send(payment) == "HOOK_INVALID_URL"
    assert lookups == ["shop.example"]
