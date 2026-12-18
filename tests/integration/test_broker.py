import asyncio
import json
from collections.abc import AsyncIterator
from decimal import Decimal
from hashlib import sha256

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer as LocalServer
from faststream.rabbit import RabbitBroker, RabbitQueue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.bootstrap.worker import run_worker
from payments_service.modules.payments.domain.models import PaymentData
from payments_service.modules.payments.infrastructure.factory import build_publisher
from payments_service.modules.payments.infrastructure.postgres.repositories import (
    SqlAlchemyOutboxRepository,
    SqlAlchemyPaymentRepository,
)
from payments_service.modules.payments.infrastructure.rabbitmq import (
    DEAD,
    EXCHANGE,
    NEW,
    RabbitPublisher,
    broker_for,
    declare_topology,
)
from payments_service.modules.payments.infrastructure.webhook import WebhookClient, WebhookPolicy

type Sessions = async_sessionmaker[AsyncSession]


@pytest.fixture
async def broker(broker_url: str) -> AsyncIterator[RabbitBroker]:
    async with broker_for(broker_url) as b:
        await declare_topology(b)
        for queue in [NEW, DEAD]:
            q = await b.declare_queue(queue)
            await q.purge()
        yield b


@pytest.mark.parametrize("target", [NEW, DEAD], ids=["process", "dead"])
async def test_missing_binding_does_not_complete_outbox(
    broker: RabbitBroker, sessions: Sessions, target: RabbitQueue
) -> None:
    queue = await broker.declare_queue(target)
    exchange = await broker.declare_exchange(EXCHANGE)
    async with sessions.begin() as s:
        await SqlAlchemyPaymentRepository(s).create(
            "demo",
            PaymentData(
                amount=Decimal("1.00"),
                currency="USD",
                description="demo",
                webhook_url="https://shop.example/test",
            ),
        )
        if target is DEAD:
            await s.execute(
                text(
                    "UPDATE outbox SET kind = 'payment.dead.v1', attempt_no = 3, "
                    "reason_code = 'HOOK_503'"
                )
            )
    await queue.unbind(exchange, routing_key=target.routing())
    try:
        async with sessions() as s:
            assert await build_publisher(s, RabbitPublisher(broker)).publish_one()
        async with sessions.begin() as s:
            state = await s.execute(text("SELECT published_at, publish_failures FROM outbox"))
            assert state.one() == (None, 1)
    finally:
        await queue.bind(exchange, routing_key=target.routing())
    await asyncio.sleep(1.4)
    async with sessions() as s:
        assert await build_publisher(s, RabbitPublisher(broker)).publish_one()
    first = await queue.get(timeout=3)
    assert first is not None
    assert json.loads(first.body)["message_id"] == first.message_id
    await first.ack()
    async with sessions.begin() as s:
        assert await s.scalar(text("SELECT published_at FROM outbox")) is not None


async def read_dead(broker: RabbitBroker) -> dict[str, object]:
    queue = await broker.declare_queue(DEAD)
    async with asyncio.timeout(24):
        while True:
            message = await queue.get(fail=False, timeout=2)
            if message is not None:
                await message.ack()
                payload = json.loads(message.body)
                assert isinstance(payload, dict)
                return payload
            await asyncio.sleep(0.1)


async def test_real_consumer_retries_three_times_then_dead_letters(
    broker: RabbitBroker, sessions: Sessions, broker_url: str
) -> None:
    times: list[float] = []
    deliveries: list[tuple[str, bytes]] = []

    async def receive(request: web.Request) -> web.Response:
        times.append(asyncio.get_running_loop().time())
        deliveries.append((request.headers["Webhook-Id"], await request.read()))
        return web.Response(status=503)

    app = web.Application()
    app.router.add_post("/hook", receive)
    async with LocalServer(app) as server:
        url = str(server.make_url("/hook"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        async with sessions.begin() as s:
            payment, _ = await SqlAlchemyPaymentRepository(s).create(
                "order",
                PaymentData(
                    amount=Decimal("5"), currency="EUR", description="Book", webhook_url=url
                ),
            )
            first = await SqlAlchemyOutboxRepository(s).due()
            assert first is not None
        # Simulate a crash after the broker confirmed, before updating published_at.
        await RabbitPublisher(broker).publish(first)
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(sessions, client, broker_url, stop))
        try:
            dead = await read_dead(broker)
            assert dead == {
                "payment_id": str(payment.id),
                "type": "payment.dead.v1",
                "attempt_no": 3,
                "reason_code": "HOOK_503",
                "message_id": f"{payment.id}/payment.dead.v1/3",
            }
        finally:
            stop.set()
            await worker
    assert len(deliveries) == 3 and len(set(deliveries)) == 1
    assert deliveries[0][0] == f"completed_{payment.id}"
    assert times[1] - times[0] >= 1.95
    assert times[2] - times[1] >= 3.95
    async with sessions.begin() as s:
        final = await SqlAlchemyPaymentRepository(s).get(payment.id)
        assert final and final.attempts_done == 3 and final.notified_at is None
        assert final.processed_at and final.status == json.loads(deliveries[0][1])["status"]
        assert await s.scalar(text("SELECT count(published_at) FROM outbox")) == 4


async def test_invalid_messages_cannot_block_the_next_delivery(
    broker: RabbitBroker, sessions: Sessions, broker_url: str
) -> None:
    received: list[str] = []

    async def receive(request: web.Request) -> web.Response:
        received.append(request.headers["Webhook-Id"])
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/hook", receive)
    async with LocalServer(app) as server:
        url = str(server.make_url("/hook"))
        client = WebhookClient(WebhookPolicy(allowed_urls=(), test_url=url), secret="test-secret")
        async with sessions.begin() as s:
            payment, _ = await SqlAlchemyPaymentRepository(s).create(
                "ordered",
                PaymentData(
                    amount=Decimal("1"),
                    currency="EUR",
                    description="Ordered deliveries",
                    webhook_url=url,
                ),
            )
            outbox = SqlAlchemyOutboxRepository(s)
            first = await outbox.due()
            assert first is not None
            # Keep the relay from publishing until the invalid deliveries are inspected.
            await outbox.published(first)

        envelope = {
            "type": first.kind.value,
            "payment_id": str(payment.id),
            "attempt_no": first.attempt_no,
            "reason_code": first.reason_code,
            "message_id": first.message_id,
        }
        unknown_type = "payment.process.v99"
        unknown_id = f"{payment.id}/{unknown_type}/{first.attempt_no}"
        unknown = {**envelope, "type": unknown_type, "message_id": unknown_id}
        invalid_reason = {**envelope, "reason_code": "HOOK\x00"}
        deliveries = [
            (json.dumps(unknown).encode(), unknown_id),
            (json.dumps(invalid_reason).encode(), first.message_id),
            (b"broken json", first.message_id),
        ]
        for body, message_id in deliveries:
            await broker.publish(
                body,
                exchange=EXCHANGE,
                routing_key=NEW.routing(),
                content_type="application/json",
                persist=True,
                message_id=message_id,
                correlation_id=str(payment.id),
            )
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(sessions, client, broker_url, stop))
        try:
            async with asyncio.timeout(12):
                for body, _ in deliveries:
                    assert await read_dead(broker) == {
                        "type": "payment.invalid.v1",
                        "reason_code": "INVALID_MESSAGE",
                        "digest": sha256(body).hexdigest(),
                    }
                async with sessions.begin() as s:
                    assert await SqlAlchemyPaymentRepository(s).get(payment.id) == payment
                assert not received
                await RabbitPublisher(broker).publish(first)
                while True:
                    async with sessions.begin() as s:
                        current = await SqlAlchemyPaymentRepository(s).get(payment.id)
                        if current is not None and current.notified_at:
                            assert current.attempts_done == 1
                            break
                    await asyncio.sleep(0.1)
                assert received == [f"completed_{payment.id}"]
        finally:
            stop.set()
            await worker
