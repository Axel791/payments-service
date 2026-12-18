import asyncio
import json
import os
from collections.abc import AsyncIterator
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer as LocalServer
from faststream.rabbit import RabbitBroker, RabbitQueue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.consumer import run_worker
from payments_service.modules.payments.domain.models import PaymentData
from payments_service.modules.payments.infrastructure.factory import build_publisher
from payments_service.modules.payments.infrastructure.postgres.repositories import PostgresStore
from payments_service.modules.payments.infrastructure.rabbitmq import (
    DEAD,
    EXCHANGE,
    NEW,
    RabbitPublisher,
    broker_for,
    declare_topology,
)
from payments_service.modules.payments.infrastructure.webhook import WebhookClient

type Sessions = async_sessionmaker[AsyncSession]
URL = os.getenv("TEST_RABBITMQ_URL", "amqp://tests:tests@127.0.0.1:56771/payments_test")


@pytest.fixture
async def broker() -> AsyncIterator[RabbitBroker]:
    if not URL.endswith("/payments_test"):
        raise RuntimeError("Use the dedicated payments_test vhost")
    async with broker_for(URL) as b:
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
        await PostgresStore(s).create(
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
    broker: RabbitBroker, sessions: Sessions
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
        client = WebhookClient(allowed_urls=(), test_url=url, secret=None)
        async with sessions.begin() as s:
            payment, _ = await PostgresStore(s).create(
                "order",
                PaymentData(
                    amount=Decimal("5"), currency="EUR", description="Book", webhook_url=url
                ),
            )
            first = await PostgresStore(s).due()
            assert first is not None
        # Simulate a crash after the broker confirmed, before updating published_at.
        await RabbitPublisher(broker).publish(first)
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(sessions, client, URL, stop))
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
        final = await PostgresStore(s).get(payment.id)
        assert final and final.attempts_done == 3 and final.notified_at is None
        assert final.processed_at and final.status == json.loads(deliveries[0][1])["status"]
        assert await s.scalar(text("SELECT count(published_at) FROM outbox")) == 4


async def test_invalid_messages_cannot_block_the_next_delivery(
    broker: RabbitBroker, sessions: Sessions
) -> None:
    payment_id = str(uuid4())
    envelope = {
        "type": "payment.process.v1",
        "payment_id": payment_id,
        "attempt_no": 2,
        "reason_code": "HOOK\x00",
        "message_id": f"{payment_id}/payment.process.v1/2",
    }
    bodies = [
        json.dumps(envelope).encode(),
        json.dumps({**envelope, "type": "payment.process.v99"}).encode(),
        b"broken json",
    ]
    for body in bodies:
        await broker.publish(
            body,
            exchange=EXCHANGE,
            routing_key=NEW.routing(),
            content_type="application/json",
            persist=True,
            message_id=str(envelope["message_id"]),
            correlation_id=payment_id,
        )
    stop = asyncio.Event()
    client = WebhookClient(allowed_urls=(), test_url=None, secret=None)
    worker = asyncio.create_task(run_worker(sessions, client, URL, stop))
    try:
        async with asyncio.timeout(6):
            for body in bodies:
                assert await read_dead(broker) == {
                    "type": "payment.invalid.v1",
                    "reason_code": "INVALID_MESSAGE",
                    "digest": sha256(body).hexdigest(),
                }
    finally:
        stop.set()
        await worker
