import asyncio
import json
from collections.abc import AsyncIterator
from decimal import Decimal
from hashlib import sha256

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer as LocalServer
from faststream.rabbit import RabbitBroker, RabbitQueue
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.application.errors import StorageUnavailable
from payments_service.application.messages import JobKind, PaymentJob
from payments_service.application.services.outbox import OutboxService
from payments_service.config.settings import WorkerSettings
from payments_service.consumers.payments import subscribe
from payments_service.domain.payment import PaymentData
from payments_service.domain.types import Status
from payments_service.infrastructure.postgres.repositories.outbox import SqlAlchemyOutboxRepository
from payments_service.infrastructure.postgres.repositories.payment import (
    SqlAlchemyPaymentRepository,
)
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork
from payments_service.infrastructure.rabbitmq.broker import broker_for
from payments_service.infrastructure.rabbitmq.publisher import RabbitPublisher
from payments_service.infrastructure.rabbitmq.schemas import QuarantineNotice
from payments_service.infrastructure.rabbitmq.topology import DEAD, EXCHANGE, NEW, declare_topology
from payments_service.worker import run_worker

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
            assert await OutboxService(
                uow=SqlAlchemyUnitOfWork(s),
                outbox=SqlAlchemyOutboxRepository(s),
                publisher=RabbitPublisher(broker),
            ).publish_one()
        async with sessions.begin() as s:
            state = await s.execute(text("SELECT published_at, publish_failures FROM outbox"))
            assert state.one() == (None, 1)
    finally:
        await queue.bind(exchange, routing_key=target.routing())
    await asyncio.sleep(1.4)
    async with sessions() as s:
        assert await OutboxService(
            uow=SqlAlchemyUnitOfWork(s),
            outbox=SqlAlchemyOutboxRepository(s),
            publisher=RabbitPublisher(broker),
        ).publish_one()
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


async def test_invalid_delivery_is_requeued_when_quarantine_is_unavailable(
    broker: RabbitBroker, broker_url: str
) -> None:
    dead = await broker.declare_queue(DEAD)
    exchange = await broker.declare_exchange(EXCHANGE)
    consumer = broker_for(broker_url)
    publisher = RabbitPublisher(consumer)
    failed = asyncio.Event()
    body = b"malformed json"

    async def unexpected_payment(_message: PaymentJob) -> None:
        pytest.fail("A malformed message reached payment processing")

    async def quarantine(notice: QuarantineNotice) -> None:
        try:
            await publisher.quarantine(notice)
        except Exception:
            failed.set()
            raise

    subscribe(consumer, NEW, EXCHANGE, unexpected_payment, quarantine)
    async with consumer:
        await declare_topology(consumer)
        await consumer.start()
        await dead.unbind(exchange, routing_key=DEAD.routing())
        try:
            await broker.publish(
                body, exchange=EXCHANGE, routing_key=NEW.routing(), content_type="application/json"
            )
            await asyncio.wait_for(failed.wait(), timeout=8)
            assert await dead.get(fail=False, timeout=2) is None
        finally:
            await dead.bind(exchange, routing_key=DEAD.routing())

        # No second publish from the producer. RabbitMQ must redeliver the original.
        assert await read_dead(broker) == {
            "type": "payment.invalid.v1",
            "reason_code": "INVALID_MESSAGE",
            "digest": sha256(body).hexdigest(),
        }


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
        settings = WorkerSettings(webhook_test_url=SecretStr(url))
        async with sessions.begin() as s:
            creation = await SqlAlchemyPaymentRepository(s).create(
                "order",
                PaymentData(
                    amount=Decimal("5"), currency="EUR", description="Book", webhook_url=url
                ),
            )
            payment = await SqlAlchemyPaymentRepository(s).get(creation.payment_id)
            assert payment is not None
            first = await SqlAlchemyOutboxRepository(s).due()
            assert first is not None
        # Simulate a crash after the broker confirmed, before updating published_at.
        await RabbitPublisher(broker).publish(first)
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(settings, stop))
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


async def test_temporary_failure_redelivers_the_job_without_quarantine(
    broker: RabbitBroker, broker_url: str
) -> None:
    from uuid import uuid4

    job = PaymentJob(payment_id=uuid4(), kind=JobKind.PROCESS, attempt_no=1)
    received: list[PaymentJob] = []
    recovered = asyncio.Event()

    async def process(message: PaymentJob) -> None:
        received.append(message)
        if len(received) == 1:
            raise StorageUnavailable
        recovered.set()

    consumer = broker_for(broker_url)
    subscribe(consumer, NEW, EXCHANGE, process, RabbitPublisher(consumer).quarantine)
    async with consumer:
        await declare_topology(consumer)
        await consumer.start()
        await RabbitPublisher(broker).publish(job)
        await asyncio.wait_for(recovered.wait(), timeout=6)
        assert received == [job, job]
        dead = await broker.declare_queue(DEAD)
        assert await dead.get(fail=False, timeout=2) is None


async def test_invalid_messages_cannot_block_the_next_delivery(
    broker: RabbitBroker, sessions: Sessions
) -> None:
    received: list[str] = []

    async def receive(request: web.Request) -> web.Response:
        received.append(request.headers["Webhook-Id"])
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/hook", receive)
    async with LocalServer(app) as server:
        url = str(server.make_url("/hook"))
        settings = WorkerSettings(webhook_test_url=SecretStr(url))
        async with sessions.begin() as s:
            creation = await SqlAlchemyPaymentRepository(s).create(
                "ordered",
                PaymentData(
                    amount=Decimal("1"),
                    currency="EUR",
                    description="Ordered deliveries",
                    webhook_url=url,
                ),
            )
            payment = await SqlAlchemyPaymentRepository(s).get(creation.payment_id)
            assert payment is not None
            outbox = SqlAlchemyOutboxRepository(s)
            first = await outbox.due()
            assert first is not None
            # Keep the relay from publishing until the invalid deliveries are inspected.
            await outbox.published(first)

        message_id = f"{payment.id}/payment.process.v1/1"
        envelope = {
            "type": "payment.process.v1",
            "payment_id": str(payment.id),
            "attempt_no": first.attempt_no,
            "reason_code": first.reason_code,
            "message_id": message_id,
        }
        unknown_type = "payment.process.v99"
        unknown_id = f"{payment.id}/{unknown_type}/{first.attempt_no}"
        unknown = {**envelope, "type": unknown_type, "message_id": unknown_id}
        invalid_reason = {**envelope, "reason_code": "HOOK\x00"}
        duplicate_type = '{"type":"payment.process.v99",' + json.dumps(envelope)[1:]
        deliveries = [
            (json.dumps(unknown).encode(), unknown_id),
            (json.dumps(invalid_reason).encode(), message_id),
            (duplicate_type.encode(), message_id),
            (json.dumps({**envelope, "attempt_no": "1"}).encode(), message_id),
            (b"broken json", message_id),
        ]
        for body, identifier in deliveries:
            await broker.publish(
                body,
                exchange=EXCHANGE,
                routing_key=NEW.routing(),
                content_type="application/json",
                persist=True,
                message_id=identifier,
                correlation_id=str(payment.id),
            )
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(settings, stop))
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
                    # A legacy row can pass the SQL check but fail domain validation.
                    corrupt = await SqlAlchemyPaymentRepository(s).create(
                        "corrupt",
                        PaymentData(
                            amount=Decimal("1"), currency="EUR", description="Bad", webhook_url=url
                        ),
                    )
                    await s.execute(
                        text(
                            "UPDATE payments SET description=:blank WHERE idempotency_key='corrupt'"
                        ),
                        {"blank": "\t"},
                    )
                quarantined = await read_dead(broker)
                assert quarantined["type"] == "payment.invalid.v1"
                assert quarantined["reason_code"] == "INVALID_MESSAGE"
                assert quarantined["payment_id"] == str(corrupt.payment_id)
                assert quarantined["attempt_no"] == 1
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


async def test_rejected_payment_write_does_not_block_the_next_payment(
    broker: RabbitBroker, sessions: Sessions
) -> None:
    deliveries: list[str] = []

    async def receive(request: web.Request) -> web.Response:
        deliveries.append(request.headers["Webhook-Id"])
        return web.Response(status=204)

    app = web.Application()
    app.router.add_post("/hook", receive)
    async with LocalServer(app) as server:
        url = str(server.make_url("/hook"))
        settings = WorkerSettings(webhook_test_url=SecretStr(url))
        data = PaymentData(amount=Decimal("2"), currency="EUR", description="Book", webhook_url=url)
        async with sessions.begin() as s:
            payments = SqlAlchemyPaymentRepository(s)
            first = await payments.create("rejected", data)
            await payments.set_result(first.payment_id, 1, Status.SUCCEEDED)
            # Only the first payment fails when recording the webhook result.
            await s.execute(
                text(
                    "ALTER TABLE payments ADD CONSTRAINT reject_first_notification "
                    "CHECK (idempotency_key <> 'rejected' OR attempts_done = 0)"
                )
            )
        stop = asyncio.Event()
        worker = asyncio.create_task(run_worker(settings, stop))
        try:
            async with sessions.begin() as s:
                payments = SqlAlchemyPaymentRepository(s)
                second = await payments.create("next", data)
                await payments.set_result(second.payment_id, 1, Status.SUCCEEDED)
            async with asyncio.timeout(8):
                dead = await read_dead(broker)
                assert dead["reason_code"] == "PAYMENT_DATA_ERROR"
                assert dead["payment_id"] == str(first.payment_id)
                assert dead["attempt_no"] == 1
                while True:
                    async with sessions.begin() as s:
                        current = await SqlAlchemyPaymentRepository(s).get(second.payment_id)
                        if current and current.notified_at:
                            break
                    await asyncio.sleep(0.1)
            assert deliveries == [f"completed_{first.payment_id}", f"completed_{second.payment_id}"]
            async with sessions.begin() as s:
                failed = await SqlAlchemyPaymentRepository(s).get(first.payment_id)
                assert failed and failed.status == Status.SUCCEEDED
                assert failed.attempts_done == 0 and failed.notified_at is None
        finally:
            stop.set()
            try:
                await worker
            finally:
                async with sessions.begin() as s:
                    await s.execute(
                        text("ALTER TABLE payments DROP CONSTRAINT reject_first_notification")
                    )
