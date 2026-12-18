"""Wire concrete adapters once per process and persistence once per operation."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments_service.application.interfaces.gateway import Gateway
from payments_service.application.interfaces.publisher import Publisher
from payments_service.application.interfaces.webhook import WebhookSender, WebhookValidator
from payments_service.application.services.outbox import OutboxService
from payments_service.application.services.payment import PaymentService
from payments_service.application.services.processing import PaymentProcessingService
from payments_service.config.settings import ApiSettings, PaymentSettings, WorkerSettings
from payments_service.infrastructure.gateways.simulated import SimulatedGateway
from payments_service.infrastructure.http.security import WebhookPolicy
from payments_service.infrastructure.http.webhook import WebhookClient
from payments_service.infrastructure.postgres.database import database
from payments_service.infrastructure.postgres.repositories.outbox import SqlAlchemyOutboxRepository
from payments_service.infrastructure.postgres.repositories.payment import (
    SqlAlchemyPaymentRepository,
)
from payments_service.infrastructure.postgres.uow import SqlAlchemyUnitOfWork


def webhook_policy(settings: PaymentSettings) -> WebhookPolicy:
    return WebhookPolicy(
        allowed_urls=settings.allowed_urls,
        test_url=settings.webhook_test_url.get_secret_value() or None,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class ApiContainer:
    sessions: async_sessionmaker[AsyncSession]
    webhook_validator: WebhookValidator

    @classmethod
    @asynccontextmanager
    async def open(cls, settings: ApiSettings) -> AsyncIterator["ApiContainer"]:
        engine, sessions = database(settings.database_url())
        try:
            yield cls(sessions=sessions, webhook_validator=webhook_policy(settings))
        finally:
            await engine.dispose()

    @asynccontextmanager
    async def payment_service(self) -> AsyncIterator[PaymentService]:
        async with self.sessions() as session:
            yield PaymentService(
                uow=SqlAlchemyUnitOfWork(session),
                payments=SqlAlchemyPaymentRepository(session),
                webhook_validator=self.webhook_validator,
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerContainer:
    sessions: async_sessionmaker[AsyncSession]
    gateway: Gateway
    webhooks: WebhookSender
    publisher: Publisher

    @classmethod
    @asynccontextmanager
    async def open(
        cls, settings: WorkerSettings, publisher: Publisher
    ) -> AsyncIterator["WorkerContainer"]:
        engine, sessions = database(settings.database_url())
        try:
            yield cls(
                sessions=sessions,
                gateway=SimulatedGateway(),
                webhooks=WebhookClient(
                    webhook_policy(settings), secret=settings.webhook_secret.get_secret_value()
                ),
                publisher=publisher,
            )
        finally:
            await engine.dispose()

    @asynccontextmanager
    async def processing_service(self) -> AsyncIterator[PaymentProcessingService]:
        async with self.sessions() as session:
            yield PaymentProcessingService(
                uow=SqlAlchemyUnitOfWork(session),
                payments=SqlAlchemyPaymentRepository(session),
                gateway=self.gateway,
                webhooks=self.webhooks,
            )

    @asynccontextmanager
    async def outbox_service(self) -> AsyncIterator[OutboxService]:
        async with self.sessions() as session:
            yield OutboxService(
                uow=SqlAlchemyUnitOfWork(session),
                outbox=SqlAlchemyOutboxRepository(session),
                publisher=self.publisher,
            )
