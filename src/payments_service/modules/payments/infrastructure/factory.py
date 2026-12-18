from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.modules.payments.application.outbox import PublishOutbox
from payments_service.modules.payments.application.payments import Payments
from payments_service.modules.payments.application.ports import Publisher, Webhooks
from payments_service.modules.payments.application.processing import ProcessPayment
from payments_service.modules.payments.infrastructure.gateway import SimulatedGateway
from payments_service.modules.payments.infrastructure.postgres.repositories import PostgresStore


def build_payments(session: AsyncSession, webhooks: Webhooks) -> Payments:
    return Payments(session.begin, PostgresStore(session), webhooks)


def build_processor(session: AsyncSession, webhooks: Webhooks) -> ProcessPayment:
    return ProcessPayment(session.begin, PostgresStore(session), SimulatedGateway(), webhooks)


def build_publisher(session: AsyncSession, publisher: Publisher) -> PublishOutbox:
    return PublishOutbox(session.begin, PostgresStore(session), publisher)
