from sqlalchemy.ext.asyncio import AsyncSession

from payments_service.modules.payments.application.outbox import PublishOutbox
from payments_service.modules.payments.application.payments import Payments
from payments_service.modules.payments.application.ports import (
    Publisher,
    WebhookSender,
    WebhookValidator,
)
from payments_service.modules.payments.application.processing import ProcessPayment
from payments_service.modules.payments.infrastructure.gateway import SimulatedGateway
from payments_service.modules.payments.infrastructure.postgres.errors import is_transient
from payments_service.modules.payments.infrastructure.postgres.repositories import (
    SqlAlchemyOutboxRepository,
    SqlAlchemyPaymentRepository,
)


def build_payments(session: AsyncSession, webhook_policy: WebhookValidator) -> Payments:
    return Payments(session.begin, SqlAlchemyPaymentRepository(session), webhook_policy)


def build_processor(session: AsyncSession, webhooks: WebhookSender) -> ProcessPayment:
    return ProcessPayment(
        session.begin,
        SqlAlchemyPaymentRepository(session),
        SimulatedGateway(),
        webhooks,
        is_transient,
    )


def build_publisher(session: AsyncSession, publisher: Publisher) -> PublishOutbox:
    return PublishOutbox(session.begin, SqlAlchemyOutboxRepository(session), publisher)
