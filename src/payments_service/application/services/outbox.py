import logging

from payments_service.application.interfaces.publisher import Publisher
from payments_service.application.interfaces.repositories import OutboxRepository
from payments_service.application.interfaces.uow import UnitOfWork

log = logging.getLogger(__name__)


class OutboxService:
    def __init__(self, *, uow: UnitOfWork, outbox: OutboxRepository, publisher: Publisher) -> None:
        self._uow = uow
        self._outbox = outbox
        self._publisher = publisher

    async def publish_one(self) -> bool:
        async with self._uow:
            message = await self._outbox.due()
        if message is None:
            return False

        try:
            await self._publisher.publish(message)
        except Exception as exc:
            log.warning(
                "stage=postpone payment_id=%s kind=%s attempt_no=%d error=%s",
                message.payment_id,
                message.kind,
                message.attempt_no,
                type(exc).__name__,
            )
            async with self._uow:
                await self._outbox.postpone(message)
                await self._uow.commit()
        else:
            async with self._uow:
                await self._outbox.published(message)
                await self._uow.commit()
            log.info(
                "stage=published payment_id=%s kind=%s attempt_no=%d",
                message.payment_id,
                message.kind,
                message.attempt_no,
            )
        return True
