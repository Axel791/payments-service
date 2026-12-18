import logging

from payments_service.modules.payments.application.ports import (
    OutboxRepository,
    Publisher,
    Transaction,
)

log = logging.getLogger(__name__)


class PublishOutbox:
    def __init__(
        self, transaction: Transaction, outbox: OutboxRepository, publisher: Publisher
    ) -> None:
        self._transaction = transaction
        self._outbox = outbox
        self._publisher = publisher

    async def publish_one(self) -> bool:
        async with self._transaction():
            message = await self._outbox.due()
        if message is None:
            return False

        try:
            await self._publisher.publish(message)
        except Exception as exc:
            log.warning("Publish failed id=%s error=%s", message.message_id, type(exc).__name__)
            async with self._transaction():
                await self._outbox.postpone(message)
        else:
            async with self._transaction():
                await self._outbox.published(message)
            log.info("Published id=%s", message.message_id)
        return True
