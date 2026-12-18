import hashlib
import random
from asyncio import sleep
from decimal import Decimal
from uuid import UUID

from payments_service.modules.payments.domain.models import Status


class SimulatedGateway:
    async def process(self, *, payment_id: UUID, amount: Decimal, currency: str) -> Status:
        await sleep(random.uniform(2, 5))
        # Replaying a call after a crash must return the same bank decision.
        digest = hashlib.sha256(str(payment_id).encode()).digest()
        return Status.FAILED if int.from_bytes(digest, "big") % 10 == 0 else Status.SUCCEEDED
