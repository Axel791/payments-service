from decimal import Decimal
from uuid import UUID

import pytest

from payments_service.modules.payments.domain.models import Status
from payments_service.modules.payments.infrastructure import gateway


async def test_repeating_the_same_charge_reproduces_the_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delays: list[float] = []

    async def record_delay(value: float) -> None:
        delays.append(value)

    monkeypatch.setattr(gateway, "sleep", record_delay)
    for suffix, expected in [("1", Status.SUCCEEDED), ("9", Status.FAILED)]:
        for _ in range(2):
            decision = await gateway.SimulatedGateway().process(
                payment_id=UUID(f"7b1891f1-d5f4-44bf-8d5e-dfe41ba49b9{suffix}"),
                amount=Decimal("1490.00"),
                currency="RUB",
            )
            assert decision is expected
    assert len(delays) == 4
    assert all(2 <= delay <= 5 for delay in delays)
