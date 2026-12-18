import asyncio
from collections import Counter

from httpx import AsyncClient, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_same_key_has_one_winner(
    client: AsyncClient, api_key: str, sessions: async_sessionmaker[AsyncSession]
) -> None:
    async def submit(amount: int) -> Response:
        return await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": api_key, "Idempotency-Key": "same-order"},
            json={
                "amount": amount,
                "currency": "EUR",
                "description": "Digital edition",
                "webhook_url": "https://shop.example/hooks/payments",
            },
        )

    amounts = [90, 99] * 10
    responses = await asyncio.gather(*(submit(amount) for amount in amounts))
    assert Counter(r.status_code for r in responses) == {202: 10, 409: 10}
    success = [r for r in responses if r.status_code == 202]
    assert len({r.content for r in success}) == 1
    assert sum("Idempotent-Replayed" not in r.headers for r in success) == 1
    async with sessions() as session:
        assert await session.scalar(text("SELECT count(*) FROM outbox")) == 1
        winner = (await session.execute(text("SELECT id, amount FROM payments"))).one()
    for amount, result in zip(amounts, responses, strict=True):
        if amount == winner.amount:
            assert result.status_code == 202 and result.json()["payment_id"] == str(winner.id)
        else:
            assert result.status_code == 409
