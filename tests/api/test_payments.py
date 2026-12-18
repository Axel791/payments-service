import json
from collections.abc import AsyncIterator
from datetime import datetime
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PAYMENTS = "/api/v1/payments"
PAYLOAD = {
    "amount": "1490.00",
    "currency": "RUB",
    "description": "Order #4815",
    "metadata": {"paid": True, "items": [1, 2.5, None]},
    "webhook_url": "https://shop.example/hooks/payments",
}


@pytest.fixture
def headers(api_key: str) -> dict[str, str]:
    return {
        "X-API-Key": api_key,
        "Idempotency-Key": "pay-4815-01",
        "Content-Type": "application/json",
    }


def assert_problem(response: Response, status: int) -> None:
    assert response.status_code == status
    assert response.headers["content-type"] == "application/problem+json"
    body = response.json()
    assert body["status"] == status
    assert body["type"] == "/problems/" + body["code"].lower().replace("_", "-")
    assert body["title"]
    assert body["detail"]


@pytest.mark.parametrize("currency", ["RUB", "USD", "EUR"])
async def test_payment_receipt_and_details(
    client: AsyncClient, headers: dict[str, str], currency: str
) -> None:
    body = {**PAYLOAD, "currency": currency}
    response = await client.post(PAYMENTS, headers=headers, json=body)
    assert response.status_code == 202
    assert "Idempotent-Replayed" not in response.headers
    receipt = response.json()
    payment_id = UUID(receipt["payment_id"])
    location = f"{PAYMENTS}/{payment_id}"
    assert response.headers["Location"] == location
    assert set(receipt) == {"payment_id", "created_at", "status"}
    assert receipt["status"] == "pending"
    assert receipt["created_at"].endswith("Z")
    datetime.fromisoformat(receipt["created_at"])

    details = await client.get(location, headers={"X-API-Key": headers["X-API-Key"]})
    assert details.status_code == 200
    assert details.headers["Cache-Control"] == "no-store"
    assert details.json() == {**body, **receipt, "processed_at": None}
    assert details.json()["metadata"]["paid"] is True


@pytest.mark.parametrize("status", ["succeeded", "failed"])
async def test_replay_returns_original_receipt_after_processing(
    client: AsyncClient,
    headers: dict[str, str],
    sessions: async_sessionmaker[AsyncSession],
    status: str,
) -> None:
    first = await client.post(PAYMENTS, json=PAYLOAD, headers=headers)
    assert first.status_code == 202
    async with sessions.begin() as session:
        await session.execute(
            text("UPDATE payments SET status = :status, processed_at = now() WHERE id = :id"),
            {"status": status, "id": UUID(first.json()["payment_id"])},
        )
    same = {**PAYLOAD, "amount": 1490, "metadata": {"items": [1.0, 2.5, None], "paid": True}}
    replay = await client.post(PAYMENTS, json=same, headers=headers)
    assert replay.status_code == 202
    assert replay.headers["Location"] == first.headers["Location"]
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == first.json()
    details = await client.get(replay.headers["Location"], headers=headers)
    assert details.json()["status"] == status
    assert details.json()["processed_at"].endswith("Z")


@pytest.mark.parametrize(
    ("field", "changed"),
    [
        ("amount", "1490.01"),
        ("currency", "USD"),
        ("description", "Other order"),
        ("metadata", {"paid": 1, "items": [1, 2.5, None]}),
        ("metadata", {"paid": True, "items": [2.5, 1, None]}),
        ("webhook_url", "https://shop.example/other"),
    ],
)
async def test_idempotency_conflict(
    client: AsyncClient, headers: dict[str, str], field: str, changed: object
) -> None:
    first = await client.post(PAYMENTS, headers=headers, json=PAYLOAD)
    assert first.status_code == 202
    conflict = await client.post(PAYMENTS, headers=headers, json={**PAYLOAD, field: changed})
    assert_problem(conflict, 409)
    assert conflict.json() == {
        "type": "/problems/idempotency-conflict",
        "title": "Idempotency conflict",
        "status": 409,
        "code": "IDEMPOTENCY_CONFLICT",
        "detail": "This key was used with different payment data.",
    }
    details = await client.get(first.headers["Location"], headers=headers)
    assert details.json()[field] == PAYLOAD[field]
    assert details.json()["metadata"]["paid"] is True


async def test_requires_one_valid_api_key_before_parsing_input(
    client: AsyncClient, api_key: str
) -> None:
    for values in ([], ["wrong"], [api_key, api_key], [api_key, "wrong"]):
        auth = [("X-API-Key", value) for value in values]
        create = await client.post(PAYMENTS, headers=auth, content=b"malformed")
        get = await client.get(f"{PAYMENTS}/invalid", headers=auth)
        for response in (create, get):
            assert_problem(response, 401)
            assert api_key not in response.text


async def test_requires_one_valid_idempotency_key(client: AsyncClient, api_key: str) -> None:
    for values in ([], [""], ["bad key"], ["a" * 129], ["bad/char"], ["x", "x"]):
        headers = [("X-API-Key", api_key), *(("Idempotency-Key", value) for value in values)]
        response = await client.post(PAYMENTS, headers=headers, json=PAYLOAD)
        assert_problem(response, 422)


async def test_case_sensitive_keys_and_optional_metadata(
    client: AsyncClient, headers: dict[str, str]
) -> None:
    body = {k: v for k, v in PAYLOAD.items() if k != "metadata"}
    locations = set()
    for prefix in ("a", "A"):
        key = prefix + "9._:-" + "z" * 122
        create = await client.post(PAYMENTS, headers={**headers, "Idempotency-Key": key}, json=body)
        assert create.status_code == 202
        locations.add(create.headers["Location"])
        get = await client.get(create.headers["Location"], headers=headers)
        assert get.json()["metadata"] == {}
    assert len(locations) == 2


async def test_invalid_and_unknown_ids(client: AsyncClient, headers: dict[str, str]) -> None:
    assert_problem(await client.get(f"{PAYMENTS}/invalid", headers=headers), 422)
    unknown = await client.get(f"{PAYMENTS}/{uuid4()}", headers=headers)
    assert_problem(unknown, 404)
    assert unknown.headers["Cache-Control"] == "no-store"


async def test_money_is_parsed_from_the_original_json_token(
    client: AsyncClient, headers: dict[str, str]
) -> None:
    raw = json.dumps(PAYLOAD).replace('"1490.00"', "9999999999999999.99")
    response = await client.post(PAYMENTS, headers=headers, content=raw)
    assert response.status_code == 202
    details = await client.get(response.headers["Location"], headers=headers)
    assert details.json()["amount"] == "9999999999999999.99"


async def test_invalid_amounts_leave_the_key_available(
    client: AsyncClient, headers: dict[str, str]
) -> None:
    for token in (
        "false",
        "true",
        "null",
        "0",
        "-1",
        "1.999",
        "1.000",
        "1e0",
        "1.0e1",
        "NaN",
        "Infinity",
        "10000000000000000",
        '"0.00"',
        '"-1"',
        '"1e1"',
        '" 1"',
        '"1.000"',
        '"00000000000000001"',
        '".1"',
        '"1."',
        '"\u0661"',
        '"NaN"',
        '"Infinity"',
    ):
        raw = json.dumps(PAYLOAD).replace('"1490.00"', token)
        assert_problem(await client.post(PAYMENTS, headers=headers, content=raw), 422)
    valid = await client.post(PAYMENTS, json={**PAYLOAD, "amount": "0.01"}, headers=headers)
    assert valid.status_code == 202
    assert "Idempotent-Replayed" not in valid.headers


async def test_invalid_payloads(client: AsyncClient, headers: dict[str, str]) -> None:
    for field in ("amount", "currency", "description", "webhook_url"):
        missing = {k: v for k, v in PAYLOAD.items() if k != field}
        assert_problem(await client.post(PAYMENTS, json=missing, headers=headers), 422)
    changes: tuple[dict[str, object], ...] = (
        {"extra": "private text"},
        {"currency": "rub"},
        {"currency": "JPY"},
        {"description": "   "},
        {"description": "d" * 513},
        {"description": 22},
        {"description": "x\x00"},
        {"metadata": []},
        {"metadata": None},
        {"metadata": {"x": ["\x00"]}},
        {"metadata": {"\x00": 1}},
        {"metadata": {"key": "\ud800"}},
        {"webhook_url": "https://127.0.0.1/hooks/payments"},
        {"webhook_url": "https://shop.example/hooks/payments?token=private"},
    )
    for change in changes:
        response = await client.post(
            PAYMENTS, content=json.dumps({**PAYLOAD, **change}), headers=headers
        )
        assert_problem(response, 422)
        assert "private" not in response.text


async def test_invalid_json(client: AsyncClient, headers: dict[str, str]) -> None:
    rest = json.dumps(PAYLOAD)[1:]
    for raw in (
        b"\xff",
        b"{",
        b"[]",
        ('{"amount":"1490.00",' + rest).encode(),
        json.dumps(PAYLOAD).replace('"paid": true', '"paid": false, "paid": true').encode(),
        *(
            json.dumps(PAYLOAD).replace("2.5", v).encode()
            for v in ("NaN", "Infinity", "1e400", "1e-900", "0.123456789012345678901")
        ),
    ):
        assert_problem(await client.post(PAYMENTS, content=raw, headers=headers), 422)


async def test_body_limit_also_applies_to_chunked_requests(
    client: AsyncClient, headers: dict[str, str]
) -> None:
    body = json.dumps(PAYLOAD).encode().ljust(64 * 1024)

    async def chunks() -> AsyncIterator[bytes]:
        yield body
        yield b" "

    assert_problem(await client.post(PAYMENTS, headers=headers, content=chunks()), 413)
    accepted = await client.post(PAYMENTS, headers=headers, content=body)
    assert accepted.status_code == 202
    assert "Idempotent-Replayed" not in accepted.headers


async def test_lock_timeout_returns_retryable_problem_without_leaking_data(
    client: AsyncClient,
    headers: dict[str, str],
    sessions: async_sessionmaker[AsyncSession],
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with sessions.begin() as session:
        await session.execute(text("LOCK TABLE payments IN ACCESS EXCLUSIVE MODE"))
        response = await client.post(PAYMENTS, headers=headers, json=PAYLOAD)
    assert_problem(response, 503)
    assert response.headers["Retry-After"] == "1"
    for secret in (headers["X-API-Key"], headers["Idempotency-Key"], "Order #4815"):
        assert secret not in response.text
        assert secret not in caplog.text
    retry = await client.post(PAYMENTS, headers=headers, json=PAYLOAD)
    assert retry.status_code == 202
    assert "Idempotent-Replayed" not in retry.headers


async def test_only_the_two_versioned_endpoints_are_public(
    client: AsyncClient, headers: dict[str, str]
) -> None:
    for wrong in ("/payments", "/v1/payments", "/api/payments", "/api/v2/payments"):
        assert_problem(await client.post(wrong, headers=headers, json=PAYLOAD), 404)
        assert_problem(await client.get(f"{wrong}/{uuid4()}", headers=headers), 404)
    unsupported = await client.delete(PAYMENTS, headers=headers)
    assert_problem(unsupported, 405)
    assert "POST" in unsupported.headers["Allow"]
