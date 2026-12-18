"""Run inside the API container in an isolated Compose project via make smoke."""

import asyncio
import base64
import hmac
import json
import time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from sqlalchemy import text

from payments_service.config.settings import ApiSettings
from payments_service.infrastructure.postgres.database import database

SETTINGS = ApiSettings()
HOOK_URL = SETTINGS.webhook_test_url.get_secret_value()
HOOK = urlsplit(HOOK_URL)
SECRET = Path("/run/secrets/WEBHOOK_SECRET").read_bytes().strip()
PATH = "/api/v1/payments"
HEADERS = {"X-API-Key": SETTINGS.api_key.get_secret_value(), "Content-Type": "application/json"}
KEY = str(uuid4())
PAYMENT: dict[str, object] = {
    "amount": "1490.00",
    "currency": "RUB",
    "description": "Order 4815",
    "metadata": {"order_id": "4815"},
    "webhook_url": HOOK_URL,
}

received: list[tuple[float, str, bytes]] = []


class Shop(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        assert self.path == "/hook"
        body = self.rfile.read(int(self.headers["Content-Length"]))
        event = self.headers["Webhook-Id"]
        timestamp = self.headers["Webhook-Timestamp"]
        assert abs(time.time() - int(timestamp)) < 60
        digest = hmac.digest(SECRET, f"{event}.{timestamp}.".encode() + body, "sha256")
        signature = "v1," + base64.b64encode(digest).decode()
        assert hmac.compare_digest(self.headers["Webhook-Signature"], signature)
        received.append((time.monotonic(), event, body))
        self.send_response(503 if len(received) == 1 else 204)
        self.end_headers()


def request(
    method: str,
    path: str,
    expected: int,
    payload: dict[str, object] | None = None,
    *,
    authenticated: bool = True,
) -> tuple[dict[str, object], dict[str, str]]:
    connection = HTTPConnection("127.0.0.1", SETTINGS.app_port, timeout=5)
    headers = HEADERS.copy() if authenticated else {}
    if payload:
        headers["Idempotency-Key"] = KEY
    try:
        connection.request(method, path, json.dumps(payload) if payload else None, headers)
        response = connection.getresponse()
        data = json.loads(response.read())
        assert response.status == expected, (response.status, data)
        assert isinstance(data, dict)
        return data, {k.lower(): v for k, v in response.getheaders()}
    finally:
        connection.close()


async def check_delivery(payment_id: UUID) -> None:
    engine, sessions = database(SETTINGS.database_url())
    try:
        async with asyncio.timeout(5):
            while True:
                async with sessions.begin() as session:
                    state = await session.execute(
                        text("""
                        SELECT attempts_done, notified_at IS NOT NULL,
                               count(*), count(published_at)
                        FROM payments JOIN outbox ON outbox.payment_id = payments.id
                        WHERE payments.id = :payment_id GROUP BY payments.id
                    """),
                        {"payment_id": payment_id},
                    )
                    if state.one() == (2, True, 2, 2):
                        return
                await asyncio.sleep(0.1)
    finally:
        await engine.dispose()


def main() -> None:
    assert SETTINGS.local_docs and HOOK.hostname == "api" and HOOK.port is not None
    with HTTPServer(("0.0.0.0", HOOK.port), Shop) as shop:
        shop.timeout = 25
        request("POST", PATH, 401, PAYMENT, authenticated=False)
        started = time.monotonic()
        receipt, headers = request("POST", PATH, 202, PAYMENT)
        location = headers["location"]
        assert receipt["status"] == "pending"
        assert location == f"{PATH}/{receipt['payment_id']}"
        request("GET", location, 401, authenticated=False)
        request("POST", PATH, 409, {**PAYMENT, "amount": "1490.01"})
        for count in [1, 2]:
            shop.handle_request()
            assert len(received) == count, "Missing signed callback"
        assert received[0][0] - started >= 2
        assert received[1][0] - received[0][0] >= 1.95
        assert received[0][1:] == received[1][1:]
        assert received[0][1] == f"completed_{receipt['payment_id']}"
        result, _ = request("GET", location, 200)
        assert result["status"] in {"succeeded", "failed"}
        assert result["processed_at"] is not None
        assert result == {
            **receipt,
            **PAYMENT,
            "status": result["status"],
            "processed_at": result["processed_at"],
        }
        assert json.loads(received[0][2]) == {
            "type": "payment.completed.v1",
            **{
                k: result[k] for k in ["payment_id", "amount", "currency", "processed_at", "status"]
            },
        }
        replay, headers = request("POST", PATH, 202, PAYMENT)
        assert replay == receipt and headers["idempotent-replayed"] == "true"
        asyncio.run(check_delivery(UUID(str(receipt["payment_id"]))))
        print(f"OK {location} status={result['status']}, signed callbacks 503 -> 204, replay OK")


if __name__ == "__main__":
    main()
