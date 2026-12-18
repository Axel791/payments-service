import hmac
import json
from base64 import b64encode
from datetime import UTC
from time import time

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector

from payments_service.application.errors import InvalidWebhook
from payments_service.domain.payment import Payment
from payments_service.infrastructure.http.security import PublicResolver, WebhookPolicy

_TIMEOUT_SECONDS = 5


class WebhookClient:
    def __init__(self, policy: WebhookPolicy, *, secret: str) -> None:
        if not secret:
            raise ValueError("A signing key is required")
        self._policy = policy
        self._secret = secret.encode()

    def _headers(self, payment: Payment, body: bytes) -> dict[str, str]:
        event_id = f"completed_{payment.id}"
        timestamp = str(int(time()))
        headers = {
            "Content-Type": "application/json",
            "Webhook-Id": event_id,
            "Webhook-Timestamp": timestamp,
        }
        signed = f"{event_id}.{timestamp}.".encode() + body
        digest = hmac.digest(self._secret, signed, "sha256")
        headers["Webhook-Signature"] = "v1," + b64encode(digest).decode("ascii")
        return headers

    async def send(self, payment: Payment) -> str | None:
        if payment.processed_at is None:
            return "HOOK_PENDING"
        body = json.dumps(
            {
                "type": "payment.completed.v1",
                "payment_id": str(payment.id),
                "status": payment.status,
                "amount": format(payment.amount, ".2f"),
                "currency": payment.currency,
                "processed_at": payment.processed_at.astimezone(UTC)
                .isoformat()
                .replace("+00:00", "Z"),
            },
            separators=(",", ":"),
        ).encode()
        try:
            target = self._policy.destination(payment.webhook_url)
            resolver = PublicResolver() if target.scheme == "https" else None
            async with (
                ClientSession(
                    connector=TCPConnector(resolver=resolver, use_dns_cache=False),
                    timeout=ClientTimeout(total=_TIMEOUT_SECONDS, ceil_threshold=6),
                    auto_decompress=False,
                    read_bufsize=8192,
                ) as session,
                session.post(
                    target, data=body, headers=self._headers(payment, body), allow_redirects=False
                ) as response,
            ):
                # Only the status matters. Do not consume an untrusted response body.
                response.close()
                return None if 200 <= response.status < 300 else f"HOOK_{response.status}"
        except InvalidWebhook:
            return "HOOK_INVALID_URL"
        except TimeoutError:
            return "HOOK_TIMEOUT"
        except (ClientError, OSError, ValueError):
            return "HOOK_NETWORK"
