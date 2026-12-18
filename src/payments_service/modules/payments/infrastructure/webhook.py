import hmac
import json
import re
import socket
from base64 import b64encode
from dataclasses import dataclass
from datetime import UTC
from ipaddress import IPv6Address, ip_address
from time import time

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, ThreadedResolver
from aiohttp.abc import ResolveResult
from yarl import URL

from payments_service.modules.payments.domain.errors import InvalidWebhook
from payments_service.modules.payments.domain.models import Payment

_TIMEOUT_SECONDS = 5
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


def _public_ip(host: str) -> bool:
    address = ip_address(host)
    if isinstance(address, IPv6Address) and (address.ipv4_mapped or address.is_site_local):
        return False
    return address.is_global and not address.is_reserved and not address.is_multicast


def _public_host(host: str) -> bool:
    # aiohttp connects to IP literals without invoking the DNS resolver.
    host = host.removesuffix(".")
    try:
        return _public_ip(host)
    except ValueError:
        labels = host.split(".")
        return (
            len(host) <= 253
            and len(labels) >= 2
            and all(_DNS_LABEL.fullmatch(label) for label in labels)
            and labels[-1][0].isalpha()
            and labels[-1] not in {"localhost", "local", "internal"}
        )


class _PublicResolver(ThreadedResolver):
    async def resolve(
        self, host: str, port: int = 0, family: socket.AddressFamily = socket.AF_UNSPEC
    ) -> list[ResolveResult]:
        # Return the checked addresses to the connector, without a second lookup.
        records = await super().resolve(host, port, family)
        if not records or not all(_public_ip(record["host"]) for record in records):
            raise InvalidWebhook
        return records


@dataclass(frozen=True)
class WebhookPolicy:
    allowed_urls: tuple[str, ...]
    test_url: str | None

    def validate(self, url: str) -> None:
        self.destination(url)

    def destination(self, url: str) -> URL:
        # Check before parsing: URL normalization may discard empty credentials or controls.
        authority = url.partition("://")[2].partition("/")[0]
        if not url.isprintable() or re.search(r"[\s\\?#]", url) or "@" in authority:
            raise InvalidWebhook
        try:
            target = URL(url)
            host = target.raw_host
            if not host or not target.port or authority.endswith(":") or "%" in host:
                raise InvalidWebhook
        except ValueError:
            raise InvalidWebhook from None
        if target.scheme == "http" and url == self.test_url:
            return target
        if target.scheme != "https" or not _public_host(host):
            raise InvalidWebhook
        if self.allowed_urls and url not in self.allowed_urls:
            raise InvalidWebhook
        return target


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
            resolver = _PublicResolver() if target.scheme == "https" else None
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
