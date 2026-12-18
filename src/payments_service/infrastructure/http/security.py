import re
import socket
from dataclasses import dataclass
from ipaddress import IPv6Address, ip_address

from aiohttp import ThreadedResolver
from aiohttp.abc import ResolveResult
from yarl import URL

from payments_service.application.errors import InvalidWebhook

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


class PublicResolver(ThreadedResolver):
    async def resolve(
        self, host: str, port: int = 0, family: socket.AddressFamily = socket.AF_UNSPEC
    ) -> list[ResolveResult]:
        # Return the checked addresses to the connector, without a second lookup.
        records = await super().resolve(host, port, family)
        if not records or not all(_public_ip(record["host"]) for record in records):
            raise InvalidWebhook
        return records


def parse_destination(url: str, *, test_url: str | None = None) -> URL:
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
    if target.scheme == "http" and url == test_url:
        return target
    if target.scheme != "https" or not _public_host(host):
        raise InvalidWebhook
    return target


@dataclass(frozen=True)
class WebhookPolicy:
    allowed_urls: tuple[str, ...]
    test_url: str | None

    def validate(self, url: str) -> None:
        self.destination(url)

    def destination(self, url: str) -> URL:
        target = parse_destination(url, test_url=self.test_url)
        if target.scheme == "https" and self.allowed_urls and url not in self.allowed_urls:
            raise InvalidWebhook
        return target
