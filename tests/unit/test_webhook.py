import socket
from unittest.mock import AsyncMock

import pytest
from aiohttp import ThreadedResolver
from aiohttp.abc import ResolveResult

from payments_service.modules.payments.domain.errors import InvalidWebhook
from payments_service.modules.payments.infrastructure.webhook import WebhookClient, _PublicResolver


@pytest.mark.parametrize(
    "url",
    [
        "https://shop.example/hooks/payments",
        "https://shop.example:8443/notify",
        "https://8.8.8.8",
        "https://[2001:4860:4860::8888]/hook",
    ],
)
def test_public_https_is_accepted_without_dns(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected_lookup(*args: object, **kwargs: object) -> None:
        pytest.fail("DNS resolution during payment creation")

    monkeypatch.setattr(socket, "getaddrinfo", unexpected_lookup)
    WebhookClient(allowed_urls=(), test_url=None, secret=None).validate(url)


@pytest.mark.parametrize(
    "url",
    [
        "http://shop.example/notify",
        "ftp://shop.example/notify",
        "https://",
        "https://@shop.example",
        "https://:password@shop.example",
        "https://user@shop.example",
        "https://shop.example:0/",
        "https://shop.example:65536/",
        "https://shop.example:invalid/",
        "https://shop.example/?",
        "https://shop.example/?id=42",
        "https://shop.example/#section",
        "https://shop.example/\n",
        "https://shop.example\\@example.com/",
        "https://shop..example/",
        "https://localhost/",
        "https://api.localhost./",
        "https://host.docker.internal/",
        "https://postgres/",
        "https://127.0.0.1/",
        "https://127.0.0.1./",
        "https://127.1/",
        "https://0x7f.0x0.0x0.0x1/",
        "https://2130706433/",
        "https://10.0.0.1/",
        "https://100.64.1.10/",
        "https://169.254.169.254/",
        "https://224.0.0.1/",
        "https://[::1]/",
        "https://[::ffff:127.0.0.1]/",
        "https://[64:ff9b::7f00:1]/",
        "https://[fe80::1%25en0]/",
        "https://[fec0::1]/",
        "https://[ff02::1]/",
    ],
)
def test_allowlist_never_overrides_public_address_policy(url: str) -> None:
    client = WebhookClient(allowed_urls=(url,), test_url=None, secret=None)
    with pytest.raises(InvalidWebhook):
        client.validate(url)


def test_only_the_exact_configured_urls_are_permitted() -> None:
    url = "https://shop.example/hooks"
    local = "http://host.docker.internal:8001/hooks"
    client = WebhookClient(allowed_urls=(url,), test_url=local, secret=None)
    client.validate(url)
    client.validate(local)
    for other in (
        url + "/",
        url + "/../hooks",
        "https://shop.example:444/hooks",
        "https://other.example/hooks",
        local + "/",
        "http://host.docker.internal:8002/hooks",
        "http://127.0.0.1:8001/hooks",
    ):
        with pytest.raises(InvalidWebhook):
            client.validate(other)


async def test_dns_checked_on_each_attempt_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    public = ResolveResult(
        hostname="shop.example", host="8.8.8.8", port=443, family=socket.AF_INET, proto=0, flags=0
    )
    private = ResolveResult(
        hostname="shop.example", host="::1", port=443, family=socket.AF_INET6, proto=0, flags=0
    )
    lookup = AsyncMock(side_effect=[[public], [public, private]])
    monkeypatch.setattr(ThreadedResolver, "resolve", lookup)
    resolver = _PublicResolver()
    assert await resolver.resolve("shop.example", 443) == [public]
    with pytest.raises(InvalidWebhook):
        await resolver.resolve("shop.example", 443)
    assert lookup.await_count == 2
