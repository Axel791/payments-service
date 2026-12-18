import json

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr

from payments_service.api.v1.validators import parse_payment
from payments_service.config.settings import ApiSettings
from payments_service.main import create_app


def docs_client(api_key: str, *, local: bool) -> AsyncClient:
    settings = ApiSettings(
        app_env="local" if local else "prod",
        log_level="INFO",
        api_key=SecretStr(api_key),
        app_port=8189,
        postgres_host="unused",
        postgres_port=5544,
        postgres_db="unused",
        db_user=SecretStr("unused"),
        db_password=SecretStr("unused"),
        webhook_allowed_urls=SecretStr("https://shop.example/hooks/payments"),
        webhook_test_url=SecretStr(""),
    )
    app = create_app(settings)
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def test_production_has_no_documentation_routes(api_key: str) -> None:
    async with docs_client(api_key, local=False) as client:
        for path in ("/docs", "/openapi.json", "/redoc", "/docs/oauth2-redirect"):
            response = await client.get(path, headers={"X-API-Key": api_key})
            assert response.status_code == 404


@pytest.mark.parametrize("path", ["/docs", "/openapi.json"])
async def test_local_documentation_requires_a_single_valid_key(path: str, api_key: str) -> None:
    async with docs_client(api_key, local=True) as client:
        for values in ([], ["wrong"], [api_key, api_key], ["wrong", api_key]):
            response = await client.get(path, headers=[("X-API-Key", key) for key in values])
            assert response.status_code == 401
            assert api_key not in response.text
        valid = await client.get(path, headers={"X-API-Key": api_key})
        assert valid.status_code == 200
        assert valid.headers["Cache-Control"] == "no-store"
        assert api_key not in valid.text


async def test_local_swagger_embeds_the_payment_contract(api_key: str) -> None:
    headers = {"X-API-Key": api_key}
    async with docs_client(api_key, local=True) as client:
        document = (await client.get("/openapi.json", headers=headers)).json()
        page = await client.get("/docs", headers=headers)

    assert "SwaggerUIBundle" in page.text
    assert "/api/v1/payments" in page.text
    assert "Content-Security-Policy" in page.headers
    assert set(document["paths"]) == {"/api/v1/payments", "/api/v1/payments/{payment_id}"}
    scheme = document["components"]["securitySchemes"]
    assert scheme == {"ApiKey": {"type": "apiKey", "in": "header", "name": "X-API-Key"}}
    create = document["paths"]["/api/v1/payments"]["post"]
    details = document["paths"]["/api/v1/payments/{payment_id}"]["get"]
    assert create["security"] == details["security"] == [{"ApiKey": []}]
    for operation, statuses in [(create, (409, 413, 415)), (details, (404,))]:
        for status in (401, 422, 500, 503, *statuses):
            content = operation["responses"][str(status)]["content"]
            assert set(content) == {"application/problem+json"}
    (key,) = create["parameters"]
    assert key["name"] == "Idempotency-Key" and key["in"] == "header" and key["required"]
    body = create["requestBody"]
    assert body["required"]
    content = body["content"]["application/json"]
    assert set(content["schema"]["required"]) == {
        "amount",
        "currency",
        "description",
        "webhook_url",
    }
    assert parse_payment(json.dumps(content["example"]).encode()).currency == "RUB"


async def test_create_response_documents_only_the_receipt_and_http_headers(api_key: str) -> None:
    async with docs_client(api_key, local=True) as client:
        schema = (await client.get("/openapi.json", headers={"X-API-Key": api_key})).json()
    post = schema["paths"]["/api/v1/payments"]["post"]
    accepted = post["responses"]["202"]
    assert set(accepted["headers"]) == {"Location", "Idempotent-Replayed"}
    ref = accepted["content"]["application/json"]["schema"]["$ref"]
    receipt = schema["components"]["schemas"][ref.split("/")[-1]]
    assert set(receipt["properties"]) == {"payment_id", "status", "created_at"}
    assert set(receipt["required"]) == set(receipt["properties"])
