import pytest
from pydantic import ValidationError

from payments_service.config.settings import ApiSettings, WorkerSettings
from payments_service.container import webhook_policy

PASSWORD = "private@value:/?#%"


@pytest.fixture
def configured(monkeypatch: pytest.MonkeyPatch) -> None:
    for cls in (ApiSettings, WorkerSettings):
        monkeypatch.setitem(cls.model_config, "secrets_dir", None)
    for key, value in {
        "APP_ENV": "local",
        "LOG_LEVEL": "DEBUG",
        "APP_PORT": "8189",
        "POSTGRES_HOST": "database",
        "POSTGRES_PORT": "5544",
        "POSTGRES_DB": "books",
        "DB_USER": "demo_user",
        "DB_PASSWORD": PASSWORD,
        "RABBITMQ_HOST": "broker",
        "RABBITMQ_PORT": "5768",
        "RABBITMQ_VHOST": "orders",
        "RABBITMQ_USER": "demo_worker",
        "RABBITMQ_PASSWORD": PASSWORD,
        "API_KEY": "private_api_key",
        "WEBHOOK_SECRET": "private_signing_key",
        "WEBHOOK_ALLOWED_URLS": "https://shop.example/hook",
    }.items():
        monkeypatch.setenv(key, value)


@pytest.mark.usefixtures("configured")
def test_connections_are_configurable_and_secrets_excluded() -> None:
    from yarl import URL

    api, worker = ApiSettings(), WorkerSettings()
    assert api.local_docs and api.app_port == 8189
    pg = api.database_url()
    assert (pg.username, pg.host, pg.port, pg.database, pg.password) == (
        "demo_user",
        "database",
        5544,
        "books",
        PASSWORD,
    )
    amqp = URL(worker.broker_url())
    assert (amqp.user, amqp.host, amqp.port, amqp.path, amqp.password) == (
        "demo_worker",
        "broker",
        5768,
        "/orders",
        PASSWORD,
    )
    for settings in [api, worker]:
        for secret in [
            "demo_user",
            "demo_worker",
            PASSWORD,
            "private_api_key",
            "private_signing_key",
        ]:
            assert secret not in str(settings) + settings.model_dump_json()


@pytest.mark.usefixtures("configured")
@pytest.mark.parametrize("settings", [ApiSettings, WorkerSettings])
def test_production_rejects_debug_and_test_webhook(
    monkeypatch: pytest.MonkeyPatch, settings: type[ApiSettings] | type[WorkerSettings]
) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    with pytest.raises(ValidationError) as error:
        settings()
    assert PASSWORD not in str(error.value)
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    assert not ApiSettings().local_docs
    settings()
    monkeypatch.setenv("WEBHOOK_TEST_URL", "http://test/hook")
    with pytest.raises(ValidationError):
        settings()


@pytest.mark.usefixtures("configured")
@pytest.mark.parametrize("key", ["DB_USER", "DB_PASSWORD", "POSTGRES_PORT", "API_KEY", "APP_PORT"])
def test_missing_configuration_has_no_fallback(key: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(key)
    with pytest.raises(ValidationError):
        ApiSettings()


@pytest.mark.usefixtures("configured")
@pytest.mark.parametrize(
    "url",
    [
        "",
        "http://shop.example/hook",
        "https://127.0.0.1/hook",
        "https://shop.example/good,https://key@shop.example/bad",
    ],
)
def test_prod_requires_valid_allowlist(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    monkeypatch.setenv("WEBHOOK_ALLOWED_URLS", url)
    for settings in (ApiSettings, WorkerSettings):
        with pytest.raises(ValidationError):
            settings()


@pytest.mark.usefixtures("configured")
def test_api_validates_without_a_signing_key_and_worker_requires_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WEBHOOK_SECRET")
    webhook_policy(ApiSettings()).validate("https://shop.example/hook")
    with pytest.raises(ValidationError):
        WorkerSettings()


@pytest.mark.usefixtures("configured")
@pytest.mark.parametrize("missing", [True, False])
def test_structured_settings_errors_never_include_credentials(
    monkeypatch: pytest.MonkeyPatch, *, missing: bool
) -> None:
    if missing:
        monkeypatch.delenv("POSTGRES_PORT")
    else:
        monkeypatch.setenv("APP_ENV", "prod")
    for settings in (ApiSettings, WorkerSettings):
        with pytest.raises(ValidationError) as error:
            settings()
        output = str(error.value.errors()) + error.value.json()
        for value in (
            PASSWORD,
            "demo_user",
            "demo_worker",
            "private_api_key",
            "private_signing_key",
        ):
            assert value not in output


@pytest.mark.usefixtures("configured")
@pytest.mark.parametrize("setting", ["WEBHOOK_ALLOWED_URLS", "WEBHOOK_TEST_URL"])
def test_invalid_destination_credentials_are_hidden(
    setting: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    monkeypatch.setenv(setting, "https://invalid:private-token@shop.example/hook")
    for settings in (ApiSettings, WorkerSettings):
        with pytest.raises(ValidationError) as error:
            settings()
        assert "private-token" not in str(error.value.errors()) + error.value.json()
