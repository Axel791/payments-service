from urllib.parse import quote

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from payments_service.modules.payments.infrastructure.webhook import WebhookClient


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(hide_input_in_errors=True)

    database_url: SecretStr | None = None
    postgres_password: SecretStr | None = None

    def database_dsn(self) -> str:
        if self.database_url:
            return self.database_url.get_secret_value()
        if not self.postgres_password:
            raise ValueError("Set DATABASE_URL or POSTGRES_PASSWORD")
        password = quote(self.postgres_password.get_secret_value(), safe="")
        return f"postgresql+asyncpg://payments:{password}@postgres:5432/payments"


class Settings(DatabaseSettings):
    webhook_allowed_urls: str = ""
    webhook_test_url: str | None = None
    webhook_secret: SecretStr | None = None

    def webhooks(self) -> WebhookClient:
        allowed = tuple(url.strip() for url in self.webhook_allowed_urls.split(",") if url.strip())
        secret = self.webhook_secret.get_secret_value() if self.webhook_secret else None
        return WebhookClient(
            allowed_urls=allowed,
            test_url=self.webhook_test_url or None,
            secret=secret or None,
        )


class ApiSettings(Settings):
    api_key: SecretStr = Field(min_length=1)


class WorkerSettings(Settings):
    rabbitmq_url: SecretStr | None = None
    rabbitmq_password: SecretStr | None = None

    def broker_dsn(self) -> str:
        if self.rabbitmq_url:
            return self.rabbitmq_url.get_secret_value()
        if not self.rabbitmq_password:
            raise ValueError("Set RABBITMQ_URL or RABBITMQ_PASSWORD")
        password = quote(self.rabbitmq_password.get_secret_value(), safe="")
        return f"amqp://payments:{password}@rabbitmq:5672/"
