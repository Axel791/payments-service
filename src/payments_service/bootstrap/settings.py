from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL
from yarl import URL as AmqpURL

from payments_service.modules.payments.domain.errors import InvalidWebhook
from payments_service.modules.payments.infrastructure.webhook import WebhookPolicy

Port = Annotated[int, Field(ge=1, le=65535)]
Credential = Annotated[SecretStr, Field(min_length=1, exclude=True, repr=False)]
_SECRETS = Path("/run/secrets")


class RuntimeSettings(BaseSettings):
    model_config = SettingsConfigDict(
        secrets_dir=_SECRETS if _SECRETS.is_dir() else None,
        hide_input_in_errors=True,
    )

    app_env: Literal["local", "prod"]
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"]

    @model_validator(mode="after")
    def validate_logging(self) -> Self:
        if self.app_env == "prod" and self.log_level == "DEBUG":
            raise ValueError("Production does not support DEBUG logging")
        return self


class DatabaseSettings(RuntimeSettings):
    postgres_host: str = Field(min_length=1)
    postgres_port: Port
    postgres_db: str = Field(min_length=1)
    db_user: Credential
    db_password: Credential

    def database_url(self) -> URL:
        return URL.create(
            "postgresql+asyncpg",
            username=self.db_user.get_secret_value(),
            password=self.db_password.get_secret_value(),
            host=self.postgres_host,
            port=self.postgres_port,
            database=self.postgres_db,
        )


class PaymentSettings(DatabaseSettings):
    webhook_allowed_urls: str = ""
    webhook_test_url: str = ""

    @model_validator(mode="after")
    def validate_destinations(self) -> Self:
        policy = self.webhook_policy
        if self.app_env == "prod":
            if self.webhook_test_url:
                raise ValueError("WEBHOOK_TEST_URL is only allowed locally")
            if not policy.allowed_urls:
                raise ValueError("Set WEBHOOK_ALLOWED_URLS in production")
        try:
            for url in policy.allowed_urls:
                policy.validate(url)
        except InvalidWebhook:
            raise ValueError("Invalid destination in WEBHOOK_ALLOWED_URLS") from None
        return self

    @property
    def webhook_policy(self) -> WebhookPolicy:
        urls = tuple(s.strip() for s in self.webhook_allowed_urls.split(",") if s.strip())
        return WebhookPolicy(allowed_urls=urls, test_url=self.webhook_test_url or None)


class ApiSettings(PaymentSettings):
    app_port: Port
    api_key: Credential

    @property
    def local_docs(self) -> bool:
        return self.app_env == "local"


class WorkerSettings(PaymentSettings):
    rabbitmq_host: str = Field(min_length=1)
    rabbitmq_port: Port
    rabbitmq_vhost: str = Field(pattern=r"^[A-Za-z0-9_.-]+$")
    rabbitmq_user: Credential
    rabbitmq_password: Credential
    webhook_secret: Credential

    def broker_url(self) -> str:
        return str(
            AmqpURL.build(
                scheme="amqp",
                host=self.rabbitmq_host,
                port=self.rabbitmq_port,
                user=self.rabbitmq_user.get_secret_value(),
                password=self.rabbitmq_password.get_secret_value(),
                path=f"/{self.rabbitmq_vhost}",
            )
        )
