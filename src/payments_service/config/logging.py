import logging
import re
import sys
from types import TracebackType
from urllib.parse import quote

from pydantic import SecretStr

from payments_service.config.settings import RuntimeSettings

_CONNECTION_USERINFO = re.compile(r"(?i)\b((?:amqps?|postgresql(?:\+asyncpg)?)://)[^@/\s]+@")


class PrivateFormatter(logging.Formatter):
    def __init__(self, secrets: tuple[str, ...]) -> None:
        super().__init__("%(asctime)s %(levelname)s %(name)s %(message)s")
        self._hidden = sorted(
            {value for secret in secrets for value in (secret, quote(secret, safe="")) if value},
            key=len,
            reverse=True,
        )

    def format(self, record: logging.LogRecord) -> str:
        # Drivers may use different percent-encoding rules or mask only the password.
        line = _CONNECTION_USERINFO.sub(r"\1[redacted]@", super().format(record))
        for value in self._hidden:
            line = line.replace(value, "[redacted]")
        return line


def configure_logging(settings: RuntimeSettings) -> None:
    secrets = tuple(
        field.get_secret_value()
        for field in vars(settings).values()
        if isinstance(field, SecretStr)
    )
    # Alembic writes its offline SQL script to stdout.
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(PrivateFormatter(secrets))
    handler.setLevel(settings.log_level)
    logging.basicConfig(level=settings.log_level, handlers=[handler], force=True)
    for name in ("aio_pika", "aiormq", "pamqp", "sqlalchemy.engine", "sqlalchemy.pool"):
        logging.getLogger(name).setLevel(max(logging.WARNING, logging.getLogger().level))

    def uncaught(
        kind: type[BaseException], error: BaseException, traceback: TracebackType | None
    ) -> None:
        logging.critical("Unhandled exception", exc_info=(kind, error, traceback))

    sys.excepthook = uncaught
