"""Generate private configuration for a new stack without replacing an existing file."""

import argparse
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe

USERS = {"POSTGRES_USER", "DB_USER", "RABBITMQ_USER"}
SECRETS = {"POSTGRES_PASSWORD", "DB_PASSWORD", "RABBITMQ_PASSWORD", "API_KEY", "WEBHOOK_SECRET"}


def generate(profile: str, target: Path) -> None:
    if target.resolve().is_relative_to(Path.cwd()):
        name = target.name
        if name in {".env.example", ".env.prod.example"} or not (
            name.startswith(".env.") or name.endswith(".env")
        ):
            raise SystemExit("Use .env, .env.<profile> or <profile>.env inside the project")
    template = Path(".env.prod.example" if profile == "prod" else ".env.example")
    config = dict(
        line.split("=", 1)
        for line in template.read_text().splitlines()
        if line and not line.startswith("#")
    )
    for key in USERS:
        config[key] = "u_" + token_hex(10)
    for key in SECRETS:
        config[key] = token_urlsafe(32)
    if profile == "test":
        for name in ("POSTGRES_DB", "RABBITMQ_VHOST"):
            config[name] += "_test"
    if profile == "smoke":
        config["WEBHOOK_TEST_URL"] = f"http://api:{config['WEBHOOK_TEST_PORT']}/hook"
    try:
        fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        if not target.is_file() or target.is_symlink():
            raise
        return
    with os.fdopen(fd, "w") as output:
        for key, value in config.items():
            print(f"{key}={value}", file=output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=("local", "prod", "test", "smoke"))
    parser.add_argument("target", type=Path)
    args = parser.parse_args()
    generate(args.profile, args.target)
