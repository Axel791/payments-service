DOCKER_COMPOSE ?= $(shell command -v docker-compose >/dev/null && echo docker-compose || echo docker compose)
# Read the selected configuration file even if a shell exports names such as API_KEY.
unexport $(shell sed -n 's/^\([A-Z_]*\)=.*/\1/p' .env.example)
PROD_ENV_FILE ?= .env.prod
LOCAL = $(DOCKER_COMPOSE) -p payments-service-local --env-file .env -f docker-compose.yml -f docker-compose.local.yml
PROD = $(DOCKER_COMPOSE) -p payments-service-prod --env-file "$(PROD_ENV_FILE)" -f docker-compose.yml -f docker-compose.prod.yml

.PHONY: up down logs docs init-local init-prod prod-up prod-down lint test smoke

init-local:
	@python3 scripts/init_env.py local .env

init-prod:
	@python3 scripts/init_env.py prod "$(PROD_ENV_FILE)"

up: init-local
	$(LOCAL) up --build -d --wait

down:
	$(LOCAL) down

logs:
	$(LOCAL) logs --tail 100 -f api consumer

docs:
	@mkdir -p build
	@$(LOCAL) exec -T api python - < scripts/export_docs.py > build/swagger.html
	@echo "Open build/swagger.html"

prod-up:
	$(PROD) up --build -d --wait

prod-down:
	$(PROD) down

lint:
	poetry check --lock
	poetry run ruff format --check .
	poetry run ruff check .
	poetry run mypy
	poetry run lint-imports

test smoke:
	@set -eu; \
	workdir=$$(mktemp -d); \
	project=payments-$@-$$$$; \
	python3 scripts/init_env.py $@ "$$workdir/config"; \
	stack() { $(DOCKER_COMPOSE) -p "$$project" --env-file "$$workdir/config" -f docker-compose.yml -f docker-compose.test.yml "$$@"; }; \
	trap 'stack --profile test down -v --rmi local; rm "$$workdir/config"; rmdir "$$workdir"' EXIT; \
	if [ "$@" = test ]; then \
		stack up --build --abort-on-container-exit --exit-code-from test test; \
	else \
		stack up -d --build --wait --wait-timeout 90; \
		stack exec -T api python - < scripts/smoke.py; \
	fi
