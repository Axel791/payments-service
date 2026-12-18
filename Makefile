.PHONY: lint test smoke

lint:
	poetry check --lock
	poetry run ruff format --check .
	poetry run ruff check .
	poetry run mypy
	poetry run lint-imports

test:
	@set -eu; \
	export COMPOSE_PROJECT_NAME=payments-test-$$$$; \
	trap 'docker compose -f docker-compose.test.yml down -v --rmi local' EXIT; \
	docker compose -f docker-compose.test.yml up --build --abort-on-container-exit --exit-code-from test

smoke:
	@set -eu; \
	export COMPOSE_PROJECT_NAME=payments-smoke-$$$$ APP_HOST_PORT=0; \
	export WEBHOOK_TEST_URL=http://api:9090/hook WEBHOOK_SECRET=smoke-secret; \
	trap 'docker compose down -v && docker image rm "$$COMPOSE_PROJECT_NAME-runtime:local" >/dev/null' EXIT; \
	docker compose up -d --build --wait --wait-timeout 90; \
	docker compose exec -T -e WEBHOOK_SECRET api python - < scripts/smoke.py
