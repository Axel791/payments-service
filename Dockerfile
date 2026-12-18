FROM python:3.13-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

FROM base AS deps
ENV POETRY_VIRTUALENVS_IN_PROJECT=true POETRY_NO_INTERACTION=1
RUN pip install --no-cache-dir poetry==2.4.1
COPY pyproject.toml poetry.lock ./
RUN poetry install --only main --no-root

FROM deps AS test
RUN poetry install --with dev --no-root
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH=/app/src
COPY src ./src
COPY migrations ./migrations
COPY tests ./tests
CMD ["pytest", "-q"]

FROM base AS runtime
RUN groupadd --system app && useradd --system --gid app --uid 10001 --no-create-home app
COPY --from=deps /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH=/app/src
COPY pyproject.toml ./
COPY src ./src
COPY migrations ./migrations
USER app
EXPOSE 8000
CMD ["uvicorn", "payments_service.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
