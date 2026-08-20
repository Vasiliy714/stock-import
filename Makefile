.PHONY: up down logs test lint format typecheck check migrate

COMPOSE = docker compose -p stock-import

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f api worker beat

migrate:
	$(COMPOSE) run --rm api alembic upgrade head

TEST_DATABASE_URL ?= postgresql+psycopg://stock:stock@postgres:5432/stock_import_test

test:
	$(COMPOSE) run --rm -e DATABASE_URL=$(TEST_DATABASE_URL) api pytest -q

lint:
	$(COMPOSE) run --rm --no-deps api ruff check src tests

format:
	$(COMPOSE) run --rm --no-deps api ruff format src tests

typecheck:
	$(COMPOSE) run --rm --no-deps api mypy src/stock_import

check: lint typecheck test
