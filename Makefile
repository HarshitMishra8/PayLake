# Common tasks. Docker Compose v2 and uv (https://docs.astral.sh/uv/) are the only prerequisites.
COMPOSE := docker compose
.DEFAULT_GOAL := help

.PHONY: help env up demo down reset logs status infra lint test-unit test-integration test bench

help:  ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

env:  ## Create .env from .env.example if missing
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example")

up: env  ## Build and start the whole pipeline
	$(COMPOSE) up -d --build --wait

demo: up  ## Start the pipeline plus the synthetic load generator
	$(COMPOSE) --profile demo up -d generator

down:  ## Stop containers (keeps data)
	$(COMPOSE) --profile demo down

reset:  ## Stop containers AND delete all PayLake data volumes
	$(COMPOSE) --profile demo down --volumes

logs:  ## Follow pipeline logs
	$(COMPOSE) logs -f relay ingestor transformer monitor

status: env  ## Freshness, SLA and processing statistics
	uv run python -m paylake.cli status

infra: env  ## Start only Postgres x2 + Kafka (for integration tests)
	$(COMPOSE) up -d --wait source-db warehouse-db kafka

lint:  ## Ruff lint
	uv run ruff check .

test-unit:  ## Unit tests (no infrastructure)
	uv run pytest tests/unit

test-integration: infra  ## Integration tests against real Postgres + Kafka
	uv run pytest -m integration tests/integration

test: lint test-unit test-integration  ## Everything CI runs

bench: env  ## Benchmark on a FRESH stack (deletes volumes); writes benchmarks/results/
	uv run python scripts/benchmark.py --fresh
