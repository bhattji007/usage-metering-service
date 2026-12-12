SHELL := /bin/bash
.DEFAULT_GOAL := help
COMPOSE := docker compose

.PHONY: help up down logs ps migrate seed seed-small test test-local bench bench-ingest bench-query explain stats reset fmt lint

help: ## Show this help
	@grep -hE '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up: ## Start database + API (runs migrations first). THE one command.
	$(COMPOSE) up -d --build db migrate api
	@echo "waiting for api..."
	@until curl -sf http://localhost:$${API_PORT:-8000}/health/ready >/dev/null 2>&1; do sleep 1; done
	@echo "API ready: http://localhost:$${API_PORT:-8000}/docs"

down: ## Stop everything, keep data
	$(COMPOSE) down

reset: ## Stop everything and DESTROY the database volume
	$(COMPOSE) down -v

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Tail API logs
	$(COMPOSE) logs -f api

migrate: ## Re-run migrations
	$(COMPOSE) run --rm migrate

seed: ## Seed 50M events (SEED_EVENTS overrides)
	$(COMPOSE) --profile seed run --rm seeder

seed-small: ## Seed 1M events for a quick loop
	SEED_EVENTS=1000000 SEED_DAYS=30 $(COMPOSE) --profile seed run --rm seeder

test: ## Run the full test suite in Docker
	$(COMPOSE) --profile test run --rm tests

test-local: ## Run tests against localhost:5432 using the local venv
	.venv/bin/pytest -q

bench-ingest: ## k6 write load test
	$(COMPOSE) --profile bench run --rm k6 run /scripts/ingest.js --summary-export=/results/ingest.json

bench-query: ## k6 read load test
	$(COMPOSE) --profile bench run --rm k6 run /scripts/query.js --summary-export=/results/query.json

bench-mixed: ## k6 mixed read+write load test
	$(COMPOSE) --profile bench run --rm k6 run /scripts/mixed.js --summary-export=/results/mixed.json

bench: bench-ingest bench-query bench-mixed ## Run all load tests

explain: ## Capture EXPLAIN (ANALYZE, BUFFERS) for every query shape
	$(COMPOSE) exec -T db psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-usage} \
		-v ON_ERROR_STOP=1 -f /dev/stdin < bench/explain.sql | tee bench/results/explain.txt

stats: ## Table/index sizes and top queries by total time
	$(COMPOSE) exec -T db psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-usage} \
		-v ON_ERROR_STOP=1 -f /dev/stdin < bench/stats.sql

psql: ## Open a psql shell
	$(COMPOSE) exec db psql -U $${POSTGRES_USER:-postgres} -d $${POSTGRES_DB:-usage}

lint: ## Lint
	.venv/bin/ruff check app seed tests
	.venv/bin/ruff format --check app seed tests

fmt: ## Format
	.venv/bin/ruff format app seed tests
	.venv/bin/ruff check --fix app seed tests
