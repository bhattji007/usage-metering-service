SHELL := /bin/bash
.DEFAULT_GOAL := help
COMPOSE := docker compose

.PHONY: help up down logs ps migrate seed seed-small test test-local bench bench-ingest bench-query explain stats reset clean fmt lint

help: ## Show this help
	@grep -hE '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up: ## Start database + API (runs migrations first). THE one command.
	$(COMPOSE) up -d --build db migrate api
	@echo "waiting for api..."
	@# Bounded, not `until ... done`. An unbounded wait on a service that will
	@# never start leaves the user staring at a hung terminal with no output and
	@# no hint about where to look. 90s, then fail loudly with the actual logs.
	@for i in $$(seq 1 90); do \
		curl -sf http://localhost:$${API_PORT:-8000}/health/ready >/dev/null 2>&1 && break; \
		if [ $$i -eq 90 ]; then \
			echo ""; \
			echo "ERROR: API did not become ready within 90s."; \
			echo "Service status:"; $(COMPOSE) ps; \
			echo ""; echo "Last 40 lines of API logs:"; $(COMPOSE) logs --tail=40 api; \
			echo ""; \
			echo "Common causes: port $${API_PORT:-8000} or $${POSTGRES_HOST_PORT:-55432} already in use"; \
			echo "(copy .env.example to .env and change them), or Docker is low on memory/disk."; \
			exit 1; \
		fi; \
		sleep 1; \
	done
	@echo "API ready: http://localhost:$${API_PORT:-8000}/docs"

down: ## Stop everything, keep data
	$(COMPOSE) down

reset: ## Stop everything and DESTROY the database volume
	$(COMPOSE) down -v --remove-orphans

clean: ## reset + remove the images this project built
	$(COMPOSE) down -v --remove-orphans --rmi local

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Tail API logs
	$(COMPOSE) logs -f api

migrate: ## Re-run migrations
	$(COMPOSE) run --rm migrate

# --build on every one-shot target is not redundant.
# `docker compose run` reuses an existing image by name and will NOT rebuild it
# when the source changes, so without this a seeder or test run silently
# executes whatever code was baked in last time -- including code from a
# different clone of this repo that happened to build the same image name.
seed: ## Seed 50M events (SEED_EVENTS overrides)
	$(COMPOSE) --profile seed run --rm --build seeder

seed-small: ## Seed 1M events for a quick loop
	SEED_EVENTS=1000000 SEED_DAYS=30 $(COMPOSE) --profile seed run --rm --build seeder

test: ## Run the full test suite in Docker
	$(COMPOSE) --profile test run --rm --build tests

test-local: ## Run tests against the compose database (port 55432) using the local venv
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
