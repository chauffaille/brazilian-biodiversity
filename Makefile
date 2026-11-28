# Brazilian Biodiversity Intelligence - local stack shortcuts.
# On Windows without `make`, use the same targets via: .\scripts\dev.ps1 <target>
COMPOSE := docker compose
PYTHON  ?= python

.PHONY: help env build up down down-volumes logs ps init smoke-test stats test

help:
	@echo "Targets: env build up down down-volumes logs ps init smoke-test stats test"

env:          ## create .env from .env.example (only if missing)
	@test -f .env || cp .env.example .env

build:
	$(COMPOSE) build

up:           ## build (if needed) and start everything, wait for health checks
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down

down-volumes: ## DANGER: also deletes the Postgres / MinIO / log volumes
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=200

ps:
	$(COMPOSE) ps --all

init:         ## re-run idempotent init jobs on an existing stack
	$(COMPOSE) exec -T postgres sh /docker-entrypoint-initdb.d/10_metadata_tables.sh
	$(COMPOSE) run --rm minio-init
	$(COMPOSE) run --rm airflow-init

smoke-test:
	$(PYTHON) scripts/smoke_test.py

test:         ## unit tests (mocked HTTP / S3 / DB) inside the Airflow image
	$(COMPOSE) run --rm --no-deps -T --entrypoint python airflow-scheduler -m pytest -q -p no:cacheprovider /opt/airflow/tests

stats:
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}"
