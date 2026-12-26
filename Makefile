.DEFAULT_GOAL := help
SHELL := /bin/bash

PROJECT ?= $(shell gcloud config get-value project 2>/dev/null)
REGION  ?= europe-central2
SHA     := $(shell git rev-parse HEAD 2>/dev/null)
DBT     := uv run dbt

.PHONY: help sync lint lint-fix lint-format-fix type test dbt-parse-prod verify pipeline app run-job run-archival docs freshness full-refresh dag-env dag-test airflow-up airflow-down airflow-pause backfill checksums drill-start drill-stop fake-gios

help:   ## list target
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

sync:
	uv sync --all-extras

lint:
	uv run ruff format --check
	uv run ruff check .

lint-format-fix:
	uv run ruff format

lint-fix:
	uv run ruff check --fix

type:
	uv run mypy

test:
	uv run pytest -q

dbt-parse-prod: ## prove the BigQuery target parses, no credentials needed
	AIRLEDGER_GCP_PROJECT=ci $(DBT) parse --project-dir transform --profiles-dir transform --target prod

verify: lint type test dbt-parse-prod
	@echo "verify: green"

pipeline: ## local run: real API -> data/bronze (Extract) -> DuckDB (Load) -> dbt (Transform)
	uv run airledger pipeline

app: ## local Streamlit on http://localhost:8501
	uv run streamlit run app/streamlit_app.py

deploy: ## break-glass only: CI deploys every merge to main with the same script
	@[[ -z "$$(git status --porcelain)" ]] || { echo "commit first: a deploy must name a commit"; exit 1; }
	PROJECT=$(PROJECT) REGION=$(REGION) deploy/deploy.sh $(SHA)

run-job: ## execute the hosted pipeline once and wait for result
	gcloud run jobs execute airledger-pipeline --project $(PROJECT) --region $(REGION) --wait

run-archival:
	gcloud run jobs execute airledger-archival --project $(PROJECT) --region $(REGION) --wait

docs: ## build the dbt docs site locally on empty raw tables -> transform/target/static_index.html
	uv run python scripts/empty_warehouse.py data/docs.duckdb
	AIRLEDGER_DUCKDB_PATH=data/docs.duckdb uv run dbt build --project-dir transform --profiles-dir transform --target dev --quiet
	AIRLEDGER_DUCKDB_PATH=data/docs.duckdb uv run dbt docs generate --static --project-dir transform --profiles-dir transform --target dev
	@echo "open transform/target/static_index.html"

freshness: ## is landing within the 2 h SLO? (local DuckDB; prod: AIRLEDGER_DBT_TARGET=prod)
	uv run dbt source freshness --project-dir transform --profiles-dir transform --target $${AIRLEDGER_DBT_TARGET:-dev}

full-refresh: ## hosted: rebuild the incremental fact from all of landing (after an old replay)
	gcloud run jobs execute airledger-pipeline --project $(PROJECT) --region $(REGION) --args transform,--full-refresh --wait

# --- Airflow
AF_VERSION  := 3.4.1
AF_ENV      ?= $(HOME)/.venvs/airledger-airflow
AF_PY       := $(AF_ENV)/bin/python
AF_CONSTR   := https://raw.githubusercontent.com/apache/airflow/constraints-$(AF_VERSION)/constraints-3.12.txt
COMPOSE     := docker compose -f orchestration/docker-compose.yaml
AF          := $(COMPOSE) exec airflow-scheduler airflow
AF_DAGS     := airledger_hourly airledger_daily
FROM        ?= 2026-12-01
TO          ?= 2026-12-07
DRILL_URL   := http://10.255.255.1
CT_PY       := /opt/airledger/.venv/bin/python
CT_DB       := /opt/airledger/data/airledger.duckdb

dag-env:
	[ -x $(AF_PY) ] || uv venv $(AF_ENV) --python 3.12
	uv pip install --python $(AF_PY) -r orchestration/requirements-dags.txt -c $(AF_CONSTR)

dag-test:
	AIRFLOW_HOME=$(AF_ENV)/airflow_home \
	AIRFLOW__CORE__LOAD_EXAMPLES=False \
	AIRFLOW__CORE__DAGS_FOLDER=$(CURDIR)/orchestration/dags \
	PYTHONPATH=$(CURDIR)/orchestration/dags \
	$(AF_PY) -m pytest -q orchestration/tests

airflow-up: ## build + start local Airflow, wait until healthy: http://localhost:8080
	$(COMPOSE) up -d --build --wait --wait-timeout 900
	@echo "Airflow UI: http://localhost:8080"

airflow-down: ## stop Airflow; volumes kept ('down -v' would wipe the warehouse)
	$(COMPOSE) down

airflow-pause: ## pause both DAGs
	for d in $(AF_DAGS); do $(AF) dags pause $$d; done

backfill: ## re-run day intervals FROM..TO (interval starts) e g make backfill FROM=2026-12-01 TO=2026-12-07
	$(AF) dags unpause airledger_daily
	$(AF) backfill create --dag-id airledger_daily --from-date $(FROM) --to-date $(TO) \
	--reprocess-behavior completed --max-active-runs 1

checksums: ## count + hash per table, inside the scheduler: make checksums > before.json
	@$(COMPOSE) exec -T airflow-scheduler $(CT_PY) - --db $(CT_DB) < scripts/table_checksum.py

drill-start: ## drill: point every task at a black-hole IP (Variable gios_base_url)
	$(AF) variables set gios_base_url $(DRILL_URL)

drill-stop:
	$(AF) variables delete gios_base_url

fake-gios: ## deterministic fake GIOS API on :8999 for rehearsals
	uv run python -m tests.fake_gios --port 8999
