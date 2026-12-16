.DEFAULT_GOAL := help
SHELL := /bin/bash

PROJECT ?= $(shell gcloud config get-value project 2>/dev/null)
REGION  ?= europe-central2
SHA     := $(shell git rev-parse HEAD 2>/dev/null)
DBT     := uv run dbt

.PHONY: help sync lint lint-fix lint-format-fix type test dbt-parse-prod verify pipeline app run-job run-archival docs freshness full-refresh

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
