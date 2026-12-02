.DEFAULT_GOAL := help
SHELL := /bin/bash

PROJECT ?= $(shell gcloud config get-value project 2>/dev/null)
REGION  ?= europe-central2
SHA     := $(shell git rev-parse --short HEAD 2>/dev/null)
DBT     := uv run dbt

.PHONY: help sync lint lint-fix lint-format-fix type test dbt-parse-prod verify pipeline app run-job run-archival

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
