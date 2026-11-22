.DEFAULT_GOAL := help
SHELL := /bin/bash

PROJECT ?= $(shell gcloud config get-value project 2>/dev/null)
REGION ?= europe-central2
REGISTRY := $(REGION)-docker.pkg.dev/$(PROJECT)/airledger
TAG     := $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
DBT     := uv run dbt

.PHONY: help sync lint lint-fix lint-format-fix type test dbt-parse-prod verify pipeline app images push deploy run-job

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

images:
	docker build --target pipeline -t $(REGISTRY)/pipeline:$(TAG) .
	docker build --target app -t $(REGISTRY)/app:$(TAG) .

push: images ## push both images to Artifact Registry
	docker push $(REGISTRY)/pipeline:$(TAG)
	docker push $(REGISTRY)/app:$(TAG)

deploy: push
	gcloud run jobs deploy airledger-pipeline \
	  --project $(PROJECT) --region $(REGION) \
	  --image $(REGISTRY)/pipeline:$(TAG) \
	  --service-account airledger-pipeline@$(PROJECT).iam.gserviceaccount.com \
	  --env-vars-file deploy/pipeline.env.yaml \
	  --memory 1Gi --cpu 1 --max-retries 1 --task-timeout 600s
	gcloud run deploy airledger-app \
	  --project $(PROJECT) --region $(REGION) \
	  --image $(REGISTRY)/app:$(TAG) \
	  --service-account airledger-app@$(PROJECT).iam.gserviceaccount.com \
	  --env-vars-file deploy/app.env.yaml \
	  --memory 1Gi --cpu 1 --min-instances 0 --max-instances 2 \
	  --session-affinity --allow-unauthenticated

run-job: ## execute the hosted pipeline once and wait for result
	gcloud run jobs execute airledger-pipeline --project $(PROJECT) --region $(REGION) --wait
