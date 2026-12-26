# syntax=docker/dockerfile:1.7
# Air Ledger on Airflow 3.4.1, local only. The hosted demo stays on Cloud Scheduler (ADR-010).
# Build context is the REPO ROOT (the root .dockerignore allow-list applies):
#   docker compose -f orchestration/docker-compose.yaml build
#
# Two Python environments in one image, on purpose:
#   Airflow's own env (from the base image)  Airflow + providers, pinned by Airflow's constraints
#   /opt/airledger/.venv                     our package + dbt, pinned by uv.lock
# Sharing one env would let Airflow's ~500 pins and dbt's pins break each other on upgrade.
# The DAGs never import our code: they run the `airledger` binary by path
FROM apache/airflow:3.4.1-python3.12

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /usr/local/bin/uv
RUN mkdir -p /opt/airledger/data && chown -R airflow: /opt/airledger
USER airflow

WORKDIR /opt/airledger
ENV UV_PROJECT_ENVIRONMENT=/opt/airledger/.venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy
# Dependencies first: this layer is rebuild only when the lockfile changes
COPY --chown=airflow pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project --extra transform
COPY --chown=airflow src ./src
COPY --chown=airflow transform ./transform
RUN uv sync --frozen --no-dev --extra transform

ENV AIRLEDGER_BIN=/opt/airledger/.venv/bin/airledger \
    AIRLEDGER_DBT_PROJECT_DIR=/opt/airledger/transform \
    DBT_PROFILES_DIR=/opt/airledger/transform \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    AIRLEDGER_BRONZE_ROOT=/opt/airledger/data/bronze \
    AIRLEDGER_DUCKDB_PATH=/opt/airledger/data/airledger.duckdb
WORKDIR /opt/airflow
