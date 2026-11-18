"""Runtime settings. Every value comes from the environment (prefix: AIRLEDGER_)."""

from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRLEDGER_", env_file=".env", extra="ignore")

    # Source
    gios_base_url: str = "https://api.gios.gov.pl/pjp-api/v1/rest"
    sensor_ids: list[int] = []  # env form is JSON: AIRLEDGER_SENSOR_IDS=[401,402]
    page_size: int = 500

    # Bronze: a local folder, or gs://bucket/prefix
    bronze_root: str = "data/bronze"

    # Warehouse
    warehouse: Literal["duckdb", "bigquery"] = "duckdb"
    duckdb_path: Path = Path("data/airledger.duckdb")
    gcp_project: str | None = None
    bq_location: str = "europe-central2"
    raw_dataset: str = "air_raw"
    gold_dataset: str = "air_gold"
    max_bytes_billed: int = 1_000_000_000  # 1 GB ceiling per query

    # Transform
    dbt_target: Literal["dev", "prod"] = "dev"
    dbt_project_dir: Path = Path("transform")

    # App
    demo_sensor_id: int | None = None
