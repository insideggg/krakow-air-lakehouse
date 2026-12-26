"""Runtime settings. Every value comes from the environment (prefix: AIRLEDGER_)."""

from datetime import date
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRLEDGER_", env_file=".env", extra="ignore")

    # Source
    gios_base_url: str = "https://api.gios.gov.pl/pjp-api/v1/rest"
    sensor_ids: list[int] = []  # env form is JSON: AIRLEDGER_SENSOR_IDS=[401,402]
    page_size: int = 500
    http_timeout_s: float = 30.0
    # Archival and metadata: 126.6 s measured for the slowest call
    archival_timeout_s: float = 180.0
    # Documented 2 a minute, not enforced by the server: we enforce it
    archival_min_interval_s: float = 30.0

    # Archival
    backfill_start: date | None = None
    backfill_end: date | None = (
        None  # the day live collection began (2026-11-15) and from this point we move backwards
    )
    backfill_days: int = 365
    backfill_chunk_days: int = 20  # 20 * 24 = 480 rows: one page at page_size 500
    backfill_budget_s: float = 2100.0  # 35 min: the re-check takes ~15min of the 1h timeout
    recheck_days: int = 3
    # Alerts: Cloud Run sets this so a failed job records a ticket itself. Airflow does not:
    # its on_failure_callback records the alert, and two writers would double every page
    alert_on_failure: bool = False
    # Passed verbatim as filter[kod-stacji] to the metadata endpoints. EXACT station codes,
    # comma-separated: the filter is not a prefix match. "MpKrak" matched nothing, and every
    # nightly snapshot until 9 Dec 2026 was an empty list with status 200
    station_filter: str = (
        "MpKrakAlKras,MpKrakBujaka,MpKrakBulwar,MpKrakZloRog,MpKrakOsPias,"
        "MpKrakWadow,MpKrakSwoszo,MpKrakKamien,MpKrakPollan"
    )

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
