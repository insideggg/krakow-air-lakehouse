"""What the pipeline and the app need from a warehouse, and nothing more.

Two narrow interfaces instead of one wide one:
- the pipeline writes landing rows
- the app reads finished readings
The app's service account can then be read-only without any code pretending otherwise.

Phase 3: three raw tables (measurements and two metadata snapshots) need the same
atomic, at-most-once append, so the write side takes a table spec instead of having
one method per table. Each spec lists its columns once, with both engines' types.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Protocol

from airledger.records import Reading, SensorDayQuality


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    duckdb_type: str
    bigquery_type: str
    required: bool = True


@dataclass(frozen=True, slots=True)
class TableSpec:
    """One raw table: its name and columns. Every raw table is partitioned by fetch_date."""

    name: str
    columns: tuple[Column, ...]

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)


def _provenance() -> tuple[Column, ...]:
    """The four columns every raw row carries: where and when it came from."""
    return (
        Column("fetched_at", "timestamptz", "TIMESTAMP"),
        Column("fetch_date", "date", "DATE"),
        Column("run_id", "varchar", "STRING"),
        Column("bronze_uri", "varchar", "STRING"),
    )


# v2 (Phase 2, ADR-004) adds measured_at_utc and local_time_issue.
LANDING = TableSpec(
    "gios_measurements_landed_v2",
    (
        Column("sensor_id", "bigint", "INT64"),
        Column("sensor_code", "varchar", "STRING"),
        Column("measured_at_local", "timestamp", "DATETIME"),
        Column("measured_at_utc", "timestamptz", "TIMESTAMP"),
        Column("local_time_issue", "varchar", "STRING", required=False),
        Column("value", "double", "FLOAT64", required=False),
        Column("source_endpoint", "varchar", "STRING"),
        *_provenance(),
    ),
)

# Grain: one row per station per metadata snapshot (one snapshot a day)
STATION_SNAPSHOTS = TableSpec(
    "gios_station_snapshots",
    (
        Column("station_code", "varchar", "STRING"),
        Column("station_name", "varchar", "STRING"),
        Column("old_station_code", "varchar", "STRING", required=False),
        Column("station_type", "varchar", "STRING", required=False),
        Column("area_type", "varchar", "STRING", required=False),
        Column("voivodeship", "varchar", "STRING", required=False),
        Column("city", "varchar", "STRING", required=False),
        Column("address", "varchar", "STRING", required=False),
        Column("latitude", "double", "FLOAT64", required=False),
        Column("longitude", "double", "FLOAT64", required=False),
        Column("opened_on", "date", "DATE", required=False),
        Column("closed_on", "date", "DATE", required=False),
        *_provenance(),
    ),
)

# Grain: one row per sensor per metadata snapshot
SENSOR_SNAPSHOTS = TableSpec(
    "gios_sensor_snapshots",
    (
        Column("sensor_code", "varchar", "STRING"),
        Column("station_code", "varchar", "STRING"),
        Column("indicator", "varchar", "STRING", required=False),
        Column("averaging_time", "varchar", "STRING", required=False),
        Column("opened_on", "date", "DATE", required=False),
        Column("closed_on", "date", "DATE", required=False),
        *_provenance(),
    ),
)

# Not GIOS data!
# Grain: one row per alert human must see; It goes through bronze uri like everything else
# so it is append-only, at-most-once per alert, and rebuildable.
# fetched_at = when it was raised; run_id = the run or data-interval day it is about
ALERTS = TableSpec(
    "pipeline_alerts",
    (
        Column("alert_key", "varchar", "STRING"),
        Column("severity", "varchar", "STRING"),  # "page" / "ticket"
        Column("source", "varchar", "STRING"),  # "airflow", "cloud_run", "quality"
        Column("check_name", "varchar", "STRING"),
        Column("subject", "varchar", "STRING"),
        Column("message", "varchar", "STRING", required=False),
        *_provenance(),
    ),
)

RAW_TABLES = (LANDING, STATION_SNAPSHOTS, SENSOR_SNAPSHOTS)
FACT_TABLE = "fct_measurement_hourly"
COMPLETENESS_TABLE = "mart_sensor_completeness_daily"


class RawRow(Protocol):
    """Any row headed for a raw table: it knows its source object and its JSON shape"""

    @property
    def bronze_uri(self) -> str: ...

    def as_json(self) -> dict[str, Any]: ...


class LandingSink(Protocol):
    def ensure_table(self, spec: TableSpec) -> None: ...

    def loaded_bronze_uris(self, spec: TableSpec, fetch_date: date) -> set[str]: ...

    def append_rows(self, spec: TableSpec, bronze_uri: str, rows: Sequence[RawRow]) -> int:
        """Append the rows of one bronze object, atomically and at most once.

        Returns how many rows were written: 0 if this object was already loaded,
        even by a concurrent run."""
        ...


class ReadingRepo(Protocol):
    def latest_readings(self, sensor_id: int, since: datetime) -> list[Reading]: ...


class QualityRepo(Protocol):
    def day_quality(self, day: date) -> list[SensorDayQuality]:
        """mert_sensor_completeness_daily for one reporting day, one item per sensor."""
        ...


class Warehouse(LandingSink, ReadingRepo, QualityRepo, Protocol):
    """Both roles together. Only the composition root uses this type"""
