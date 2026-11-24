"""What the pipeline and the app need from a warehouse, and nothing more.

Two narrow interfaces instead of one wide one:
- the pipeline writes landing rows
- the app reads finished readings
The app's service account can then be read-only without any code pretending otherwise.
"""

from collections.abc import Sequence
from datetime import date, datetime
from typing import Protocol

from airledger.records import LandingRow, Reading

# v2 (Phase 2, ADR-004) adds measured_at_utc and local_time_issue. A new name, not an
# ALTER: v2 is filled by replaying bronze, and v1 stays readable until v2 is proven
LANDING_TABLE = "gios_measurements_landed_v2"
FACT_TABLE = "fct_measurement_hourly"


class LandingSink(Protocol):
    def ensure_landing_table(self) -> None: ...

    def loaded_bronze_uris(self, bronze_uri: str, fetch_date: date) -> set[str]: ...

    def append_landing(self, rows: Sequence[LandingRow]) -> int:
        """Append the rows of one bronze object, atomically and at most once.

        Returns how many rows were written: 0 if this object was already loaded,
        even by a concurrent run."""
        ...


class ReadingRepo(Protocol):
    def latest_readings(self, sensor_id: int, since: datetime) -> list[Reading]: ...


class Warehouse(LandingSink, ReadingRepo, Protocol):
    """Both roles together. Only the composition root uses this type"""
