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

LANDING_TABLE = "gios_measurements_landed"
FACT_TABLE = "fct_measurement_hourly"


class LandingSink(Protocol):
    def ensure_landing_table(self) -> None: ...

    def loaded_bronze_uris(self, fetch_date: date) -> set[str]: ...

    def append_landing(self, rows: Sequence[LandingRow]) -> int:
        """Append rows automatically and return how many have been written"""
        ...


class ReadingRepo(Protocol):
    def latest_readings(self, sensor_id: int, since: datetime) -> list[Reading]: ...


class Warehouse(LandingSink, ReadingRepo, Protocol):
    """Both roles together. Only the composition root uses this type"""
