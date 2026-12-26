"""The project's own data shapes. Adapters accept and return these, never a vendor's type.
---
If the vendor's type (e.g. `Row` from BigQuery) leaked into the app, swapping engines would mean editing the app.
"""

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any


# fetch_date -> the day, using for partitioning
# fetched_at -> when we fetch the raw date (in ingest/bronze phase)
@dataclass(frozen=True, slots=True)
class LandingRow:
    """Grain: one row per sensor, measured hour and fetch"""

    sensor_id: int
    sensor_code: str
    measured_at_local: datetime  # naive, exactly as published
    measured_at_utc: datetime  # end of the averaging hour, timezone-aware UTC (ADR-004)
    local_time_issue: str | None  # "ambiguous" or "nonexistent" when the label names no instant
    value: float | None
    source_endpoint: str
    fetched_at: datetime  # timezone-aware UTC
    fetch_date: date
    run_id: str
    bronze_uri: str

    def as_json(self) -> dict[str, Any]:
        return {
            "sensor_id": self.sensor_id,
            "sensor_code": self.sensor_code,
            "measured_at_local": self.measured_at_local.isoformat(sep=" "),  # "2026-11-15 14:00:00"
            "measured_at_utc": self.measured_at_utc.isoformat(),
            "local_time_issue": self.local_time_issue,
            "value": self.value,
            "source_endpoint": self.source_endpoint,
            "fetched_at": self.fetched_at.isoformat(),  # "2026-11-16T10:05:00+00:00"
            "fetch_date": self.fetch_date.isoformat(),  # "2026-11-16"
            "run_id": self.run_id,
            "bronze_uri": self.bronze_uri,
        }


def _iso(value: date | None) -> str | None:
    return value.isoformat() if value else None


@dataclass(frozen=True, slots=True)
class Provenance:
    """Where and when a raw row came from. Every raw table carries these four columns"""

    fetched_at: datetime  # timezone-aware UTC
    fetch_date: date
    run_id: str
    bronze_uri: str

    def as_json(self) -> dict[str, Any]:
        return {
            "fetched_at": self.fetched_at.isoformat(),
            "fetch_date": self.fetch_date.isoformat(),
            "run_id": self.run_id,
            "bronze_uri": self.bronze_uri,
        }


@dataclass(frozen=True, slots=True)
class StationSnapshotRow:
    """Grain: one row per station per metadata snapshot"""

    station_code: str
    station_name: str
    old_station_code: str | None
    station_type: str | None
    area_type: str | None
    voivodeship: str | None
    city: str | None
    address: str | None
    latitude: float | None
    longitude: float | None
    opened_on: date | None
    closed_on: date | None
    provenance: Provenance

    @property
    def bronze_uri(self) -> str:
        return self.provenance.bronze_uri

    def as_json(self) -> dict[str, Any]:
        return {
            "station_code": self.station_code,
            "station_name": self.station_name,
            "old_station_code": self.old_station_code,
            "station_type": self.station_type,
            "area_type": self.area_type,
            "voivodeship": self.voivodeship,
            "city": self.city,
            "address": self.address,
            "latitude": self.latitude,
            "longitude": self.longitude,
            "opened_on": _iso(self.opened_on),
            "closed_on": _iso(self.closed_on),
            **self.provenance.as_json(),
        }


@dataclass(frozen=True, slots=True)
class SensorSnapshotRow:
    """Grain: one row per sensor per metadata snapshot"""

    sensor_code: str
    station_code: str
    indicator: str | None
    averaging_time: str | None
    opened_on: date | None
    closed_on: date | None
    provenance: Provenance

    @property
    def bronze_uri(self) -> str:
        return self.provenance.bronze_uri

    def as_json(self) -> dict[str, Any]:
        return {
            "sensor_code": self.sensor_code,
            "station_code": self.station_code,
            "indicator": self.indicator,
            "averaging_time": self.averaging_time,
            "opened_on": _iso(self.opened_on),
            "closed_on": _iso(self.closed_on),
            **self.provenance.as_json(),
        }


@dataclass(frozen=True, slots=True)
class AlertRow:
    """Grain: one row per alert (its key), raises at most once"""

    alert_key: str
    severity: str
    source: str
    check_name: str
    subject: str
    message: str | None
    provenance: Provenance

    @property
    def bronze_uri(self) -> str:
        return self.provenance.bronze_uri

    def as_json(self) -> dict[str, Any]:
        return {
            "alert_key": self.alert_key,
            "severity": self.severity,
            "source": self.source,
            "check_name": self.check_name,
            "subject": self.subject,
            "message": self.message,
            **self.provenance.as_json(),
        }


@dataclass(frozen=True, slots=True)
class SensorDayQuality:
    """One row of mart_sensor_completeness_daily, as the quality check reads it"""

    sensor_code: str
    hours_with_value: int
    hours_quarantined: int
    meets_daily_rule: bool


# is using as a schema for fact_table (after dbt transform/)
@dataclass(frozen=True, slots=True)
class Reading:
    """One row of fct_measured_hourly as the app sees it."""

    measured_at_utc: datetime  # timezone-aware UTC
    value: float | None
    last_fetched_at: datetime  # also timezone-aware UTC
