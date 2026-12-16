"""Code form of contracts/gios_current_v1.yaml and contracts/gios_archival_v1.yaml.

The source's field names live here and nowhere else. If GIOS renames a key,
this module is the single place that breaks, and it breaks before any row is
loaded.
---
Schema violations fail the run before anything loads.
Unknown fields only warn, because the raw response is already saved.
And nullable fields are still required keys, so a rename cannot turn into silent NULLs.
"""

import json
from datetime import date, datetime

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
LIST_KEYS = {
    "stations": "Lista metadanych stacji pomiarowych",
    "sensors": "Lista metadanych stanowisk pomiarowych",
}


class ContractViolation(Exception):
    """The source broke the contract. Stop before loading anything"""


class Reading(BaseModel):
    """One hourly reading. Both endpoints share these 3 keys.
    This base covers current endpoint
    """

    model_config = ConfigDict(extra="allow")

    sensor_code: str = Field(alias="Kod stanowiska")
    measured_at_local: datetime = Field(alias="Data")
    # Required key, nullable value. A default here would turn a renamed key
    # into a silent column of NULLs.
    # if renamed to "Wartosc" -> ContractViolation, run stops
    value: float | None = Field(alias="Wartość")

    @field_validator("measured_at_local", mode="before")
    @classmethod
    def _parse_local(cls, raw: object) -> datetime:
        if not isinstance(raw, str):
            raise ValueError("timestamp must be a string")
        # Naive on purpose: the endpoint publishes local wall-clock time with no
        # offset. An offset appearing here would be a contract change.
        return datetime.strptime(raw, TIMESTAMP_FORMAT)  # noqa: DTZ007

    @field_validator("value", mode="before")
    @classmethod
    def _number_or_null(cls, raw: object) -> object:
        if raw is None or (isinstance(raw, int | float) and not isinstance(raw, bool)):
            return raw
        raise ValueError(f"value must be a number or null, got {type(raw).__name__}")


class ArchivalReading(Reading):
    station_name: str = Field(alias="Nazwa stacji")


class Page(BaseModel):
    """What the loader needs from any page, whichever endpoint it came from."""

    model_config = ConfigDict(extra="allow")

    raw_readings: list[Reading] | None

    @property
    def readings(self) -> list[Reading]:
        return self.raw_readings or []

    @property
    def list_was_null(self) -> bool:
        return self.raw_readings is None

    def unknown_reading_fields(self) -> set[str]:
        """Keys the contract does not list. Warn about them; never fail on them"""
        return {key for readings in self.readings for key in (readings.model_extra or {})}


class CurrentPage(Page):
    raw_readings: list[Reading] | None = Field(alias="Lista danych pomiarowych")


class ArchivalPage(Page):
    raw_readings: list[ArchivalReading] | None = Field(  # type: ignore[assignment]
        alias="Lista archiwalnych wyników pomiarów"
    )


_PAGE_BY_ENDPOINT: dict[str, type[Page]] = {"current": CurrentPage, "archival": ArchivalPage}


def parse_page(body: str, source_endpoint: str) -> Page:
    try:
        page_type = _PAGE_BY_ENDPOINT[source_endpoint]
    except KeyError:
        raise ContractViolation(f"no contract for source_endpoint={source_endpoint!r}") from None
    try:
        return page_type.model_validate_json(body)
    except ValidationError as exc:
        raise ContractViolation(str(exc)) from exc


def parse_current_page(body: str) -> Page:
    return parse_page(body, "current")


# --- METADATA: /metadata/stations and /metadata/sensors ---
# Probe Q10: stations use ISO dates (YYYY-MM-DD), sensors use MM/DD/YYYY.

ISO_DATE = "%Y-%m-%d"
US_DATE = "%m/%d/%Y"


def _parse_date(raw: object, fmt: str) -> date | None:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None  # open stations have no closing date
    if not isinstance(raw, str):
        raise ValueError(f"date must be a string, got {type(raw).__name__}")
    # Some responses add a time part; the date is the first 10 characters either way
    return datetime.strptime(raw.strip()[:10], fmt).date()  # noqa: DTZ007


def _parse_coordinate(raw: object) -> float | None:
    if raw is None or raw == "":
        return None
    if isinstance(raw, int | float) and not isinstance(raw, bool):
        return float(raw)
    if isinstance(raw, str):
        return float(raw.replace(",", "."))  # Polish decimal comma, if present
    raise ValueError(f"coordinate must be a number or a string, got {type(raw).__name__}")


class StationMeta(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    station_code: str = Field(alias="Kod stacji")
    station_name: str = Field(alias="Nazwa stacji")
    old_station_code: str | None = Field(default=None, alias="Stary Kod stacji")
    station_type: str | None = Field(default=None, alias="Typ stacji")
    area_type: str | None = Field(default=None, alias="Typ obszaru")
    voivodeship: str | None = Field(default=None, alias="Województwo")
    city: str | None = Field(default=None, alias="Miejscowość")
    address: str | None = Field(default=None, alias="Adres")
    latitude: float | None = Field(default=None, alias="WGS84 φ N")
    longitude: float | None = Field(default=None, alias="WGS84 λ E")
    opened_on: date | None = Field(default=None, alias="Data uruchomienia")
    closed_on: date | None = Field(default=None, alias="Data zamknięcia")

    @field_validator("old_station_code", mode="before")
    @classmethod
    def _blank_is_none(cls, raw: object) -> object:
        return None if raw == "" else raw

    @field_validator("latitude", "longitude", mode="before")
    @classmethod
    def _coordinates(cls, raw: object) -> float | None:
        return _parse_coordinate(raw)

    @field_validator("opened_on", "closed_on", mode="before")
    @classmethod
    def _iso(cls, raw: object) -> date | None:
        return _parse_date(raw, ISO_DATE)


class SensorMeta(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    sensor_code: str = Field(alias="Kod stanowiska")
    station_code: str = Field(alias="Kod stacji")
    indicator: str | None = Field(default=None, alias="Wskaźnik - kod")
    averaging_time: str | None = Field(default=None, alias="Czas uśredniania")
    opened_on: date | None = Field(default=None, alias="Data uruchomienia")
    closed_on: date | None = Field(default=None, alias="Data zamknięcia")

    @field_validator("opened_on", "closed_on", mode="before")
    @classmethod
    def _us(cls, raw: object) -> date | None:
        return _parse_date(raw, US_DATE)


def metadata_records(body: str) -> list[dict[str, object]]:
    """The records of one metadata page.

    The list key's exact name is not pinned yet (check_metadata_keys.py prints it), so
    the page must have exactly one list-valued top-level key. Anything else is a broken
    contract: two lists would make the choice a guess.
    """
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ContractViolation(f"metadata body is not JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ContractViolation("metadata body is not a JSON object")
    lists = [value for value in payload.values() if isinstance(value, list)]
    if len(lists) != 1:
        raise ContractViolation(f"expected one list in a metadata page, found {len(lists)}")
    return [record for record in lists[0] if isinstance(record, dict)]


def _validate_all[M: (StationMeta, SensorMeta)](model: type[M], body: str, what: str) -> list[M]:
    records = metadata_records(body)
    if not records:
        # We always ask for stations that exist, so an empty page is never the truth: it is
        # a filter that matched nothing (status 200, totalPages 0). Loading it would make
        # every station look deleted; failing makes the archival job exit 1 instead
        raise ContractViolation(f"{what} metadata page is empty: the filter matched nothing")
    try:
        return [model.model_validate(record) for record in records]
    except ValidationError as exc:
        raise ContractViolation(f"{what} metadata broke the contract: {exc}") from exc


def parse_station_metadata(body: str) -> list[StationMeta]:
    return _validate_all(StationMeta, body, "station")


def parse_sensor_metadata(body: str) -> list[SensorMeta]:
    return _validate_all(SensorMeta, body, "sensor")
