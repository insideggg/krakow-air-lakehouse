"""Code form of contracts/gios_current_v1.yaml and contracts/gios_archival_v1.yaml.

The source's field names live here and nowhere else. If GIOS renames a key,
this module is the single place that breaks, and it breaks before any row is
loaded.
---
Schema violations fail the run before anything loads.
Unknown fields only warn, because the raw response is already saved.
And nullable fields are still required keys, so a rename cannot turn into silent NULLs.
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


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
