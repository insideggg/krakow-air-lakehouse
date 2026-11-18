"""Code form of contracts/gios_current_v1.yaml.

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


class CurrentReading(BaseModel):
    """One hourly reading as the current-data endpoint publishes it"""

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


class CurrentPage(BaseModel):
    """One page of the current-data response"""

    model_config = ConfigDict(extra="allow")

    readings: list[CurrentReading] = Field(alias="Lista danych pomiarowych")

    def unknown_reading_fields(self) -> set[str]:
        """Keys the contract does not list. Warn about them; never fail on them"""
        return {key for readings in self.readings for key in (readings.model_extra or {})}


def parse_current_page(body: str) -> CurrentPage:
    try:
        return CurrentPage.model_validate_json(body)
    except ValidationError as exc:
        raise ContractViolation(str(exc)) from exc
