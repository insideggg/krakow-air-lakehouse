import json
from datetime import datetime

import pytest

from airledger.contracts import ContractViolation, parse_current_page, parse_page
from tests.conftest import FIXTURES


def test_real_response_matches_the_contract(current_body: str) -> None:
    """The fixture is a real response for sensor 2750, saved during the probe."""
    page = parse_current_page(current_body)
    assert len(page.readings) == 5
    first = page.readings[0]
    assert first.sensor_code == "MpKrakAlKras-PM10-1g"
    assert first.measured_at_local == datetime(2026, 11, 15, 14, 0)  # noqa: DTZ001
    assert first.measured_at_local.tzinfo is None  # naive: the API sends local time
    assert first.value == 8.9


def test_response_metadata_is_ignored(current_body: str) -> None:
    """@context, meta and links sit beside the readings. None of them is a reading field."""
    assert parse_current_page(current_body).unknown_reading_fields() == set()


def _mutate(body: str, change: dict[str, object]) -> str:
    data = json.loads(body)
    data["Lista danych pomiarowych"][0].update(change)
    return json.dumps(data, ensure_ascii=False)


def test_duplicate_context_key_is_harmless(current_body: str) -> None:
    """Real GIOS bodies repeat the "@context" key. Parsing keeps the last one;
    the readings are unaffected because the contract never reads "@context"."""
    data = json.loads(current_body)
    readings = json.dumps(data["Lista danych pomiarowych"], ensure_ascii=False)
    raw = (
        '{"@context":{"meta":"https://schema.org/meta"},"@context":{"links":"x"},'
        f'"Lista danych pomiarowych":{readings},"totalPages":1}}'
    )
    assert raw.count('"@context"') == 2
    page = parse_current_page(raw)
    assert len(page.readings) == 5
    assert page.unknown_reading_fields() == set()


def test_null_value_is_a_missing_reading(current_body: str) -> None:
    page = parse_current_page(_mutate(current_body, {"Wartość": None}))
    assert page.readings[0].value is None


def test_integer_value_is_a_number(current_body: str) -> None:
    page = parse_current_page(_mutate(current_body, {"Wartość": 52}))
    assert page.readings[0].value == 52.0


def test_renamed_value_key_fails_instead_of_loading_nulls(current_body: str) -> None:
    data = json.loads(current_body)
    for reading in data["Lista danych pomiarowych"]:
        reading["Wartosc"] = reading.pop("Wartość")
    with pytest.raises(ContractViolation):
        parse_current_page(json.dumps(data, ensure_ascii=False))


@pytest.mark.parametrize(
    "change",
    [
        {"Wartość": "41.2"},  # number became a string
        {"Wartość": True},  # bool is not a measurement
        {"Data": "2026-11-16T10:00:00+01:00"},  # an offset appeared: semantics changed
        {"Data": 1794823200},  # epoch instead of text
    ],
)
def test_type_or_format_change_fails(current_body: str, change: dict[str, object]) -> None:
    with pytest.raises(ContractViolation):
        parse_current_page(_mutate(current_body, change))


def test_unknown_field_is_reported_not_fatal(current_body: str) -> None:
    page = parse_current_page(_mutate(current_body, {"Flaga": "V"}))
    assert page.unknown_reading_fields() == {"Flaga"}


def test_missing_list_key_fails() -> None:
    with pytest.raises(ContractViolation):
        parse_current_page('{"totalPages": 1}')


def test_archival_response_has_its_own_list_key_and_station_name() -> None:
    body = json.loads((FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8"))[
        "body"
    ]
    page = parse_page(body, "archival")
    assert len(page.readings) == 11
    first = page.readings[0]
    assert first.measured_at_local == datetime(2026, 10, 24, 20, 0)  # noqa: DTZ001
    assert first.station_name  # type: ignore[attr-defined]
    with pytest.raises(ContractViolation):
        parse_page(body, "current")  # the archival body does not carry the current list keys


def test_unknown_sensor_is_a_null_list_not_an_error() -> None:
    body = (FIXTURES / "current_unknown_sensor.json").read_text(encoding="utf-8")
    page = parse_page(body, "current")
    assert page.readings == []
    assert page.list_was_null is True


def test_an_endpoint_without_a_contract_is_refused(current_body: str) -> None:
    with pytest.raises(ContractViolation, match="metadata"):
        parse_page(current_body, "metadata")
