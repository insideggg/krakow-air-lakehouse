"""Metadata snapshots: the contract (two date formats), the loader, and idempotency.

The fixtures are SYNTHETIC: built from the probe notes (Q10), not copied from a real
response. Replace them with your probe's meta_stations.json and meta_sensors.json bodies
once scripts/check_metadata_keys.py reports no differences.
"""

import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from airledger.bronze import LocalBronzeStore
from airledger.contracts import (
    ContractViolation,
    metadata_records,
    parse_sensor_metadata,
    parse_station_metadata,
)
from airledger.envelope import Envelope
from airledger.metadata import load_metadata_date, metadata_kind, parse_metadata_envelope
from airledger.warehouse.base import SENSOR_SNAPSHOTS, STATION_SNAPSHOTS
from airledger.warehouse.duckdb_wh import DuckDBWarehouse
from tests.conftest import FIXTURES

# in real GIOS its a plain text, our FIXTURES are already json
STATIONS = (FIXTURES / "metadata_stations_synthetic.json").read_text(encoding="utf-8")
SENSORS = (FIXTURES / "metadata_sensors_synthetic.json").read_text(encoding="utf-8")
BASE = "https://api.gios.gov.pl/pjp-api/v1/rest"
FETCHED = datetime(2026, 12, 8, 2, 10, tzinfo=UTC)


def envelope(path: str, body: str, *, status: int = 200) -> Envelope:
    return Envelope(
        run_id="20261204T021000Z-meta",
        source_endpoint="metadata",
        sensor_id=None,
        url=f"{BASE}{path}?filter%5Bkod-stacji%5D=MpKrak&page=0&size=500",
        page=0,
        fetched_at=FETCHED,
        status=status,
        body=body,
    )


def test_station_dates_are_iso_and_blank_old_codes_are_null() -> None:
    stations = {s.station_code: s for s in parse_station_metadata(STATIONS)}
    assert stations["MpKrakAlKras"].opened_on == date(2003, 1, 1)
    assert stations["MpKrakAlKras"].old_station_code is None
    assert stations["MpKrakKamien"].old_station_code == "MpKrakDietla"
    assert stations["MpKrakAlKras"].latitude == pytest.approx(50.057678)


def test_sensor_dates_are_month_first() -> None:
    sensors = {s.sensor_code: s for s in parse_sensor_metadata(SENSORS)}
    closed = sensors["MpKrakBujaka-PM2.5-1g"]
    assert closed.opened_on == date(2010, 3, 22)
    assert closed.closed_on == date(2019, 12, 31)
    assert sensors["MpKrakAlKras-PM10-1g"].closed_on is None


def test_a_day_first_date_breaks_the_contract() -> None:
    body = STATIONS.replace("03/22/2010", "22/03/2010")
    with pytest.raises(ContractViolation, match="sensor"):
        parse_sensor_metadata(body)


def test_a_page_must_hold_exactly_one_list() -> None:
    two_lists = json.dumps({"a": [], "b": []})
    with pytest.raises(ContractViolation, match="found 2"):
        metadata_records(two_lists)


def test_the_request_path_decides_the_kind() -> None:
    assert metadata_kind(f"{BASE}/metadata/stations?page=0") == "stations"
    assert metadata_kind(f"{BASE}/metadata/sensors") == "sensors"
    assert metadata_kind(f"{BASE}/data/getData/1") is None


def test_a_failed_response_yields_no_rows() -> None:
    parsed = parse_metadata_envelope(
        envelope("/metadata/stations", "timeout", status=0),
        bronze_uri="file:///x",
        fetch_date=date(2026, 12, 8),
    )
    assert (parsed.stations, parsed.sensors) == ([], [])


def test_load_is_idempotent_per_table(tmp_path: Path) -> None:
    store = LocalBronzeStore(tmp_path / "bronze")
    key = "gios/metadata/fetch_date=2026-12-08/20261204T021000Z-meta.ndjson.gz"
    store.write(
        key,
        [
            envelope("/metadata/stations", STATIONS).to_json(),
            envelope("/metadata/sensors", SENSORS).to_json(),
        ],
    )
    wh = DuckDBWarehouse(tmp_path / "wh.duckdb", raw_schema="air_raw", gold_schema="air_gold")
    first = load_metadata_date(store=store, sink=wh, fetch_date=date(2026, 12, 8))
    second = load_metadata_date(store=store, sink=wh, fetch_date=date(2026, 12, 8))
    assert (first.station_rows, first.sensor_rows) == (3, 3)
    assert (second.files_loaded, second.files_skipped) == (0, 1)
    assert wh.loaded_bronze_uris(STATION_SNAPSHOTS, date(2026, 12, 8)) == {store.uri(key)}
    assert wh.loaded_bronze_uris(SENSOR_SNAPSHOTS, date(2026, 12, 8)) == {store.uri(key)}


def test_a_crash_between_the_two_tables_is_repaired(tmp_path: Path) -> None:
    """The job died after the station append and before the sensor append"""
    store = LocalBronzeStore(tmp_path / "bronze")
    key = "gios/metadata/fetch_date=2026-12-08/20261204T021000Z-meta.ndjson.gz"
    lines = [
        envelope("/metadata/stations", STATIONS).to_json(),
        envelope("/metadata/sensors", SENSORS).to_json(),
    ]
    store.write(key, lines)
    wh = DuckDBWarehouse(tmp_path / "wh.duckdb", raw_schema="air_raw", gold_schema="air_gold")
    wh.ensure_table(STATION_SNAPSHOTS)
    uri = store.uri(key)
    stations = parse_metadata_envelope(
        Envelope.from_json(lines[0]), bronze_uri=uri, fetch_date=date(2026, 12, 8)
    ).stations
    wh.append_rows(STATION_SNAPSHOTS, uri, stations)  # half that made it

    rerun = load_metadata_date(store=store, sink=wh, fetch_date=date(2026, 12, 8))
    assert (rerun.station_rows, rerun.sensor_rows) == (0, 3)
