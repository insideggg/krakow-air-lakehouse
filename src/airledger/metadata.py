"""Bronze metadata snapshots -> two raw tables, one row per entity per snapshot.

The archival job snapshots /metadata/stations and /metadata/sensors every day (Phase 2).
This module parses those objects into typed rows, the same way landing.py does for
measurements: contract first, then one atomic append per bronze object. The daily
snapshots are the history that dim_station's SCD2 versions are derived from (Phase 3).

A metadata problem never blocks measurements: it runs only in the archival job, after
the measurement load, and its failure is reported, not raised past the job.
"""

from dataclasses import dataclass
from datetime import date
from urllib.parse import urlsplit

import structlog

from airledger.bronze import BronzeStore, bronze_prefix
from airledger.contracts import parse_sensor_metadata, parse_station_metadata
from airledger.envelope import Envelope
from airledger.records import Provenance, SensorSnapshotRow, StationSnapshotRow
from airledger.warehouse.base import SENSOR_SNAPSHOTS, STATION_SNAPSHOTS, LandingSink

log = structlog.stdlib.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class ParsedMetadata:
    stations: list[StationSnapshotRow]
    sensors: list[SensorSnapshotRow]


def metadata_kind(url: str) -> str | None:
    """Which metadata resource a response came from, by the path of the request"""
    path = urlsplit(url).path.rstrip("/")
    if path.endswith("/metadata/stations"):
        return "stations"
    if path.endswith("/metadata/sensors"):
        return "sensors"
    return None


def parse_metadata_envelope(
    envelope: Envelope, *, bronze_uri: str, fetch_date: date
) -> ParsedMetadata:
    """Pure: one metadata envelope in, typed snapshot rows out. Raises ContractViolation."""
    if envelope.status != 200:
        return ParsedMetadata([], [])
    provenance = Provenance(envelope.fetched_at, fetch_date, envelope.run_id, bronze_uri)
    kind = metadata_kind(envelope.url)
    if kind == "stations":
        stations = [
            StationSnapshotRow(
                station_code=m.station_code,
                station_name=m.station_name,
                old_station_code=m.old_station_code,
                station_type=m.station_type,
                area_type=m.area_type,
                voivodeship=m.voivodeship,
                city=m.city,
                address=m.address,
                latitude=m.latitude,
                longitude=m.longitude,
                opened_on=m.opened_on,
                closed_on=m.closed_on,
                provenance=provenance,
            )
            for m in parse_station_metadata(envelope.body)
        ]
        return ParsedMetadata(stations, [])
    if kind == "sensors":
        sensors = [
            SensorSnapshotRow(
                sensor_code=m.sensor_code,
                station_code=m.station_code,
                indicator=m.indicator,
                averaging_time=m.averaging_time,
                opened_on=m.opened_on,
                closed_on=m.closed_on,
                provenance=provenance,
            )
            for m in parse_sensor_metadata(envelope.body)
        ]
        return ParsedMetadata([], sensors)
    log.warning("metadata response from an unknown path", url=envelope.url)
    return ParsedMetadata([], [])


@dataclass(frozen=True, slots=True)
class MetadataLoadResult:
    files_loaded: int
    files_skipped: int
    station_rows: int
    sensor_rows: int


def load_metadata_date(
    *, store: BronzeStore, sink: LandingSink, fetch_date: date
) -> MetadataLoadResult:
    """Load every metadata object of one fetch date. Idempotent per table and object.

    One bronze object holds both responses (stations and sensors), so it is appended to
    two tables. Each append is at most once on its own, so a crash between the two is
    repaired by the next run: the first table skips the object, the second loads it.
    """
    for spec in (STATION_SNAPSHOTS, SENSOR_SNAPSHOTS):
        sink.ensure_table(spec)
    done_stations = sink.loaded_bronze_uris(STATION_SNAPSHOTS, fetch_date)
    done_sensors = sink.loaded_bronze_uris(SENSOR_SNAPSHOTS, fetch_date)
    loaded = skipped = station_rows = sensor_rows = 0

    for key in store.list_keys(bronze_prefix("metadata", fetch_date)):
        uri = store.uri(key)
        if uri in done_stations and uri in done_sensors:
            skipped += 1
            continue
        stations: list[StationSnapshotRow] = []
        sensors: list[SensorSnapshotRow] = []
        for line in store.read(key):
            parsed = parse_metadata_envelope(
                Envelope.from_json(line), bronze_uri=uri, fetch_date=fetch_date
            )
            stations.extend(parsed.stations)
            sensors.extend(parsed.sensors)
        if uri not in done_stations:
            station_rows += sink.append_rows(STATION_SNAPSHOTS, uri, stations)
        if uri not in done_sensors:
            sensor_rows += sink.append_rows(SENSOR_SNAPSHOTS, uri, sensors)
        loaded += 1

    log.info(
        "metadata load finished",
        files_loaded=loaded,
        files_skipped=skipped,
        station_rows=station_rows,
        sensor_rows=sensor_rows,
    )
    return MetadataLoadResult(loaded, skipped, station_rows, sensor_rows)
