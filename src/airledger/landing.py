"""This is the next step of the pipeline: bronze -> landing. Validates the contract, appends rows
---
Previous phase: API -> bronze (no contract checks, we write a raw data leaving it untouched)
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta

import structlog

from airledger.bronze import BronzeStore, bronze_prefix
from airledger.contracts import parse_page
from airledger.envelope import Envelope
from airledger.records import LandingRow
from airledger.timezones import to_utc
from airledger.warehouse.base import LANDING, RAW_TABLES, LandingSink

log = structlog.stdlib.get_logger(__name__)

# Endpoints whose bronze objects hold measurements. Metadata is kept in bronze only
MEASUREMENT_ENDPOINTS = ("current", "archival")


@dataclass(frozen=True, slots=True)
class ParsedEnvelope:
    rows: list[LandingRow]
    list_was_null: bool  # HTTP 200 with null list: an unknown sensor, or no data at all


def parse_envelope_detail(
    envelope: Envelope, *, bronze_uri: str, fetch_date: date
) -> ParsedEnvelope:
    """Pure function: 1 bronze `Envelope` in, 1 `LandingRow` out

    - `fetch_date` is the bronze partition being loaded; every row carries it, so
    landing can be pruned and checked by the same date bronze is filed under.
    - Raises ContractViolation if the body does not match the contract.
    - A failed fetch (status != 200) carries no readings and yields no rows.
    """
    if envelope.status != 200:
        return ParsedEnvelope([], list_was_null=False)
    if envelope.sensor_id is None:
        raise ValueError(f"measurement envelope without sensor_id: {envelope.url}")
    page = parse_page(envelope.body, envelope.source_endpoint)
    if unknown := page.unknown_reading_fields():
        log.warning("fields outside the contract", fields=sorted(unknown))
    rows = []
    for reading in page.readings:
        utc, issue = to_utc(reading.measured_at_local, envelope.source_endpoint)
        rows.append(
            LandingRow(
                sensor_id=envelope.sensor_id,
                sensor_code=reading.sensor_code,
                measured_at_local=reading.measured_at_local,
                measured_at_utc=utc,
                local_time_issue=issue.value if issue else None,
                value=reading.value,
                source_endpoint=envelope.source_endpoint,
                fetched_at=envelope.fetched_at,
                fetch_date=fetch_date,
                run_id=envelope.run_id,
                bronze_uri=bronze_uri,
            )
        )
    return ParsedEnvelope(rows, list_was_null=page.list_was_null)


def parse_envelope(envelope: Envelope, *, bronze_uri: str, fetch_date: date) -> list[LandingRow]:
    return parse_envelope_detail(envelope, bronze_uri=bronze_uri, fetch_date=fetch_date).rows


@dataclass(frozen=True, slots=True)
class LoadResult:
    files_loaded: int
    files_skipped: int
    rows_loaded: int
    empty_sensor_ids: tuple[int, ...] = ()

    def __add__(self, other: "LoadResult") -> "LoadResult":
        return LoadResult(
            self.files_loaded + other.files_loaded,
            self.files_skipped + other.files_skipped,
            self.rows_loaded + other.rows_loaded,
            self.empty_sensor_ids + other.empty_sensor_ids,
        )


def load_fetch_date(
    *,
    store: BronzeStore,
    sink: LandingSink,
    fetch_date: date,
    endpoints: Sequence[str] = MEASUREMENT_ENDPOINTS,
) -> LoadResult:
    """Load every bronze object of one fetch date that is not landing yet

    One object is one atomic append, an object already present in landing is skipped,
    so running this twice change nothing
    """
    # Every raw table, not only landing: dbt's staging views read all three, and a fresh
    # dataset must build before the first metadata snapshot exists.
    for spec in RAW_TABLES:
        sink.ensure_table(spec)
    already_loaded = sink.loaded_bronze_uris(LANDING, fetch_date)
    loaded = skipped = rows_loaded = 0
    empty: list[int] = []

    # bronze store reading
    # [tests]: always rely on fetch_date from `ingest` phase, NO second look at the clock
    # otherwise: there are situations when store won't have a corresponding fetch_date
    # example: ingest starts 2026-11-16 23:59:58 -> load 2026-11-17 00:00:03 (2026-11-17 DO NOT EXIST IN STORE YET)
    for endpoint in endpoints:
        for key in store.list_keys(bronze_prefix(endpoint, fetch_date)):
            uri = store.uri(key)
            if uri in already_loaded:
                skipped += 1
                continue
            rows: list[LandingRow] = []
            for line in store.read(key):
                envelope = Envelope.from_json(line)
                parsed = parse_envelope_detail(envelope, bronze_uri=uri, fetch_date=fetch_date)
                rows.extend(parsed.rows)
                if parsed.list_was_null and envelope.sensor_id is not None:
                    empty.append(envelope.sensor_id)
            rows_loaded += sink.append_rows(LANDING, uri, rows)
            loaded += 1

    if empty:
        # HTTP 200 is not "data": an unknown sensor id answer 200 with a null list
        log.warning("responses without a reading list", sensor_ids=sorted(empty))
    log.info("load finished", files_loaded=loaded, files_skipped=skipped, rows_loaded=rows_loaded)
    return LoadResult(loaded, skipped, rows_loaded, tuple(sorted(set(empty))))


def load_range(*, store: BronzeStore, sink: LandingSink, since: date, until: date) -> LoadResult:
    """Load every fetch date from `since` to `until`, inclusive.
    Schema change applied: point the loader at a new landing table and replay bronze"""
    total = LoadResult(0, 0, 0)
    day = since
    while day <= until:
        total += load_fetch_date(store=store, sink=sink, fetch_date=day)
        day += timedelta(days=1)
    return total
