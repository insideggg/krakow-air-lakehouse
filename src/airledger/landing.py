"""This is the next step of the pipeline: bronze -> landing. Validates the contract, appends rows
---
Previous phase: API -> bronze (no contract checks, we write a raw data leaving it untouched)
"""

from dataclasses import dataclass
from datetime import date

import structlog

from airledger.bronze import BronzeStore
from airledger.contracts import parse_current_page
from airledger.envelope import Envelope
from airledger.ingest import bronze_prefix
from airledger.records import LandingRow
from airledger.warehouse.base import LandingSink

log = structlog.stdlib.get_logger(__name__)


def parse_envelope(envelope: Envelope, *, bronze_uri: str, fetch_date: date) -> list[LandingRow]:
    """Pure function: 1 bronze `Envelope` in, 1 `LandingRow` out

    - `fetch_date` is the bronze partition being loaded; every row carries it, so
    landing can be pruned and checked by the same date bronze is filed under.
    - Raises ContractViolation if the body does not match the contract.
    - A failed fetch (status != 200) carries no readings and yields no rows.
    """
    if envelope.status != 200:
        return []
    page = parse_current_page(envelope.body)
    if unknown := page.unknown_reading_fields():
        log.warning("fields outside the contract", fields=sorted(unknown))
    return [
        LandingRow(
            sensor_id=envelope.sensor_id,
            sensor_code=reading.sensor_code,
            measured_at_local=reading.measured_at_local,
            value=reading.value,
            source_endpoint=envelope.source_endpoint,
            fetched_at=envelope.fetched_at,
            fetch_date=fetch_date,
            run_id=envelope.run_id,
            bronze_uri=bronze_uri,
        )
        for reading in page.readings
    ]


@dataclass(frozen=True, slots=True)
class LoadResult:
    files_loaded: int
    files_skipped: int
    rows_loaded: int


def load_fetch_date(*, store: BronzeStore, sink: LandingSink, fetch_date: date) -> LoadResult:
    """Load every bronze object of one fetch date that is not landing yet

    One object is one atomic append, an object already present in landing is skipped,
    so running this twice change nothing
    """
    sink.ensure_landing_table()
    already_loaded = sink.loaded_bronze_uris(fetch_date)
    loaded = skipped = rows_loaded = 0

    # bronze store reading
    # [tests]: always rely on fetch_date from `ingest` phase, NO second look at the clock
    # otherwise: there are situations when store won't have a corresponding fetch_date
    # example: ingest starts 2026-11-16 23:59:58 -> load 2026-11-17 00:00:03 (2026-11-17 DO NOT EXIST IN STORE YET)
    for key in store.list_keys(bronze_prefix(fetch_date)):
        uri = store.uri(key)
        if uri in already_loaded:
            skipped += 1
            continue
        rows = [
            row
            for line in store.read(key)
            for row in parse_envelope(
                Envelope.from_json(line), bronze_uri=uri, fetch_date=fetch_date
            )
        ]
        rows_loaded += sink.append_landing(rows)
        loaded += 1

    log.info("load finished", files_loaded=loaded, files_skipped=skipped, rows_loaded=rows_loaded)
    return LoadResult(loaded, skipped, rows_loaded)
