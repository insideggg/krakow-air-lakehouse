"""Step 1 of the pipeline: API -> bronze. No parsing, no validation.

One function does the work for every endpoint: send a list of requests, wrap each
response in an envelope, write one bronze object. The hourly current-data run, the
daily archival re-check, the metadata snapshot and each backfill chunk all call it.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from uuid import uuid4

import structlog

from airledger.bronze import BronzeStore, bronze_prefix
from airledger.clock import Clock
from airledger.envelope import Envelope
from airledger.gios import GiosClient, GiosUnavailable, Page

log = structlog.stdlib.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Request:
    sensor_id: int | None  # None for requests that belong to no sensor (metadata)
    path: str
    params: Mapping[str, str | int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class IngestResult:
    bronze_uri: str
    fetch_date: date
    pages: int
    failed_sensor_ids: tuple[int, ...]
    failed_paths: tuple[str, ...] = ()

    @property
    def ok(self) -> bool:
        return not self.failed_paths


def ingest_requests(
    *,
    client: GiosClient,
    store: BronzeStore,
    source_endpoint: str,
    requests: Sequence[Request],
    clock: Clock,
    key_suffix: str = "",
) -> IngestResult:
    """Send every request and write all responses as one bronze object.

    A request that fails does not stop the others. Its failure is written to bronze
    too, and reported in the result so the caller can exit non-zero.
    """
    started = clock()
    run_id = f"{started:%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    envelopes: list[Envelope] = []
    failed: list[Request] = []

    # Every log line inside this block carries run_id, including lines from gios.py
    # In that way, we treat each log line as an `event` and can filter events by run_id to get a full picture
    with structlog.contextvars.bound_contextvars(run_id=run_id, source_endpoint=source_endpoint):
        for request in requests:
            try:
                pages = list(client.fetch_pages(request.path, request.params))
            except GiosUnavailable as exc:
                # No response at all. Record that too status 0, the error as the body
                pages = [
                    Page(url=request.path, page=0, status=0, body=str(exc), fetched_at=clock())
                ]
            if any(page.status != 200 for page in pages):
                failed.append(request)
            envelopes.extend(
                # Represents 1 loaded page (up to 500 records)
                Envelope(
                    run_id=run_id,
                    source_endpoint=source_endpoint,
                    sensor_id=request.sensor_id,
                    url=page.url,
                    page=page.page,
                    fetched_at=page.fetched_at,
                    status=page.status,
                    body=page.body,
                )
                for page in pages
            )

        key = f"{bronze_prefix(source_endpoint, started.date())}{run_id}{key_suffix}.ndjson.gz"
        uri = store.write(key, (envelope.to_json() for envelope in envelopes))
        failed_sensors = tuple(r.sensor_id for r in failed if r.sensor_id is not None)
        log.info(
            "ingest finished",
            bronze_uri=uri,
            pages=len(envelopes),
            failed_sensor_ids=failed_sensors,
        )
        return IngestResult(
            uri, started.date(), len(envelopes), failed_sensors, tuple(r.path for r in failed)
        )


def ingest_current(
    *, client: GiosClient, store: BronzeStore, sensor_ids: Sequence[int], clock: Clock
) -> IngestResult:
    """Hourly: the current-data window (local midnight two days back to the lastest hour)"""
    requests = [Request(s, f"/data/getData/{s}") for s in sensor_ids]
    return ingest_requests(
        client=client, store=store, source_endpoint="current", requests=requests, clock=clock
    )


def recheck_archival(
    *,
    client: GiosClient,
    store: BronzeStore,
    sensor_ids: Sequence[int],
    clock: Clock,
    day_number: int = 3,
) -> IngestResult:
    """Daily: the last `day_number` * 24 hours from the archival endpoint (Fixed UTC+01:00)
    Catches corrections older than the current window and settles ambiguous DST hours.
    """
    requests = [
        Request(s, f"/archivalData/getDataBySensor/{s}", {"dayNumber": day_number})
        for s in sensor_ids
    ]
    return ingest_requests(
        client=client, store=store, source_endpoint="archival", requests=requests, clock=clock
    )


def ingest_metadata(
    *, client: GiosClient, store: BronzeStore, station_filter: str, clock: Clock
) -> IngestResult:
    """Daily: station and sensor metadata, kept in bronze for dev Phase 3's SCD2 dimensions"""
    params = {"filter[kod-stacji]": station_filter}
    requests = [
        Request(None, "/metadata/stations", params),
        Request(None, "/metadata/sensors", params),
    ]
    return ingest_requests(
        client=client, store=store, source_endpoint="metadata", requests=requests, clock=clock
    )
