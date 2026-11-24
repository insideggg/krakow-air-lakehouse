"""Step 1 of the pipeline: API -> bronze. No parsing, no validation."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from uuid import uuid4

import structlog

from airledger.bronze import BronzeStore
from airledger.clock import Clock
from airledger.envelope import Envelope
from airledger.gios import GiosClient, GiosUnavailable, Page

log = structlog.stdlib.get_logger(__name__)

SOURCE_ENDPOINT = "current"


def bronze_prefix(endpoint: str, fetch_date: date) -> str:
    return f"gios/{endpoint}/fetch_date={fetch_date:%Y-%m-%d}/"


@dataclass(frozen=True, slots=True)
class IngestResult:
    bronze_uri: str
    fetch_date: date
    pages: int
    failed_sensor_ids: tuple[int, ...]


def ingest_current(
    *, client: GiosClient, store: BronzeStore, sensor_ids: Sequence[int], clock: Clock
) -> IngestResult:
    """Fetch current data for every sensor and write one bronze object.

    A sensor that fails does not stop the others. Its failure is written to
    bronze too, and reported in the result so the caller can exit non-zero.
    """
    started = clock()
    run_id = f"{started:%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    envelopes: list[Envelope] = []
    failed: list[int] = []

    def envelope(sensor_id: int, page: Page) -> Envelope:
        return Envelope(
            run_id=run_id,
            source_endpoint=SOURCE_ENDPOINT,
            sensor_id=sensor_id,
            url=page.url,
            page=page.page,
            fetched_at=page.fetched_at,
            status=page.status,
            body=page.body,
        )

    # Every log line inside this block carries run_id, including lines from gios.py
    # In that way, we treat each log line as an `event` and can filter events by run_id to get a full picture
    with structlog.contextvars.bound_contextvars(run_id=run_id):
        for sensor_id in sensor_ids:
            path = f"/data/getData/{sensor_id}"
            try:
                pages = list(client.fetch_pages(path))
            except GiosUnavailable as exc:
                # No response at all. Record that too: status 0, the error as the body
                pages = [Page(url=path, page=0, status=0, body=str(exc), fetched_at=clock())]
            if any(page.status != 200 for page in pages):
                failed.append(sensor_id)
            envelopes.extend(envelope(sensor_id, page) for page in pages)

        key = f"{bronze_prefix(started.date())}{run_id}.ndjson.gz"
        uri = store.write(key, (envelope.to_json() for envelope in envelopes))
        log.info("ingest finished", bronze_uri=uri, pages=len(envelopes), failed_sensor_ids=failed)
        return IngestResult(uri, started.date(), len(envelopes), tuple(failed))
