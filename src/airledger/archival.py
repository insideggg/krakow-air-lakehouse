"""The archival backfill: throttled, resumable, safe to kill at any moment.

History older than the current window (about three days) exists only on the archival
endpoint, at 2 requests a minute. A year for 29 sensors is about 550 calls, so the
backfill runs for hours and will be interrupted. It is built so that does not matter:

1. The work is split into chunks: one sensor, a run of whole days, one page.
2. Each finished chunk leaves a marker object in bronze, written after its data.
3. A run lists the markers, skips those chunks and does the rest until its time budget ends.

A crash between the data and the marker means that chunk is fetched again next run. The
duplicate lands under a different bronze_uri and the fact table keeps one row per
sensor-hour, so the cost of a crash is one extra call, never a wrong number.

Phase 4: the daily re-check uses the same machinery. Its chunks are the three days that
end on the run's data-interval day D, in their own marker namespace. Running D again (a
retry, an Airflow backfill) finds the markers, calls nothing, and reloads what they point
to: the same bronze, so the same tables.
"""

import contextlib
import json
import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from time import monotonic as _monotonic

import structlog

from airledger.bronze import BronzeStore, fetch_date_of
from airledger.clock import Clock
from airledger.gios import GiosClient
from airledger.ingest import Request, ingest_requests

log = structlog.stdlib.get_logger(__name__)

CHECKPOINT_ROOT = "_checkpoints"
BACKFILL = "archival_backfill"
RECHECK = "archival_recheck"
CHECKPOINT_PREFIX = f"{CHECKPOINT_ROOT}/{BACKFILL}"
ARCHIVAL_PATH = "/archivalData/getDataBySensor/{sensor_id}"
# Archival labels are fixed UTC+01:00 and mark the END of the averaging hour (probe Q4, Q5),
# so day D is the 24 labels D 01:00 ... D+1 00:00. Both bounds are inclusive (probe Q4:
# 20:00 -> 06:00 returned 11 labels)
LABEL_FORMAT = "%Y-%m-%d %H:%M"
MAX_CONSECUTIVE_FAILURES = 3


@dataclass(frozen=True, slots=True, order=True)
class Chunk:
    sensor_id: int
    first_day: date  # inclusive
    last_day: date  # inclusive as well
    namespace: str = BACKFILL  # which job owns the marker

    @property
    def checkpoint_prefix(self) -> str:
        return f"{CHECKPOINT_ROOT}/{self.namespace}"

    @property
    def marker_key(self) -> str:
        span = f"{self.first_day:%Y%m%d}-{self.last_day:%Y%m%d}"
        return f"{self.checkpoint_prefix}/sensor_id={self.sensor_id}/{span}.ndjson.gz"

    @property
    def key_suffix(self) -> str:
        """Append to the bronze object name; the backfill's format is unchanged"""
        if self.namespace == BACKFILL:
            return f"-s{self.sensor_id}-{self.first_day:%Y%m%d}"
        return f"-recheck-s{self.sensor_id}-{self.last_day:%Y%m%d}"

    @property
    def request(self) -> Request:
        # 2026-11-06 00:00 (covers 23:00-00:00 of Nov 5) -> therefore we use time(1) -> 01:00
        date_from = datetime.combine(self.first_day, time(1))
        date_to = datetime.combine(self.last_day + timedelta(days=1), time(0))
        return Request(
            self.sensor_id,
            ARCHIVAL_PATH.format(sensor_id=self.sensor_id),
            {"dateFrom": f"{date_from:{LABEL_FORMAT}}", "dateTo": f"{date_to:{LABEL_FORMAT}}"},
        )


def plan_chunks(
    sensor_ids: Sequence[int], *, start: date, end: date, chunk_days: int
) -> list[Chunk]:
    """Every chunk from `start` to `end` (inclusive), newest window first.

    Newest first, all sensors per window: if a run stops halfway, every sensor has the
    same recent history, which is what the app shows first. Chunk edges are aligned to
    `end`, keep start and end fixed between runs, or every marker key changes.
    ---
    Example: sensor_ids = [10, 20]
             start = date(2026, 11, 1)
             end = date(2026, 11, 7) (7 days total)
             chunk_days = 3
        1. 7 - (chunk_days - 1) = 5 (5 Nov) -> [5, 6, 7]
        2. move `first` pointer right before 5 -> 4
        Repeat: step 1 and 2
        When reach start or distance between `start` and last < chunk_days -> trunk this window
    """
    if chunk_days < 1:
        raise ValueError("chunk_days must be at least 1")
    chunks: list[Chunk] = []
    last = end
    while last >= start:
        first = max(start, last - timedelta(days=chunk_days - 1))
        chunks.extend(Chunk(sensor_id, first, last) for sensor_id in sensor_ids)
        last = first - timedelta(days=1)
    return chunks


def plan_backfill(
    sensor_ids: Sequence[int], *, start: date, end: date, chunk_days: int, today: date
) -> list[Chunk]:
    """The backfill's whole plan, built from fixed settings.

    `start` and `end` come from settings (AIRLEDGER_BACKFILL_START / AIRLEDGER_BACKFILL_END)
    and are never derived from `today`. A plan that depends on the run date moves every
    chunk edge, and so every marker key, every night: nothing is ever skipped (found on
    3 Dec: skipped=0 on every night). `today` is used for one check only: an end day that
    is not over yet is refused, because its chunk would be marked done while its last
    hours are still missing, and a chunk with a marker is never fetched again.
    """
    if start > end:
        raise ValueError(f"backfill start {start} is after its end {end}")
    if end >= today:
        raise ValueError(f"backfill end {end} must be before today ({today}): that day is not over")
    return plan_chunks(sensor_ids, start=start, end=end, chunk_days=chunk_days)


def plan_recheck(sensor_ids: Sequence[int], *, day: date, days: int, today: date) -> list[Chunk]:
    """The re-check of data-interval day D: `days` whole days ending on D, one chunk a sensor.

    It replaces Phase 2's `dayNumber=3`, which meant "the last 72 hours from the server's
    now": correct only when it ran on time, and impossible to re-run for a past day. A
    window named by D gives the same request whenever it runs. D must be over: its marker
    would otherwise record a day that still has hours to come.
    """
    if days < 1:
        raise ValueError("days must be at least 1")
    if day >= today:
        raise ValueError(f"re-check day {day} must be before today ({today}): that day is not over")
    first = day - timedelta(days=days - 1)
    return [Chunk(sensor_id, first, day, RECHECK) for sensor_id in sensor_ids]


@dataclass(frozen=True, slots=True)
class BackfillResult:
    done: int
    skipped: int
    failed: int
    remaining: int
    fetch_dates: frozenset[date]
    stopped_by: str  # "complete", "budget", "failures"


def run_backfill(
    *,
    client: GiosClient,
    store: BronzeStore,
    chunks: Sequence[Chunk],
    clock: Clock,
    budget_s: float,
    monotonic: Callable[[], float] = _monotonic,
    reload_skipped: bool = False,
) -> BackfillResult:
    """Fetch every chunk without a marker until done, out of time, or API looks down"""
    prefixes = sorted({chunk.checkpoint_prefix for chunk in chunks})
    finished = {key for prefix in prefixes for key in store.list_keys(prefix)}
    todo = [chunk for chunk in chunks if chunk.marker_key not in finished]
    skipped = len(chunks) - len(todo)
    deadline = monotonic() + budget_s
    done = failed = streak = 0
    fetch_dates: set[date] = set()
    stopped_by = "complete"
    # active for cheap 29 objects of `recheck`
    # ignored for `backfill` as there is no need to re-read all already written (~100, 200, 300...) chunks every time
    if reload_skipped:
        for chunk in chunks:
            if chunk.marker_key in finished:
                marker = json.loads(next(iter(store.read(chunk.marker_key))))
                fetch_dates.add(fetch_date_of(marker["bronze_uri"]))

    for chunk in todo:
        if monotonic() >= deadline:
            stopped_by = "budget"
            break
        result = ingest_requests(
            client=client,
            store=store,
            source_endpoint="archival",
            requests=[chunk.request],
            clock=clock,
            key_suffix=chunk.key_suffix,
        )
        fetch_dates.add(result.fetch_date)  # failures land in bronze too
        if not result.ok:
            failed += 1
            streak += 1
            log.warning("chunk failed, will retry next run", chunk=str(chunk))
            # Circuit Breaker -> across different chunks
            if streak >= MAX_CONSECUTIVE_FAILURES:
                stopped_by = "failures"
                break
            continue
        streak = 0
        marker = {"bronze_uri": result.bronze_uri, "complete_at": clock().isoformat()}
        # FileExistsError: a concurrent run finished the same chunk; the work is done either way
        with contextlib.suppress(FileExistsError):
            store.write(chunk.marker_key, [json.dumps(marker)])
        done += 1

    remaining = len(todo) - done  # failed chunk are still to do
    log.info(
        "backfill finished",
        done=done,
        skipped=skipped,
        failed=failed,
        remaining=remaining,
        stopped_by=stopped_by,
    )
    return BackfillResult(done, skipped, failed, remaining, frozenset(fetch_dates), stopped_by)


def run_recheck(
    *,
    client: GiosClient,
    store: BronzeStore,
    sensor_ids: Sequence[int],
    day: date,
    days: int,
    today: date,
    clock: Clock,
) -> BackfillResult:
    """The daily re-check of day D: no timr budget, already-done sensors reloaded, not refetched."""
    return run_backfill(
        client=client,
        store=store,
        chunks=plan_recheck(sensor_ids, day=day, days=days, today=today),
        clock=clock,
        budget_s=math.inf,
        reload_skipped=True,
    )
