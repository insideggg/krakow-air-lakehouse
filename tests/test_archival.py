"""The backfill must survive being killed at any point, and never call faster than allowed"""

from collections.abc import Callable
from datetime import date
from itertools import pairwise
from urllib.parse import parse_qs

import httpx
import pytest

from airledger.archival import CHECKPOINT_PREFIX, Chunk, plan_chunks, run_backfill
from airledger.bronze import LocalBronzeStore
from airledger.envelope import Envelope
from airledger.gios import GiosClient
from airledger.ratelimit import MinIntervalLimiter
from tests.conftest import FIXTURES, FakeClock, Handler
from tests.test_ratelimit import FakeTime

ARCHIVAL_BODY = (FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8")


def ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, text=ARCHIVAL_BODY)


def markers(store: LocalBronzeStore) -> list[str]:
    return store.list_keys(CHECKPOINT_PREFIX)


def test_plan_is_newest_first_aligned_to_the_end_covers_every_day() -> None:
    # chunk_days = 20 -> covers 480 records (~1 API page)
    # start, end inclusive
    chunks = plan_chunks([1, 2], start=date(2026, 9, 1), end=date(2026, 10, 31), chunk_days=20)
    assert chunks[:2] == [
        Chunk(1, date(2026, 10, 12), date(2026, 10, 31)),
        Chunk(2, date(2026, 10, 12), date(2026, 10, 31)),
    ]
    assert chunks[-1] == Chunk(2, date(2026, 9, 1), date(2026, 9, 1))  # 61 = 20 * 3 + 1
    days = {
        (c.sensor_id, c.first_day.toordinal() + i)
        for c in chunks
        for i in range((c.last_day - c.first_day).days + 1)
    }
    assert len(days) == 2 * 61  # every day of Sep and Oct, once per sensor


def test_a_chunk_asks_for_whole_days_in_end_of_hour_labels() -> None:
    request = Chunk(2750, date(2026, 10, 1), date(2026, 10, 20)).request
    assert request.path == "/archivalData/getDataBySensor/2750"
    # Day 1 Oct is the hours labeled 01:00 .. 2 Oct 00:00 (labels marks the hour's end)
    assert request.params == {"dateFrom": "2026-10-01 01:00", "dateTo": "2026-10-21 00:00"}


def test_a_killed_run_resumes_where_is_stopped(
    make_client: Callable[[Handler], GiosClient], store: LocalBronzeStore, clock: FakeClock
) -> None:
    chunks = plan_chunks([1, 2, 3], start=date(2026, 9, 1), end=date(2026, 10, 31), chunk_days=20)
    calls: list[str] = []

    def dies_on_the_fifth_call(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if len(calls) == 5:
            raise KeyboardInterrupt  # the container is killed mid-run
        return ok(request)

    with pytest.raises(KeyboardInterrupt):
        run_backfill(
            client=make_client(dies_on_the_fifth_call),
            store=store,
            chunks=chunks,
            clock=clock,
            budget_s=3600,
        )
    assert len(markers(store)) == 4

    calls.clear()

    def counts(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return ok(request)

    result = run_backfill(
        client=make_client(counts), store=store, chunks=chunks, clock=clock, budget_s=3600
    )
    assert (result.skipped, result.done, result.remaining) == (4, len(chunks) - 4, 0)
    assert len(calls) == len(chunks) - 4  # no chunk with a marker is fetched again
    assert result.stopped_by == "complete"


def test_the_budget_stops_the_run_cleanly(
    make_client: Callable[[Handler], GiosClient], store: LocalBronzeStore, clock: FakeClock
) -> None:
    t = FakeTime()
    chunks = plan_chunks([1], start=date(2026, 1, 1), end=date(2026, 10, 31), chunk_days=20)

    def slow(request: httpx.Request) -> httpx.Response:
        t.now += 100  # every call takes 100 s
        return ok(request)

    result = run_backfill(
        client=make_client(slow),
        store=store,
        chunks=chunks,
        clock=clock,
        budget_s=250,
        monotonic=t.monotonic,
    )
    assert (result.done, result.stopped_by) == (3, "budget")  # starts at 0, 100, 200
    assert result.remaining == len(chunks) - 3


def test_failures_leave_no_marker_and_three_in_a_row_stop_the_run(
    make_client: Callable[[Handler], GiosClient], store: LocalBronzeStore, clock: FakeClock
) -> None:
    chunks = plan_chunks([1, 2], start=date(2026, 1, 1), end=date(2026, 10, 31), chunk_days=20)
    down = lambda request: httpx.Response(503, text="maintenance")  # noqa: E731

    result = run_backfill(
        client=make_client(down), store=store, chunks=chunks, clock=clock, budget_s=3600
    )
    assert (result.failed, result.done, result.stopped_by) == (3, 0, "failures")
    assert markers(store) == []
    failures = [Envelope.from_json(x) for k in store.list_keys("gios/") for x in store.read(k)]
    assert {e.status for e in failures} == {503}  # the failures are evidence in bronze too


def test_every_attempt_waits_for_the_limiter_retries_included(
    store: LocalBronzeStore, clock: FakeClock
) -> None:
    t = FakeTime()
    seen: list[float] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        seen.append(t.now)
        if len(seen) == 2:
            return httpx.Response(503, text="busy")  # one retryable failure
        return ok(request)

    http = httpx.Client(base_url="https://api.test", transport=httpx.MockTransport(flaky))
    client = GiosClient(
        http,
        sleep=lambda _: None,
        clock=clock,
        limiter=MinIntervalLimiter(30, monotonic=t.monotonic, sleep=t.sleep),
    )
    chunks = plan_chunks([1, 2, 3], start=date(2026, 10, 1), end=date(2026, 10, 20), chunk_days=20)
    run_backfill(client=client, store=store, chunks=chunks, clock=clock, budget_s=3600)
    gaps = [b - a for a, b in pairwise(seen)]
    assert len(seen) == 4  # three chunks plus one retry
    assert min(gaps) >= 30


def test_chunk_parameters_reach_the_api(
    make_client: Callable[[Handler], GiosClient], store: LocalBronzeStore, clock: FakeClock
) -> None:
    queries: list[dict[str, list[str]]] = []

    def record(request: httpx.Request) -> httpx.Response:
        queries.append(parse_qs(request.url.query.decode()))
        return ok(request)

    chunks = [Chunk(2750, date(2026, 10, 1), date(2026, 10, 20))]
    run_backfill(client=make_client(record), store=store, chunks=chunks, clock=clock, budget_s=60)
    assert queries[0]["dateFrom"] == ["2026-10-01 01:00"]
    assert queries[0]["size"] == ["500"]
