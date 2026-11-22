"""The skeleton end to end local adapters: API -> bronze -> landing -> dbt -> app query."""

import json
import os
import subprocess
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import httpx
import pytest

from airledger.bronze import LocalBronzeStore
from airledger.contracts import ContractViolation
from airledger.envelope import Envelope
from airledger.gios import GiosClient
from airledger.ingest import ingest_current
from airledger.landing import load_fetch_date, parse_envelope
from airledger.warehouse.duckdb_wh import DuckDBWarehouse
from tests.conftest import DBT, FakeClock, Handler, needs_dbt

REPO = Path(__file__).parents[1]
LANDING = "air_raw.gios_measurements_landed"


def ok(body: str) -> Handler:
    return lambda request: httpx.Response(200, text=body)


def count(warehouse: DuckDBWarehouse, table: str = LANDING) -> int:
    with duckdb.connect(str(warehouse._path), read_only=True) as con:
        return int(con.execute(f"select count(*) from {table}").fetchone()[0])  # type: ignore[index]


def test_ingest_writes_one_object_with_raw_bodies(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    clock: FakeClock,
    current_body: str,
) -> None:
    result = ingest_current(
        client=make_client(ok(current_body)), store=store, sensor_ids=[401, 402], clock=clock
    )
    keys = store.list_keys("gios/current/fetch_date=2026-11-16/")
    assert len(keys) == 1
    envelopes = [Envelope.from_json(line) for line in store.read(keys[0])]
    assert [e.sensor_id for e in envelopes] == [401, 402]
    assert envelopes[0].body == current_body
    assert envelopes[0].fetched_at == clock.now
    assert result.failed_sensor_ids == ()


def test_one_failing_sensor_does_not_lose_the_others(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    clock: FakeClock,
    current_body: str,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/402"):
            return httpx.Response(500, text="upstream error")
        return httpx.Response(200, text=current_body)

    result = ingest_current(
        client=make_client(handler), store=store, sensor_ids=[401, 402, 403], clock=clock
    )
    assert result.failed_sensor_ids == (402,)
    envelopes = [Envelope.from_json(x) for x in store.read(store.list_keys("gios/")[0])]
    assert [(e.sensor_id, e.status) for e in envelopes] == [(401, 200), (402, 500), (403, 200)]


def test_load_is_idempotent(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
) -> None:
    client = make_client(ok(current_body))
    result = ingest_current(client=client, store=store, sensor_ids=[401], clock=clock)

    first = load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)
    second = load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)

    assert (first.files_loaded, first.rows_loaded) == (1, 5)
    assert (second.files_loaded, second.files_skipped, second.rows_loaded) == (0, 1, 0)
    assert count(warehouse) == 5


def test_a_second_fetch_adds_observations_not_duplicates_of_a_file(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
) -> None:
    client = make_client(ok(current_body))
    ingest_current(client=client, store=store, sensor_ids=[401], clock=clock)
    clock.advance(hours=1)
    result = ingest_current(client=client, store=store, sensor_ids=[401], clock=clock)

    load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)
    assert count(warehouse) == 10  # 5 hours seen twice: landing keeps both observations


def test_contract_violation_loads_nothing_from_that_object(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
) -> None:
    broken = json.dumps({"Lista danych pomiarowych": [{"Kod stanowiska": "x", "Data": "nope"}]})
    result = ingest_current(
        client=make_client(ok(broken)), store=store, sensor_ids=[401], clock=clock
    )
    with pytest.raises(ContractViolation):
        load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)
    assert count(warehouse) == 0
    assert len(store.list_keys("gios/")) == 1  # bronze still keeps the evidence


def test_run_that_straddles_midnight_loads_what_it_fetched(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    current_body: str,
) -> None:
    clock = FakeClock(datetime(2026, 11, 16, 23, 59, 58, tzinfo=UTC))
    result = ingest_current(
        client=make_client(ok(current_body)), store=store, sensor_ids=[401], clock=clock
    )
    clock.advance(seconds=5)  # the load step start on the next UTC day

    wrong = load_fetch_date(store=store, sink=warehouse, fetch_date=clock().date())
    right = load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)

    assert wrong.rows_loaded == 0  # a second look at the clock misses the file (((
    assert right.rows_loaded == 5  # ingest result names the right day


def test_failed_fetch_yields_no_rows() -> None:
    envelope = Envelope(
        run_id="run",
        source_endpoint="current",
        sensor_id=401,
        url="/x",
        page=0,
        fetched_at=datetime(2026, 11, 16, tzinfo=UTC),
        status=500,
        body="upstream error",
    )
    assert parse_envelope(envelope, bronze_uri="file:///x", fetch_date=date(2026, 11, 16)) == []


@pytest.mark.dbt
@needs_dbt
def test_skeleton_end_to_end_with_correction(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
    tmp_path: Path,
) -> None:
    """Two fetches, the second corrects one value. The fact table shows one row
    per hour, with the corrected value"""
    ingest_current(client=make_client(ok(current_body)), store=store, sensor_ids=[401], clock=clock)

    corrected = json.loads(current_body)
    corrected["Lista danych pomiarowych"][0]["Wartość"] = 12.0  # was 8.9
    clock.advance(hours=1)
    result = ingest_current(
        client=make_client(ok(json.dumps(corrected, ensure_ascii=False))),
        store=store,
        sensor_ids=[401],
        clock=clock,
    )
    load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)

    env = {
        **os.environ,
        "AIRLEDGER_DUCKDB_PATH": str(warehouse._path),
        "DBT_TARGET_PATH": str(tmp_path / "dbt-target"),
        "DBT_LOG_PATH": str(tmp_path / "dbt-logs"),
    }
    transform = REPO / "transform"
    subprocess.run(
        [DBT, "build", "--project-dir", str(transform), "--profiles-dir", str(transform),
         "--target", "dev"],
        check=True, env=env, cwd=REPO,
    )  # fmt: skip

    assert count(warehouse) == 10
    assert count(warehouse, "air_gold.fct_measurement_hourly") == 5

    readings = warehouse.latest_readings(401, datetime(2026, 11, 15, tzinfo=UTC))
    assert len(readings) == 5
    newest = readings[-1]
    assert newest.measured_at_utc == datetime(2026, 11, 15, 13, 0, tzinfo=UTC)  # 14:00 Warsaw
    assert newest.value == 12.0  # the correction must won
    assert newest.last_fetched_at == clock.now
