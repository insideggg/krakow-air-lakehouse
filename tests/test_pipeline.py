"""The skeleton end to end local adapters: API -> bronze -> landing -> dbt -> app query.
current_body -> 5 real API records from FIXTURES."""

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
from airledger.ingest import ingest_current, recheck_archival
from airledger.landing import load_fetch_date, load_range, parse_envelope
from airledger.warehouse.base import LANDING
from airledger.warehouse.duckdb_wh import DuckDBWarehouse
from tests.conftest import DBT, FIXTURES, FakeClock, Handler, needs_dbt

REPO = Path(__file__).parents[1]
LANDING_FQN = "air_raw.gios_measurements_landed_v2"
FACT = "air_gold.fct_measurement_hourly"


def ok(body: str) -> Handler:
    return lambda request: httpx.Response(200, text=body)


def count(warehouse: DuckDBWarehouse, table: str = LANDING.name) -> int:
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


def test_appending_the_same_object_twice_writes_it_ones(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
) -> None:
    """Two runs that both passed the "already loaded" check: the second insert is a no-op"""
    result = ingest_current(
        client=make_client(ok(current_body)), store=store, sensor_ids=[401], clock=clock
    )
    envelope = Envelope.from_json(next(store.read(store.list_keys("gios/")[0])))
    rows = parse_envelope(envelope, bronze_uri=result.bronze_uri, fetch_date=result.fetch_date)
    warehouse.ensure_table(LANDING)
    assert warehouse.append_rows(LANDING, result.bronze_uri, rows) == 5
    assert warehouse.append_rows(LANDING, result.bronze_uri, rows) == 0
    assert count(warehouse) == 5


def test_rows_carry_utc_from_the_loader(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
) -> None:
    result = ingest_current(
        client=make_client(ok(current_body)), store=store, sensor_ids=[401], clock=clock
    )
    load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)
    with duckdb.connect(str(warehouse._path), read_only=True) as con:
        con.execute("set timezone = 'UTC'")
        local, utc = con.execute(
            f"select measured_at_local, measured_at_utc from air_raw.{LANDING.name} order by 1 desc limit 1"
        ).fetchone()  # type: ignore[misc]
        assert local == datetime(2026, 11, 15, 14, 0)  # noqa: DTZ001 - as published
        assert utc == datetime(2026, 11, 15, 13, 0, tzinfo=UTC)  # covered in Python


# --- end to end: bronze -> landing -> dbt, on the nights that break pipelines

ARCHIVAL_BODY = json.loads((FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8"))["body"]  # fmt: skip
LIST = "Lista danych pomiarowych"


def run_dbt(warehouse: DuckDBWarehouse, tmp_path: Path) -> None:
    env = {
        **os.environ,
        "AIRLEDGER_DUCKDB_PATH": str(warehouse._path),
        "DBT_TARGET_PATH": str(tmp_path / "dbt-target"),
        "DBT_LOG_PATH": str(tmp_path / "dbt-logs"),
    }
    transform = REPO / "transform"
    done = subprocess.run(
        [DBT, "--warn-error", "build", "--project-dir", str(transform),
         "--profiles-dir", str(transform), "--target", "dev"],
        env=env, cwd=REPO, capture_output=True, text=True,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout[-4000:]  # dbt's own report when a build fails


def rows(warehouse: DuckDBWarehouse, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(warehouse._path), read_only=True) as con:
        con.execute("set timezone = 'UTC'")
        return con.execute(sql).fetchall()


def build_history(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    clock: FakeClock,
    current_body: str,
) -> None:
    """Four fetches of sensor 401, each one a real-world problem:

    1. current, 15 Nov 14:05 Warsaw: the newest hour (14:00) is still null.
    2. current, one hour later: 14:00 is filled (a late fill), 13:00 changed (a correction).
    3. archival re-check: the October night on the fixed UTC+01:00 clock, both 02:00s present.
    4. current, fetched AFTER the re-check: 02:00 Warsaw, which happened twice. Value 99.0.
       The current window still holds that night for two more days, so in production the
       newest fetch of the ambiguous hour is usually the guess, not the archival row.
    """
    clock.now = datetime(2026, 11, 15, 13, 5, tzinfo=UTC)  # the clients read this clock too
    first = json.loads(current_body)
    first[LIST][0]["Wartość"] = None
    ingest_current(
        client=make_client(ok(json.dumps(first))), store=store, sensor_ids=[401], clock=clock
    )

    second = json.loads(current_body)
    second[LIST][1]["Wartość"] = second[LIST][1]["Wartość"] + 1.0
    clock.advance(hours=1)
    ingest_current(
        client=make_client(ok(json.dumps(second))), store=store, sensor_ids=[401], clock=clock
    )

    clock.now = datetime(2026, 10, 26, 3, 0, tzinfo=UTC)
    recheck_archival(
        client=make_client(ok(ARCHIVAL_BODY)), store=store, sensor_ids=[401], clock=clock
    )

    guess = first[LIST][2] | {"Data": "2026-10-25 02:00:00", "Wartość": 99.0}
    october = {**json.loads(current_body), LIST: [guess]}
    clock.now = datetime(2026, 10, 26, 5, 35, tzinfo=UTC)
    ingest_current(
        client=make_client(ok(json.dumps(october))), store=store, sensor_ids=[401], clock=clock
    )


@pytest.mark.dbt
@needs_dbt
def test_end_to_end_dst_late_fill_and_correction(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
    tmp_path: Path,
) -> None:
    build_history(make_client, store, clock, current_body)
    load_range(store=store, sink=warehouse, since=date(2026, 10, 1), until=date(2026, 11, 30))
    run_dbt(warehouse, tmp_path)

    assert count(warehouse) == 5 + 5 + 1 + 11
    assert count(warehouse, FACT) == 5 + 11  # the flagged 02:00 lost to the archival row

    night = rows(
        warehouse,
        f"""select measured_at_utc, value, source_endpoint, local_time_issue from {FACT}
                where measured_at_utc in ('2026-10-25 00:00:00+00', '2026-10-25 01:00:00+00')
                order by 1""",
    )
    assert [(r[1], r[2], r[3]) for r in night] == [
        (30.9, "archival", None),  # the first 02:00 (CEST): not 99.0, the guess
        (32.7, "archival", None),  # the second 02:00 (CET): an hour no engine kept before
    ]

    changes = rows(
        warehouse,
        "select change_kind, previous_value, new_value from air_gold.mart_value_changes order by 1",
    )
    assert [c[0] for c in changes] == ["correction", "late_fill"]
    # 'late_fill' tuple -> previous_value = None
    assert changes[1][1] is None

    summary = rows(
        warehouse,
        "select seen_twice_with_value, corrected, first_seen_early, late_filled_early,"
        " correction_rate, late_fill_rate, oldest_correction_h"
        " from air_gold.mart_correction_summary",
    )
    # The corrected hour (12:00 UTC) changes in the 14:05 fetch: 2 hours after it
    assert summary == [(4, 1, 1, 1, 0.25, 1.0, 2)]


@pytest.mark.dbt
@needs_dbt
def test_replaying_bronze_rebuilds_identical_tables(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    clock: FakeClock,
    current_body: str,
    tmp_path: Path,
) -> None:
    """The phase 2 exit test: rerunning any day, or everything, gives identical tables"""
    build_history(make_client, store, clock, current_body)
    fact_sql = f"select * from {FACT} order by sensor_id, measured_at_utc"

    def rebuild(name: str, *, twice: bool = False) -> list[tuple[object, ...]]:
        wh = DuckDBWarehouse(
            tmp_path / f"{name}.duckdb", raw_schema="air_raw", gold_schema="air_gold"
        )
        for _ in range(2 if twice else 1):
            load_range(store=store, sink=wh, since=date(2026, 10, 1), until=date(2026, 11, 30))
            run_dbt(wh, tmp_path / name)
        return rows(wh, fact_sql)

    once = rebuild("once")
    assert rebuild("twice", twice=True) == once  # a rerun on top of itself changes nothing
    assert rebuild("fresh") == once  # a rebuild from bronze alone gives the same answer
