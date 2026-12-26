"""Phase 4's exit criterion, as a test: a 7-day backfill reproduces the existing tables.

The commands are called exactly as the Airflow daily DAG calls them (`recheck --date D`,
`transform`, `quality --date D`), against the fake GIOŚ API. Pass 1 is the original week.
Pass 2 is the backfill of the same week. It must call the API zero times and leave every
table, raw and gold, with the same row count and checksum.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import httpx
import pytest
from scripts.table_checksum import checksums, compare

from airledger import cli
from airledger.config import Settings
from tests import fake_gios
from tests.conftest import needs_dbt

REPO = Path(__file__).parents[1]
WEEK = [date(2026, 12, 1) + timedelta(days=n) for n in range(7)]


@dataclass
class World:
    db: Path
    calls: list[str]


def run(*argv: str) -> int:
    return cli.main(list(argv))


def query(db: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(sql).fetchall()


def run_week() -> None:
    for day in WEEK:
        assert run("recheck", "--date", day.isoformat()) == 0
    assert run("transform") == 0
    for day in WEEK:
        assert run("quality", "--date", day.isoformat()) == 0


@pytest.fixture(scope="module")
def world(tmp_path_factory: pytest.TempPathFactory) -> Iterator[World]:
    tmp = tmp_path_factory.mktemp("interval")
    calls: list[str] = []
    patch = pytest.MonkeyPatch()
    env = {
        "AIRLEDGER_SENSOR_IDS": "[1,2]",
        "AIRLEDGER_BRONZE_ROOT": str(tmp / "bronze"),
        "AIRLEDGER_DUCKDB_PATH": str(tmp / "wh.duckdb"),
        "AIRLEDGER_ARCHIVAL_MIN_INTERVAL_S": "0",
        "AIRLEDGER_DBT_PROJECT_DIR": str(REPO / "transform"),
        "DBT_TARGET_PATH": str(tmp / "target"),
    }
    for key, value in env.items():
        patch.setenv(key, value)

    def fake_http(settings: Settings, timeout_s: float) -> httpx.Client:
        transport = httpx.MockTransport(fake_gios.handler(lambda: datetime.now(UTC), calls))
        return httpx.Client(base_url=settings.gios_base_url, transport=transport)

    patch.setattr(cli, "_http", fake_http)
    run_week()  # pass 1: the original week
    yield World(tmp / "wh.duckdb", calls)
    patch.undo()


@needs_dbt
@pytest.mark.dbt
def test_a_seven_day_backfill_reproduces_every_table(world: World) -> None:
    before = checksums(world.db)
    calls_before = len(world.calls)

    run_week()  # pass 2: the backfill of the same week

    assert len(world.calls) == calls_before  # zero API calls: every day had it's markers
    assert compare(before, checksums(world.db)) == []
    assert {"air_raw.gios_measurements_landed_v2", "air_gold.fct_measurement_hourly"} <= set(before)


@needs_dbt
@pytest.mark.dbt
def test_impossible_values_are_quarantined_not_published(world: World) -> None:
    published = query(
        world.db,
        "select count(*) from air_gold.fct_measurement_hourly where value < 0 or value > 2000",
    )
    assert published == [(0,)]
    reasons = query(
        world.db,
        """select quarantine_reason, count(*), min(times_fetched)
           from air_gold.mart_measurement_quarantine group by 1 order by 1""",
    )
    # 9 days in the fact (the first window starts on 29 Nov), one 9999 and one -3 a day
    # Each hour sits in three overlapping 3-day windows, expect near the week's edges
    assert [(r[0], r[1]) for r in reasons] == [("above_plausible_max", 9), ("negative", 9)]
    assert all(r[2] >= 1 for r in reasons)


@needs_dbt
@pytest.mark.dbt
def test_completeness_counts_values_and_quarantined_hours(world: World) -> None:
    rows = query(
        world.db,
        """select sensor_code, hours_present, hours_with_value, hours_quarantined, meets_daily_rule
        from air_gold.mart_sensor_completeness_daily
        where report_date = date '2026-12-03' order by 1""",
    )
    assert rows == [
        ("MpKrakAlKras-PM10-1g", 24, 24, 0, True),
        # two faulty hours never reached the fact: 22 rows, 22 values, still a valid day
        ("MpKrakBujaka-PM10-1g", 22, 22, 2, True),
    ]


@needs_dbt
@pytest.mark.dbt
def test_quality_raises_one_ticket_per_sensor_day_and_never_twice(world: World) -> None:
    ticket = query(
        world.db,
        """select check_name, subject, count(*) from air_raw.pipeline_alerts
        where severity = 'ticket' group by 1, 2""",
    )
    # one per day of week (7) for the faulty sensor; pass 2 (if it ran) added none
    assert ticket == [("values_quarantined", "MpKrakBujaka-PM10-1g", 7)]


@needs_dbt
@pytest.mark.dbt
def test_a_day_with_no_data_at_all_is_a_page(world: World) -> None:
    assert run("quality", "--date", "2026-12-20") == 1
    pages = query(
        world.db,
        "select check_name, subject, run_id from air_raw.pipeline_alerts where severity = 'page'",
    )
    assert pages == [("no_data_for_day", "all_sensors", "2026-12-20")]
