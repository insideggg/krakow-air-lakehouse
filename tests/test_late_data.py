"""B08 break-fix, as a test: an hour arrives null, a later re-check fills it.

Real GIOŚ does this: a station sends 07:00 late, so the first archival read has it as null
and the next day's read has the value. Completeness dips to 23/24 and recovers to 24/24,
and nobody is paged or ticketed: 23 hours still meets the 18-hour daily rule, and a null
is a missing value, not a broken pipeline.
"""

import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs

import duckdb
import httpx
import pytest

from airledger import cli
from airledger.config import Settings
from tests import fake_gios
from tests.conftest import needs_dbt

REPO = Path(__file__).parents[1]
LATE_LABEL = "2026-12-03 07:00:00"  # archival clock is UTC+01:00, so 06:00 UTC on 3 Dec
FIRST_WINDOW_END = "2026-12-04 00:00"  # the window of `recheck --date 2026-12-03`


def late_hour_handler(calls: list[str]) -> httpx.MockTransport:
    """The fake API, except 07:00 on 3 Dec is still null in the first window that covers it"""

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        query = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        status, body = fake_gios.respond(request.url.path, query, datetime.now(UTC))
        if "archivalData" in request.url.path and query["dateTo"] == FIRST_WINDOW_END:
            payload = json.loads(body)
            for row in payload["Lista archiwalnych wyników pomiarów"]:
                if row["Data"] == LATE_LABEL:
                    row["Wartość"] = None
            body = json.dumps(payload)
        return httpx.Response(status, text=body)

    return httpx.MockTransport(handle)


def query(db: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(sql).fetchall()


def completeness(db: Path) -> tuple[object, ...]:
    return query(
        db,
        """select hours_present, hours_with_value, meets_daily_rule
        from air_gold.mart_sensor_completeness_daily where report_date = date '2026-12-03'""",
    )[0]


def alerts(db: Path) -> list[tuple[object, ...]]:
    """Every alert ever raises. The table is created by the first alert, so none means []."""
    exists = query(
        db,
        "select count(*) from duckdb_tables() "
        "where schema_name = 'air_raw' and table_name = 'pipeline_alerts'",
    )
    if exists == [(0,)]:
        return []
    return query(db, "select severity, check_name from air_raw.pipeline_alerts")


def use_fake_api(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sensors: str, transport: httpx.MockTransport
) -> Path:
    env = {
        "AIRLEDGER_SENSOR_IDS": sensors,
        "AIRLEDGER_BRONZE_ROOT": str(tmp_path / "bronze"),
        "AIRLEDGER_DUCKDB_PATH": str(tmp_path / "wh.duckdb"),
        "AIRLEDGER_ARCHIVAL_MIN_INTERVAL_S": "0",
        "AIRLEDGER_DBT_PROJECT_DIR": str(REPO / "transform"),
        "DBT_TARGET_PATH": str(tmp_path / "target"),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    def fake_http(settings: Settings, timeout_s: float) -> httpx.Client:
        return httpx.Client(base_url=settings.gios_base_url, transport=transport)

    monkeypatch.setattr(cli, "_http", fake_http)
    return tmp_path / "wh.duckdb"


@pytest.fixture
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    yield use_fake_api(tmp_path, monkeypatch, "[1]", late_hour_handler([]))


@needs_dbt
@pytest.mark.dbt
def test_a_late_hour_dips_completeness_then_recovers_without_paging(db: Path) -> None:
    # day 3 Dec, first read: 07:00 is null
    assert cli.main(["recheck", "--date", "2026-12-03"]) == 0
    assert cli.main(["transform"]) == 0
    assert cli.main(["quality", "--date", "2026-12-03"]) == 0
    assert completeness(db) == (24, 23, True)  # the row exists; its value does not yet
    assert alerts(db) == []  # 23/24 meets the rule - no ticket, no page

    # next day's run re-reads 2 to 4 Dec, and the late value is three now
    assert cli.main(["recheck", "--date", "2026-12-04"]) == 0
    assert cli.main(["transform"]) == 0
    assert completeness(db) == (24, 24, True)
    filled = query(
        db,
        """select value from air_gold.fct_measurement_hourly
        where measured_at_utc = timestamptz '2026-12-03 06:00:00+00'""",
    )
    late_label = datetime(2026, 12, 3, 7)  # noqa: DTZ001 - archival labels are naive +01:00
    assert filled == [(fake_gios.value_at(1, late_label),)]
    assert alerts(db) == []


def silent_day_handler() -> httpx.MockTransport:
    """Sensor 2 published nothing for 3 Dec (labels 3 Dec 01:00 ... 4 Dec 00:00), ever"""

    def silent(label: str) -> bool:
        return "2026-12-03 01:00:00" <= label <= "2026-12-04 00:00:00"

    def handle(request: httpx.Request) -> httpx.Response:
        query = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        status, body = fake_gios.respond(request.url.path, query, datetime.now(UTC))
        if request.url.path.endswith("/archivalData/getDataBySensor/2"):
            payload = json.loads(body)
            key = "Lista archiwalnych wyników pomiarów"
            payload[key] = [row for row in payload[key] if not silent(row["Data"])]
            body = json.dumps(payload)
        return httpx.Response(status, text=body)

    return httpx.MockTransport(handle)


@needs_dbt
@pytest.mark.dbt
def test_a_silent_sensor_day_is_a_zero_not_a_hole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No rows at all is the worst completeness, so it must be the loudest, not invisible"""
    db = use_fake_api(tmp_path, monkeypatch, "[1,2]", silent_day_handler())
    assert cli.main(["recheck", "--date", "2026-12-03"]) == 0
    assert cli.main(["transform"]) == 0
    assert cli.main(["quality", "--date", "2026-12-03"]) == 0
    rows = query(
        db,
        """select sensor_code, hours_present, hours_with_value, meets_daily_rule
        from air_gold.mart_sensor_completeness_daily
        where report_date = date '2026-12-03' order by 1""",
    )
    assert rows == [
        ("MpKrakAlKras-PM10-1g", 24, 24, True),
        ("MpKrakBujaka-PM10-1g", 0, 0, False),  # present in the table, at zero
    ]
    assert ("ticket", "completeness_below_rule") in alerts(db)
