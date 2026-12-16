"""Phase 3 models on DuckDB: incremental fact, SCD2 dims, PM10 marts, and grain docs.

Rows are written straight into the raw tables with the warehouse adapter: these tests are
about the SQL, so they skip the API and bronze (test_pipeline.py covers that path).
"""

import json
import os
import subprocess
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from airledger.envelope import Envelope
from airledger.landing import parse_envelope
from airledger.records import LandingRow, Provenance, StationSnapshotRow
from airledger.timezones import to_utc
from airledger.warehouse.base import LANDING, RAW_TABLES, STATION_SNAPSHOTS
from airledger.warehouse.duckdb_wh import DuckDBWarehouse
from tests.conftest import DBT, FIXTURES, STRICT, needs_dbt

REPO = Path(__file__).parents[1]
TRANSFORM = REPO / "transform"
FACT = "air_gold.fct_measurement_hourly"
PM10 = "MpKrakAlKras-PM10-1g"


# --- helpers


def warehouse(path: Path) -> DuckDBWarehouse:
    wh = DuckDBWarehouse(path, raw_schema="air_raw", gold_schema="air_gold")
    for spec in RAW_TABLES:
        wh.ensure_table(spec)
    return wh


def dbt_build(wh: DuckDBWarehouse, target_dir: Path, *extra: str) -> None:
    env = {
        **os.environ,
        "AIRLEDGER_DUCKDB_PATH": str(wh._path),
        "DBT_TARGET_PATH": str(target_dir),
        "DBT_LOG_PATH": str(target_dir / "logs"),
    }
    done = subprocess.run(
        [DBT, *STRICT, "build", "--project-dir", str(TRANSFORM), "--profiles-dir",
         str(TRANSFORM), "--target", "dev", *extra],
        env=env, cwd=REPO, capture_output=True, text=True,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout[-4000:]


def query(wh: DuckDBWarehouse, sql: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(wh._path), read_only=True) as con:
        con.execute("set timezone = 'UTC'")
        return con.execute(sql).fetchall()


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def reading(
    local: datetime,
    value: float | None,
    *,
    endpoint: str,
    fetched_at: datetime,
    uri: str,
    sensor_id: int = 2750,
    sensor_code: str = PM10,
) -> LandingRow:
    measured_utc, issue = to_utc(local, endpoint)
    return LandingRow(
        sensor_id=sensor_id,
        sensor_code=sensor_code,
        measured_at_local=local,
        measured_at_utc=measured_utc,
        local_time_issue=issue.value if issue else None,
        value=value,
        source_endpoint=endpoint,
        fetched_at=fetched_at,
        fetch_date=fetched_at.date(),
        run_id="test",
        bronze_uri=uri,
    )


def append(wh: DuckDBWarehouse, rows: list[LandingRow]) -> None:
    by_uri: dict[str, list[LandingRow]] = {}
    for row in rows:
        by_uri.setdefault(row.bronze_uri, []).append(row)
    for uri, group in by_uri.items():
        wh.append_rows(LANDING, uri, group)


def wall(*args: int) -> datetime:
    return datetime(*args)  # noqa: DTZ001 - publish labels are naive


# --- the incremental fact


def october_night() -> tuple[list[LandingRow], list[LandingRow]]:
    """The DST night in two deliveries, as production sees it.

    Before: the hourly fetch at 03:10 Warsaw with the ambiguous 02:00 (a guess, 99.0),
            the archival re-check at 02:10 UTC next day with both 02:00s (30.9, 32.7),
            and an ordinary hourly fetch on 27 Oct that moves the fact's watermark on.
    After:  the 27 Oct 05:35 fetch: the current window (from local midnight two days
            back) still holds the night, so the guess arrives AGAIN, newer than the
            archival rows, whose fetch date is now outside a short lookback.
    """
    guess_1 = reading(wall(2026, 10, 25, 2), 99.0, endpoint="current",
                      fetched_at=utc(2026, 10, 25, 1, 10), uri="mem://current-1")  # fmt: skip
    body = json.loads((FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8"))[
        "body"
    ]
    recheck = Envelope("recheck", "archival", 2750, "/archival", 0,
                       utc(2026, 10, 26, 2, 10), 200, body)  # fmt: skip
    archival = parse_envelope(recheck, bronze_uri="mem://recheck", fetch_date=date(2026, 10, 26))
    ordinary = reading(wall(2026, 10, 27, 5), 12.0, endpoint="current",
                       fetched_at=utc(2026, 10, 27, 4, 35), uri="mem://current-0")  # fmt: skip
    before = [guess_1, *archival, ordinary]

    later = utc(2026, 10, 27, 5, 35)
    after = [
        reading(wall(2026, 10, 25, 2), 99.5, endpoint="current", fetched_at=later,
                uri="mem://current-2"),  # the guess again, newest of all
        reading(wall(2026, 10, 25, 3), 40.0, endpoint="current", fetched_at=later,
                uri="mem://current-2"),  # 03:00 CET = 02:00 UTC, corrected (archival: 29.5)
    ]  # fmt: skip
    return before, after


@needs_dbt
@pytest.mark.dbt
def test_incremental_build_equals_a_full_rebuild_on_the_dst_night(tmp_path: Path) -> None:
    """The merge must be right for ANY lookback, so it runs with the shortest: 0 days.

    Then the archival winner's fetch date (26 Oct) is outside what the build reads (27 Oct
    on), and only the union with the current winners keeps the guess from replacing it.
    """
    before, after = october_night()

    incremental = warehouse(tmp_path / "incremental.duckdb")
    append(incremental, before)
    dbt_build(incremental, tmp_path / "t1")
    append(incremental, after)
    # Incremental, reading only fetch dates >= 27 Oct: the re-check's partition is not read
    dbt_build(incremental, tmp_path / "t2", "--vars", "{fact_lookback_days: 0}")

    full = warehouse(tmp_path / "full.duckdb")
    append(full, before + after)
    dbt_build(full, tmp_path / "t3")  # first build a fresh file: a full build

    fact_sql = f"select * from {FACT} order by sensor_id, measured_at_utc"
    assert query(incremental, fact_sql) == query(full, fact_sql)

    night = dict(
        query(
            incremental,
            f"select measured_at_utc, value from {FACT} "
            "where measured_at_utc in ('2026-10-25 00:00:00+00', '2026-10-25 02:00:00+00')",
        )
    )
    assert night[utc(2026, 10, 25, 0)] == 30.9  # yesterday's certain value beat the new guess
    assert night[utc(2026, 10, 25, 2)] == 40.0  # a newer certain value did replace it


@needs_dbt
@pytest.mark.dbt
def test_an_old_fetch_date_waits_for_a_full_refresh(tmp_path: Path) -> None:
    """The lookback is a rule, not an accident: this test is its documentation."""
    wh = warehouse(tmp_path / "wh.duckdb")
    append(wh, [reading(wall(2026, 12, 5, 10), 20.0, endpoint="current",
                        fetched_at=utc(2026, 12, 5, 9, 35), uri="mem://today")])  # fmt: skip
    dbt_build(wh, tmp_path / "t1")

    # A replay or legacy import lands rows with a fetch date far older than the watermark
    old = reading(wall(2026, 11, 15, 10), 11.0, endpoint="current",
                  fetched_at=utc(2026, 11, 15, 9, 35), uri="mem://legacy")  # fmt: skip
    append(wh, [old])
    dbt_build(wh, tmp_path / "t2")
    assert query(wh, f"select count(*) from {FACT}") == [(1,)]  # not seen: outside lookback

    dbt_build(wh, tmp_path / "t3", "--full-refresh")
    assert query(wh, f"select count(*) from {FACT}") == [(2,)]


@needs_dbt
@pytest.mark.dbt
def test_adding_a_fact_column_is_alter_then_full_refresh(tmp_path: Path) -> None:
    """The phase 3 rollout, rehearsed: phase 2 left a fact without bronze_uri"""
    wh = warehouse(tmp_path / "wh.duckdb")
    first = reading(wall(2026, 12, 5, 10), 20.0, endpoint="current",
                    fetched_at=utc(2026, 12, 5, 9, 35), uri="mem://a")  # fmt: skip
    append(wh, [first])
    dbt_build(wh, tmp_path / "t1")
    with duckdb.connect(str(wh._path)) as con:  # the tables as phase 2 build it
        con.execute(f"alter table {FACT} drop column bronze_uri")

    # model reads every column of its own target: no on_schema_change setting helps
    newer = reading(wall(2026, 12, 5, 10), 21.0, endpoint="current",
                    fetched_at=utc(2026, 12, 5, 10, 35), uri="mem://b")  # fmt: skip
    append(wh, [newer])
    with pytest.raises(AssertionError, match="bronze_uri"):
        dbt_build(wh, tmp_path / "t2")

    with duckdb.connect(str(wh._path)) as con:
        con.execute(f"alter table {FACT} add column bronze_uri varchar")
    dbt_build(wh, tmp_path / "t3")
    assert query(wh, f"select value, bronze_uri from {FACT}") == [(21.0, "mem://b")]
    dbt_build(wh, tmp_path / "t4", "--full-refresh")
    assert query(wh, f"select count(*) from {FACT} where bronze_uri is null") == [(0,)]


# --- dimensions and the PM10 marts


def station(code: str, name: str, fetched_at: datetime, uri: str) -> StationSnapshotRow:
    return StationSnapshotRow(
        station_code=code, station_name=name, old_station_code=None, station_type="komunikacyjna",
        area_type="miejski", voivodeship="MAŁOPOLSKIE", city="Kraków", address=None,
        latitude=50.0577, longitude=19.9262, opened_on=date(2003, 1, 1), closed_on=None,
        provenance=Provenance(fetched_at, fetched_at.date(), "meta", uri),
    )  # fmt: skip


def day_of_archival_hours(
    day: date, values: list[float | None], *, sensor_id: int, sensor_code: str
) -> list[LandingRow]:
    """One reporting day as the archival endpoint labels it: D 01:00 ... D+1 00:00 (CET)"""
    fetched = utc(2026, 12, 4, 2, 10)
    labels = [datetime.combine(day, datetime.min.time()) + timedelta(hours=h) for h in range(1, 25)]
    return [
        reading(label, value, endpoint="archival", fetched_at=fetched,
                uri=f"mem://backfill-{sensor_code}", sensor_id=sensor_id, sensor_code=sensor_code)
        for label, value in zip(labels, values, strict=True)
    ]  # fmt: skip


@pytest.fixture(scope="module")
def star(tmp_path_factory: pytest.TempPathFactory) -> Iterator[DuckDBWarehouse]:
    """One build shared by the dimension and mart tests (each dbt build costs seconds).

    AlKras is renamed in metadata on 3 Dec. Pollan has data but no metadata at all.
    AlKras PM10: 1 Dec 24 x 60 (valid, exceeds), 2 Dec 17 x 80 + 7 null (invalid),
    3 Dec 18 x 40 + 6 null (valid, below). Pollan PM10: 1 Dec 24 x 55.
    """
    if DBT is None:
        pytest.skip("dbt is not installed")
    tmp = tmp_path_factory.mktemp("star")
    wh = warehouse(tmp / "wh.duckdb")
    old, new = "Kraków, Aleja Krasińskiego", "Kraków, al. Krasińskiego"
    snapshots = [
        station("MpKrakAlKras", old, utc(2026, 12, 1, 2, 10), "mem://meta-1"),
        station("MpKrakAlKras", old, utc(2026, 12, 2, 2, 10), "mem://meta-2"),
        station("MpKrakAlKras", new, utc(2026, 12, 2, 9, 0), "mem://meta-2b"),  # same day, later
        station("MpKrakAlKras", old, utc(2026, 12, 2, 1, 0), "mem://meta-2a"),  # same day, earlier
        station("MpKrakAlKras", new, utc(2026, 12, 3, 2, 10), "mem://meta-3"),
    ]
    for row in snapshots:
        wh.append_rows(STATION_SNAPSHOTS, row.bronze_uri, [row])
    alkras = (
        day_of_archival_hours(date(2026, 12, 1), [60.0] * 24, sensor_id=2750, sensor_code=PM10)
        + day_of_archival_hours(date(2026, 12, 2), [80.0] * 17 + [None] * 7,
                                sensor_id=2750, sensor_code=PM10)
        + day_of_archival_hours(date(2026, 12, 3), [40.0] * 18 + [None] * 6,
                                sensor_id=2750, sensor_code=PM10)
    )  # fmt: skip
    pollan = day_of_archival_hours(
        date(2026, 12, 1), [55.0] * 24, sensor_id=9999, sensor_code="MpKrakPollan-PM10-1g"
    )
    # N02 sensor with three hours missing from 1 Dec (10:00-12:00 UTC labels): a gap
    n02 = [
        row
        for row in day_of_archival_hours(
            date(2026, 12, 1), [20.0] * 24, sensor_id=2751, sensor_code="MpKrakAlKras-NO2-1g"
        )
        if row.measured_at_utc.hour not in (10, 11, 12)
    ]
    append(wh, alkras)
    append(wh, pollan)
    append(wh, n02)
    dbt_build(wh, tmp / "t")
    yield wh


@needs_dbt
@pytest.mark.dbt
def test_station_versions_are_scd2_with_the_last_snapshot_of_each_day(
    star: DuckDBWarehouse,
) -> None:
    rows = query(
        star,
        "select station_code, version_number, station_name, valid_from, valid_to, is_current,"
        " is_inferred from air_gold.dim_station order by station_code, version_number",
    )
    assert rows == [
        # 2 Dec had three snapshots; its last one already showed the new name.
        ("MpKrakAlKras", 1, "Kraków, Aleja Krasińskiego", date(1900, 1, 1), date(2026, 12, 2),
         False, False),
        ("MpKrakAlKras", 2, "Kraków, al. Krasińskiego", date(2026, 12, 2), date(9999, 12, 31),
         True, False),
        ("MpKrakPollan", 0, "Unknown station (not in GIOS metadata)", date(1900, 1, 1),
         date(9999, 12, 31), True, True),
    ]  # fmt: skip


@needs_dbt
@pytest.mark.dbt
def test_pm10_daily_joins_the_station_as_of_the_day(star: DuckDBWarehouse) -> None:
    rows = query(
        star,
        "select station_code, report_date, station_name from air_gold.mart_pm10_daily"
        " order by station_code, report_date",
    )
    assert rows == [
        ("MpKrakAlKras", date(2026, 12, 1), "Kraków, Aleja Krasińskiego"),
        ("MpKrakAlKras", date(2026, 12, 2), "Kraków, al. Krasińskiego"),
        ("MpKrakAlKras", date(2026, 12, 3), "Kraków, al. Krasińskiego"),
        ("MpKrakPollan", date(2026, 12, 1), "Unknown station (not in GIOS metadata)"),
    ]  # one row per station-day: no fan-out across versions


@needs_dbt
@pytest.mark.dbt
def test_pm10_day_boundaries_and_the_75_percent_rule(star: DuckDBWarehouse) -> None:
    rows = query(
        star,
        "select report_date, hours_present, hours_with_value, is_valid_day, daily_mean_ug_m3,"
        " exceeds_daily_limit from air_gold.mart_pm10_daily where station_code = 'MpKrakAlKras'"
        " order by report_date",
    )
    assert rows == [
        # Labels 01:00 ... 24:00 CET of one day land on exactly one reporting day
        (date(2026, 12, 1), 24, 24, True, 60.0, True),
        (date(2026, 12, 2), 24, 17, False, None, False),  # 17 < 18: no valid mean
        (date(2026, 12, 3), 24, 18, True, 40.0, False),
    ]


@needs_dbt
@pytest.mark.dbt
def test_exceedance_days_per_year(star: DuckDBWarehouse) -> None:
    rows = query(
        star,
        "select station_code, year, days_reported, valid_days, exceedance_days, allowed_days,"
        " limit_breached from air_gold.mart_station_exceedance_days order by station_code",
    )
    assert rows == [
        ("MpKrakAlKras", 2026, 3, 2, 1, 35, False),
        ("MpKrakPollan", 2026, 1, 1, 1, 35, False),
    ]


@needs_dbt
@pytest.mark.dbt
def test_sensor_codes_are_parsed_once_in_dim_sensor(star: DuckDBWarehouse) -> None:
    rows = query(
        star,
        "select sensor_code, station_code, pollutant_code, averaging_code, in_metadata"
        " from air_gold.dim_sensor order by sensor_id",
    )
    assert rows == [
        (PM10, "MpKrakAlKras", "PM10", "1g", False),
        ("MpKrakAlKras-NO2-1g", "MpKrakAlKras", "NO2", "1g", False),
        ("MpKrakPollan-PM10-1g", "MpKrakPollan", "PM10", "1g", False),
    ]


# --- sql/ folder: analysis queries, tested on the same star


def sql_file(name: str) -> str:
    return (REPO / "sql" / name).read_text(encoding="utf-8")


@needs_dbt
@pytest.mark.dbt
def test_latest_value_skips_nulls_and_breaks_ties(star: DuckDBWarehouse) -> None:
    rows = query(star, sql_file("latest_value_per_sensor.sql"))
    latest = {sensor_id: (hour, value) for sensor_id, _, hour, value in rows}
    # AlKras's last 6 hours on 3 Dec are null: the newest VALUE is the 18th hour (17 utc)
    assert latest[2750] == (utc(2026, 12, 3, 17), 40.0)
    assert latest[9999] == (utc(2026, 12, 1, 23), 55.0)


@needs_dbt
@pytest.mark.dbt
def test_missing_hours_are_found_as_one_island(star: DuckDBWarehouse) -> None:
    rows = query(star, sql_file("missing_hours_per_sensor.sql"))
    assert rows == [(2751, utc(2026, 12, 1, 10), utc(2026, 12, 1, 12), 3)]


@needs_dbt
@pytest.mark.dbt
def test_rolling_24h_mean_counts_time_not_rows(star: DuckDBWarehouse) -> None:
    rows = query(star, sql_file("rolling_24h_pm10.sql"))
    alkras = [(hour, mean, n) for sensor, hour, _, mean, n in rows if sensor == 2750]
    by_hour = {hour: (mean, n) for hour, mean, n in alkras}
    assert by_hour[utc(2026, 12, 1, 23)] == (60.0, 24)  # a full day of 60s
    # 2 Dec 16:00 the window holds 1 Dec 17:00-23:00 (7 * 60) and 2 Dec 00:00-16:00 (17 * 80)
    mean, n = by_hour[utc(2026, 12, 2, 16)]
    assert n == 24 and mean == pytest.approx((7 * 60 + 17 * 80) / 24)


@needs_dbt
@pytest.mark.dbt
def test_pm10_episodes_end_at_a_null_hour(star: DuckDBWarehouse) -> None:
    rows = query(star, sql_file("pm10_episodes.sql"))
    assert rows == [
        # 1 Dec 00:00 UTC (60s) through 2 Dec 16:00 UTC (80s); 17:00 is null and ends it
        (2750, utc(2026, 12, 1, 0), utc(2026, 12, 2, 16), 41, 80.0),
        (9999, utc(2026, 12, 1, 0), utc(2026, 12, 1, 23), 24, 55.0),
    ]


# --- documentation is a part of model


def test_every_model_and_seed_documents_its_grain() -> None:
    """Phase 3 exit criterion, enforced: every table's grain is written down."""
    documented: dict[str, str] = {}
    for path in [*TRANSFORM.glob("models/**/*.yml"), *TRANSFORM.glob("seeds/*.yml")]:
        spec = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for node in [*spec.get("models", []), *spec.get("seeds", [])]:
            documented[node["name"]] = node.get("description", "")
    models = {p.stem for p in TRANSFORM.glob("models/**/*.sql")}
    seeds = {p.stem for p in TRANSFORM.glob("seeds/*.csv")}
    missing = sorted((models | seeds) - documented.keys())
    no_grain = sorted(name for name, text in documented.items() if "Grain:" not in text)
    assert missing == [], f"models without a YAML entry: {missing}"
    assert no_grain == [], f"descriptions without a 'Grain:' sentence: {no_grain}"


def test_raw_table_specs_match_their_rows() -> None:
    """The spec and the row type must agree, or a loaf job fails in production only"""
    from airledger.records import SensorSnapshotRow

    stamp = Provenance(utc(2026, 12, 4), date(2026, 12, 4), "r", "u")
    samples = {
        "gios_measurements_landed_v2": reading(wall(2026, 12, 4, 10), 1.0, endpoint="current",
                                               fetched_at=utc(2026, 12, 4, 9, 35), uri="u"),
        "gios_station_snapshots": station("X", "x", utc(2026, 12, 4), "u"),
        "gios_sensor_snapshots": SensorSnapshotRow("X-PM10-1g", "X", None, None, None, None, stamp),
    }  # fmt: skip
    for spec in RAW_TABLES:
        assert list(samples[spec.name].as_json()) == list(spec.column_names), spec.name
