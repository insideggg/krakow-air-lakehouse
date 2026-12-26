"""Alerts are recorded at most once, survive a crash halfway, and never hide a failure"""

import json
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from airledger import cli
from airledger.alerts import Alert, raise_alert
from airledger.bronze import LocalBronzeStore
from airledger.warehouse.duckdb_wh import DuckDBWarehouse

ALERT = Alert("page", "airflow", "task_failed", "airledger_daily.recheck", "scheduled__2026-12-14")


def alerts(db: Path) -> list[tuple[object, ...]]:
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(
            "select alert_key, severity, run_id, fetch_date from air_raw.pipeline_alerts"
        ).fetchall()


@pytest.fixture
def parts(tmp_path: Path) -> tuple[LocalBronzeStore, DuckDBWarehouse, Path]:
    db = tmp_path / "wh.duckdb"
    store = LocalBronzeStore(tmp_path / "bronze")
    return store, DuckDBWarehouse(db, raw_schema="air_raw", gold_schema="air_gold"), db


def clock() -> datetime:
    return datetime(2026, 12, 15, 3, 4, tzinfo=UTC)


def test_the_same_alert_twice_is_one_row(
    parts: tuple[LocalBronzeStore, DuckDBWarehouse, Path],
) -> None:
    store, wh, db = parts
    assert raise_alert(ALERT, store=store, sink=wh, clock=clock) is True
    assert raise_alert(ALERT, store=store, sink=wh, clock=clock) is False  # a retry, re-run
    key = "airflow/task_failed/airledger_daily.recheck/scheduled__2026-12-14"
    assert alerts(db) == [(key, "page", "scheduled__2026-12-14", date(2026, 12, 15))]


def test_a_crash_between_the_object_and_the_row_is_repaired(
    parts: tuple[LocalBronzeStore, DuckDBWarehouse, Path],
) -> None:
    """Rewrite alert half-finished alert object, do not create another one"""
    store, wh, db = parts
    store.write(ALERT.object_key, [json.dumps({"key": ALERT.key})])  # the half that made it
    assert raise_alert(ALERT, store=store, sink=wh, clock=clock) is True
    assert len(alerts(db)) == 1


def test_another_window_is_another_alert(
    parts: tuple[LocalBronzeStore, DuckDBWarehouse, Path],
) -> None:
    store, wh, db = parts
    raise_alert(ALERT, store=store, sink=wh, clock=clock)
    tomorrow = Alert(ALERT.severity, ALERT.source, ALERT.check_name, ALERT.subject, "next-run")
    raise_alert(tomorrow, store=store, sink=wh, clock=clock)
    assert len(alerts(db)) == 2
    assert ALERT.object_key != tomorrow.object_key


def _settings_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    db = tmp_path / "wh.duckdb"
    monkeypatch.setenv("AIRLEDGER_BRONZE_ROOT", str(tmp_path / "bronze"))
    monkeypatch.setenv("AIRLEDGER_DUCKDB_PATH", str(db))
    return db


def _failing(settings: object, args: object) -> int:
    return 1


def test_a_failed_cloud_run_job_records_its_own_ticket(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    db = _settings_env(monkeypatch, tmp_path)
    monkeypatch.setenv("AIRLEDGER_ALERT_ON_FAILURE", "true")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "airledger-archival-abc12")
    monkeypatch.setattr(cli, "_run_metadata", _failing)
    assert cli.main(["metadata"]) == 1
    [(key, severity, run_id, _)] = alerts(db)
    assert (key, severity, run_id) == (
        "cloud_run/command_failed/metadata/airledger-archival-abc12",
        "ticket",
        "airledger-archival-abc12",
    )


def test_under_airflow_the_cli_stays_quiet(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """AIRLEDGER_ALERT_ON_FAILURE inset: Airflow's callback is the one writer"""
    db = _settings_env(monkeypatch, tmp_path)
    monkeypatch.delenv("AIRLEDGER_ALERT_ON_FAILURE", raising=False)
    monkeypatch.setattr(cli, "_run_metadata", _failing)
    assert cli.main(["metadata"]) == 1
    assert not db.exists()  # nothing was even opened


def test_the_alert_command_is_what_the_airflow_callback_calls(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    db = _settings_env(monkeypatch, tmp_path)
    argv = [
        "alert", "--severity", "page", "--source", "airflow", "--check", "task_failed",
        "--subject", "airledger_hourly.freshness", "--window", "scheduled__2026-12-15T10:35",
        "--message", "exit code 1",
    ]  # fmt: skip
    assert cli.main(argv) == 0
    assert cli.main(argv) == 0  # the callback ran twice: still one row
    assert len(alerts(db)) == 1
