"""Smoke test: the app renders a chart from a warehouse the pipeline filled."""

import json
import os
import shutil
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from airledger.bronze import LocalBronzeStore
from airledger.gios import GiosClient
from airledger.ingest import ingest_current
from airledger.landing import load_fetch_date
from airledger.warehouse.duckdb_wh import DuckDBWarehouse
from tests.conftest import DBT, STRICT, FakeClock, Handler

REPO = Path(__file__).parents[1]


@pytest.mark.dbt
@pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt is not installed")
def test_app_renders_chart(
    make_client: Callable[[Handler], GiosClient],
    store: LocalBronzeStore,
    warehouse: DuckDBWarehouse,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from streamlit.testing.v1 import AppTest

    # The app reads the real clock (it is an edge), so the data must be recent.
    now = datetime.now(UTC)
    top = now.astimezone().replace(minute=0, second=0, microsecond=0, tzinfo=None)
    body = json.dumps(
        {
            "Lista danych pomiarowych": [
                {
                    "Kod stanowiska": "MpKrakAlKras-PM10-1g",
                    "Data": f"{top - timedelta(hours=h):%Y-%m-%d %H:%M:%S}",
                    "Wartość": None if h == 2 else 30.0 + h,
                }
                for h in range(6)
            ]
        },
        ensure_ascii=False,
    )
    result = ingest_current(
        client=make_client(lambda request: httpx.Response(200, text=body)),
        store=store,
        sensor_ids=[401],
        clock=FakeClock(now),
    )
    load_fetch_date(store=store, sink=warehouse, fetch_date=result.fetch_date)
    env = {
        "AIRLEDGER_DUCKDB_PATH": str(warehouse._path),
        "DBT_TARGET_PATH": str(tmp_path / "dbt-target"),
        "DBT_LOG_PATH": str(tmp_path / "dbt-logs"),
    }
    transform = str(REPO / "transform")
    subprocess.run(
        [DBT, *STRICT, "build", "--project-dir", transform, "--profiles-dir", transform],
        check=True,
        env={**os.environ, **env},
        cwd=REPO,
    )

    monkeypatch.setenv("AIRLEDGER_DUCKDB_PATH", str(warehouse._path))
    monkeypatch.setenv("AIRLEDGER_DEMO_SENSOR_ID", "401")
    app = AppTest.from_file(str(REPO / "app" / "streamlit_app.py"), default_timeout=30).run()

    assert not app.exception
    assert not app.error and not app.warning
    assert app.metric[1].value.startswith("30.0")  # newest hour's value
    assert "1 without a value" in app.caption[-1].value
