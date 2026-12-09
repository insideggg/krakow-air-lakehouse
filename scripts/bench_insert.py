"""Row-by-row insert against bulk load into DuckDB, 2,880 landing rows. Best of 5.

    uv run python scripts/bench_insert.py

Uses the project's real adapter for the bulk path. In-memory and temp files only.
"""

import tempfile
import time
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from airledger.records import LandingRow
from airledger.warehouse.base import LANDING
from airledger.warehouse.duckdb_wh import DuckDBWarehouse

ROWS = [
    LandingRow(
        sensor_id=401 + i % 40,
        sensor_code="MpKrak-PM10-1g",
        measured_at_local=datetime(2026, 11, 16, 10) - timedelta(hours=i % 72),  # noqa: DTZ001
        value=12.5,
        source_endpoint="current",
        fetched_at=datetime(2026, 11, 16, 10, 5, tzinfo=UTC),
        fetch_date=date(2026, 11, 16),
        run_id="bench",
        bronze_uri="file:///bench",
    )
    for i in range(2_880)
]


def best_of(runs: int, fn: Callable[[str, DuckDBWarehouse], None]) -> float:
    bronze_uri = "file:///bench"
    times = []
    for _ in range(runs):
        with tempfile.TemporaryDirectory() as tmp:
            wh = DuckDBWarehouse(Path(tmp) / "b.duckdb", raw_schema="air_raw", gold_schema="g")
            wh.ensure_table(LANDING)
            start = time.perf_counter()
            fn(bronze_uri, wh)
            times.append(time.perf_counter() - start)
    return min(times) * 1000


def row_by_row(bronze_uri: str, wh: DuckDBWarehouse) -> None:
    values = [tuple(r.as_json().values()) for r in ROWS]
    with duckdb.connect(str(wh._path)) as con:
        con.executemany(
            f"insert into air_raw.{LANDING.name} values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            values,
        )


def bulk(bronze_uri: str, wh: DuckDBWarehouse) -> None:
    wh.append_rows(LANDING, bronze_uri, ROWS)


if __name__ == "__main__":
    slow, fast = best_of(5, row_by_row), best_of(5, bulk)
    print(f"duckdb {duckdb.__version__}, {len(ROWS):,} rows, best of 5")
    print(f"executemany, one row per statement   {slow:8.1f} ms")
    print(f"bulk load (append_landing)            {fast:8.1f} ms   {slow / fast:.0f}x faster")
