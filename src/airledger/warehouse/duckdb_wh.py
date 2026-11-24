"""DuckDB adapter: local runs and CI

DuckDB allows one writing process per file. Every method therefore opens a
connection, does its work and closes it, so dbt (a separate process) can take
the file between steps.
---
Two Desicios:
1. Short-live connections, write locks the table and blocks the other process: so write -> close process -> other can read/write
2. Since BigQuery use `bulk-load`, to ensure symmetric, DuckDB now also accept ndjson + read_json() one statement
Tests proves it is 113x faster than `executemany`
(Personal) Take-away: analytical engines are built for sets, not rows
"""

import json
import tempfile
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from airledger.records import LandingRow, Reading
from airledger.warehouse.base import FACT_TABLE, LANDING_TABLE

_COLUMNS = {
    "sensor_id": "bigint not null",
    "sensor_code": "varchar not null",
    "measured_at_local": "timestamp not null",
    "measured_at_utc": "timestamptz not null",
    "local_time_issue": "varchar",
    "value": "double",
    "source_endpoint": "varchar not null",
    "fetched_at": "timestamptz not null",
    "fetch_date": "date not null",
    "run_id": "varchar not null",
    "bronze_uri": "varchar not null",
}
# used inside the CREATE TABLE SQL statement
_DDL_COLUMNS = ", ".join(f"{name} {kind}" for name, kind in _COLUMNS.items())
# used as the columns argument in DuckDB's read_json() function
_JSON_COLUMNS = "{" + ", ".join(f"{n}: '{k.split()[0]}'" for n, k in _COLUMNS.items()) + "}"


class DuckDBWarehouse:
    def __init__(self, path: Path, *, raw_schema: str, gold_schema: str) -> None:
        self._path = path
        self._landing = f"{raw_schema}.{LANDING_TABLE}"
        self._fact = f"{gold_schema}.{FACT_TABLE}"
        self._raw_schema = raw_schema

    def _connect(self, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
        if not read_only:
            self._path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(self._path), read_only=read_only)

    def ensure_landing_table(self) -> None:
        with self._connect() as con:
            con.execute(f"create schema if not exists {self._raw_schema}")
            con.execute(f"create table if not exists {self._landing} ({_DDL_COLUMNS})")

    def loaded_bronze_uris(self, fetch_date: date) -> set[str]:
        with self._connect() as con:
            rows = con.execute(
                f"select distinct bronze_uri from {self._landing} where fetch_date = ?",
                [fetch_date],
            ).fetchall()
        # fetchall() returns tuples
        return {row[0] for row in rows}

    def append_landing(self, bronze_uri: str, rows: Sequence[LandingRow]) -> int:
        if not rows:
            return 0
        if any(row.bronze_uri != bronze_uri for row in rows):
            raise ValueError("every row must come from the bronze object being appended")
        # Bulk load from NDJSON, the same shape BigQuery's load job receives.
        # One statement, so the append is atomic. Row-by-row executemany was
        # measured at about 110x slower for 2,880 rows
        with tempfile.TemporaryDirectory() as tmp:
            staged = Path(tmp) / "rows.ndjson"
            with staged.open("w", encoding="utf-8") as handle:
                for row in rows:
                    handle.write(json.dumps(row.as_json(), ensure_ascii=False) + "\n")
            with self._connect() as con:
                # atomicity -> insert rows to landing table + idempotency check `where not exists`
                result = con.execute(
                    f"""
                    insert into {self._landing}
                    select * from read_json(
                        ?, format = 'newline_delimited', columns = {_JSON_COLUMNS}
                    )
                    where not exists (
                        select 1 from {self._landing} where bronze_uri = ?
                    )
                    """,
                    [str(staged), bronze_uri],
                ).fetchone()
        return int(result[0]) if result else 0

    def latest_readings(self, sensor_id: int, since: datetime) -> list[Reading]:
        # timezone('UTC', ...) returns naive UTC, needs no extra tz package
        sql = f"""
            select timezone('UTC', measured_at_utc), value, timezone('UTC', last_fetched_at)
            from {self._fact}
            where sensor_id = ? and measured_at_utc >= ?
            order by measured_at_utc
        """
        with self._connect(read_only=True) as con:
            rows = con.execute(sql, [sensor_id, since]).fetchall()
        return [
            Reading(measured.replace(tzinfo=UTC), value, fetched.replace(tzinfo=UTC))
            for measured, value, fetched in rows
        ]
