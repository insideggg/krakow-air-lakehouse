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

from airledger.records import Reading, SensorDayQuality
from airledger.warehouse.base import COMPLETENESS_TABLE, FACT_TABLE, RawRow, TableSpec


# used inside the CREATE TABLE SQL statement
def _ddl(spec: TableSpec) -> str:
    return ", ".join(
        f"{c.name} {c.duckdb_type}{' not null' if c.required else ''}" for c in spec.columns
    )


# used as the columns argument in DuckDB's read_json() function
def _json_columns(spec: TableSpec) -> str:
    """read_json's column map: the file is parsed with exactly the table's types."""
    return "{" + ", ".join(f"{c.name}: '{c.duckdb_type}'" for c in spec.columns) + "}"


class DuckDBWarehouse:
    def __init__(self, path: Path, *, raw_schema: str, gold_schema: str) -> None:
        self._path = path
        self._fact = f"{gold_schema}.{FACT_TABLE}"
        self._completeness = f"{gold_schema}.{COMPLETENESS_TABLE}"
        self._raw_schema = raw_schema

    def _table(self, spec: TableSpec) -> str:
        return f"{self._raw_schema}.{spec.name}"

    def _connect(self, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
        if not read_only:
            self._path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(self._path), read_only=read_only)

    def ensure_table(self, spec: TableSpec) -> None:
        with self._connect() as con:
            con.execute(f"create schema if not exists {self._raw_schema}")
            con.execute(f"create table if not exists {self._table(spec)} ({_ddl(spec)})")

    def loaded_bronze_uris(self, spec: TableSpec, fetch_date: date) -> set[str]:
        with self._connect() as con:
            rows = con.execute(
                f"select distinct bronze_uri from {self._table(spec)} where fetch_date = ?",
                [fetch_date],
            ).fetchall()
        # fetchall() returns tuples
        return {row[0] for row in rows}

    def append_rows(self, spec: TableSpec, bronze_uri: str, rows: Sequence[RawRow]) -> int:
        if not rows:
            return 0
        if any(row.bronze_uri != bronze_uri for row in rows):
            raise ValueError("every row must come from the bronze object being appended")
        table = self._table(spec)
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
                    insert into {table}
                    select * from read_json(
                        ?, format = 'newline_delimited', columns = {_json_columns(spec)}
                    )
                    where not exists (select 1 from {table} where bronze_uri = ?)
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

    def day_quality(self, day: date) -> list[SensorDayQuality]:
        sql = f"""
            select sensor_code, hours_with_value, hours_quarantined, meets_daily_rule
            from {self._completeness}
            where report_date = ?
            order by sensor_code
        """
        with self._connect(read_only=True) as con:
            rows = con.execute(sql, [day]).fetchall()
        return [SensorDayQuality(*row) for row in rows]
