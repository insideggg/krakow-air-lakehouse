"""How long does a full replay take, and does it give the same fact table twice?

Builds a synthetic week in a temporary folder: 29 sensors, the hourly current fetch
(66-row window) and one daily archival re-check (72 rows), then replays bronze into two
fresh DuckDB files, runs dbt on each and compares the fact tables.

    uv run python scripts/replay_bench.py
"""

import json
import os
import subprocess
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from airledger.bronze import LocalBronzeStore
from airledger.envelope import Envelope
from airledger.landing import load_range
from airledger.transform import dbt_executable
from airledger.warehouse.duckdb_wh import DuckDBWarehouse

SENSORS = range(1, 30)
START = datetime(2026, 11, 9, 0, 35, tzinfo=UTC)
DAYS = 7

TRANSFORM_DIR = Path(__file__).resolve().parents[1] / "transform"


def body(key: str, newest_local: datetime, rows: int, step: int) -> str:
    extra = {"Nazwa stacji": "Krakow, Sim"} if key.startswith("Lista archiwalnych") else {}
    readings = [
        {
            **extra,
            "Kod stanowiska": "MpKrakSim-PM10-1g",
            "Data": f"{newest_local - timedelta(hours=i):%Y-%m-%d %H:%M:%S}",
            "Wartość": round(10 + (newest_local.hour + i + step) % 7 * 1.5, 1),
        }
        for i in range(rows)
    ]
    return json.dumps({key: readings}, ensure_ascii=False)


def build(store: LocalBronzeStore) -> int:
    objects = 0
    for hour in range(DAYS * 24):
        fetched = START + timedelta(hours=hour)
        newest = (fetched + timedelta(hours=1)).replace(minute=0, tzinfo=None)  # CET = UTC+1
        lines = [
            Envelope(f"sim-{hour}", "current", s, "/sim", 0, fetched, 200,
                     body("Lista danych pomiarowych", newest, 66, hour // 6)).to_json()
            for s in SENSORS
        ]  # fmt: skip
        store.write(f"gios/current/fetch_date={fetched:%Y-%m-%d}/sim-{hour}.ndjson.gz", lines)
        objects += 1
        if fetched.hour == 2:
            lines = [
                Envelope(f"sim-{hour}", "archival", s, "/sim", 0, fetched, 200,
                         body("Lista archiwalnych wyników pomiarów", newest, 72, 0)).to_json()
                for s in SENSORS
            ]  # fmt: skip
            store.write(f"gios/archival/fetch_date={fetched:%Y-%m-%d}/simA-{hour}.ndjson.gz", lines)
            objects += 1
    return objects


def replay(store: LocalBronzeStore, path: Path) -> tuple[float, float, list[tuple[object, ...]]]:
    wh = DuckDBWarehouse(path, raw_schema="air_raw", gold_schema="air_gold")
    t0 = time.perf_counter()
    load_range(store=store, sink=wh, since=START.date(), until=START.date() + timedelta(days=DAYS))
    t1 = time.perf_counter()
    env = {**os.environ, "AIRLEDGER_DUCKDB_PATH": str(path),
           "DBT_TARGET_PATH": str(path.parent / f"t-{path.stem}")}  # fmt: skip
    subprocess.run(
        [dbt_executable(), "build", "--project-dir", str(TRANSFORM_DIR), "--profiles-dir", str(TRANSFORM_DIR),
         "--target", "dev", "--quiet"],
        check=True, env=env,
    )  # fmt: skip
    t2 = time.perf_counter()
    subprocess.run(
        [dbt_executable(), "build", "--project-dir", str(TRANSFORM_DIR), "--profiles-dir", str(TRANSFORM_DIR),
         "--target", "dev", "--quiet",
         "select", "tag:hourly", "--indirect-selection", "cautious"],
        check=True, env=env,
    )  # fmt: skip
    t3 = time.perf_counter()
    print(f"  hourly rebuild (incremental, nothing new) {t3 - t2:.2f} s")
    with duckdb.connect(str(path), read_only=True) as con:
        fact = con.execute("select * from air_gold.fct_measurement_hourly order by 1, 3").fetchall()
        landed = con.execute("select count(*) from air_raw.gios_measurements_landed_v2").fetchone()
    print(f"    landing rows {landed[0]:>9,}    fact rows {len(fact):>7,}")  # type: ignore[index]
    return t1 - t0, t2 - t1, fact


def main() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        store = LocalBronzeStore(Path(tmpdir) / "bronze")
        print(f"bronze objects: {build(store)} for {DAYS} days * {len(SENSORS)} sensors")
        load_a, dbt_a, fact_a = replay(store, Path(tmpdir) / "a.duckdb")
        load_b, dbt_b, fact_b = replay(store, Path(tmpdir) / "b.duckdb")
        print(
            f"replay load {load_a:.2f} s / {load_b:.2f} s, dbt build {dbt_a:.2f} s / {dbt_b:.2f} s"
        )
        print(f"identical fact table: {fact_a == fact_b}")


if __name__ == "__main__":
    main()
