"""How Warsaw wall-clock times convert to UTC on the two clock-change nights.

    uv run python scripts/dst_check.py

Column `duckdb` uses the same expression as the dbt macro local_to_utc on DuckDB.
Columns `fold=0` and `fold=1` come from Python's zoneinfo: when a wall time is
ambiguous or does not exist, the two folds give different answers, and both are shown.
Column `bigquery` uses the same expression as local_to_utc on BigQuery. It runs one
query in your gcloud project that reads no table, so it scans 0 bytes.
Read-only: uses an in-memory DuckDB, touches no project data.
"""

import argparse
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import duckdb

WARSAW = ZoneInfo("Europe/Warsaw")

CASES = [
    ("normal winter hour", "2026-11-16 10:00:00"),
    ("normal summer hour", "2026-07-16 10:00:00"),
    ("fall-back 01:30", "2026-10-25 01:30:00"),
    ("fall-back 02:00", "2026-10-25 02:00:00"),
    ("fall-back 02:30", "2026-10-25 02:30:00"),
    ("fall-back 03:00", "2026-10-25 03:00:00"),
    ("spring 01:00", "2027-03-28 01:00:00"),
    ("spring 02:00", "2027-03-28 02:00:00"),
    ("spring 02:30", "2027-03-28 02:30:00"),
    ("spring 03:00", "2027-03-28 03:00:00"),
]


def duck_utc(con: duckdb.DuckDBPyConnection, local: str) -> str:
    # timezone(zone, timestamp) is what local_to_utc compiles to on DuckDB
    # The outer timezone('UTC', ...) only turns the instant back into a UTC wall time to print
    row = con.execute(
        "select timezone('UTC', timezone('Europe/Warsaw', ?::timestamp))", [local]
    ).fetchone()
    assert row is not None
    return f"{row[0]:%Y-%m-%d %H:%M}"


def bigquery_utc(local_: list[str]) -> list[str]:
    """One query for all cases. timestamp(datetime, zone) is what local_to_utc compiles to"""
    from google.cloud import bigquery

    sql = """
        select format_timestamp('%Y-%m-%d %H:%M',
                                timestamp(cast(ts as datetime), 'Europe/Warsaw'), 'UTC') as utc
        from unnest(@locals) as ts with offset as pos
        order by pos
    """
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ArrayQueryParameter("locals", "STRING", local_)],
        maximum_bytes_billed=10_000_000,  # the query reads no table; this is only a guard
    )
    rows = bigquery.Client().query(sql, job_config=config).result()
    return [str(row["utc"]) for row in rows]


def zoneinfo_utc(local: str, fold: int) -> str:
    wall = datetime.fromisoformat(local).replace(tzinfo=WARSAW, fold=fold)
    return f"{wall.astimezone(UTC):%Y-%m-%d %H:%M}"


def kind(local: str) -> str:
    wall = datetime.fromisoformat(local)
    first = wall.replace(tzinfo=WARSAW, fold=0)
    second = wall.replace(tzinfo=WARSAW, fold=1)
    if first.utcoffset() == second.utcoffset():
        return "normal"
    # a real wall time survives a round trip through UTC, a skipped one does not
    back = first.astimezone(UTC).astimezone(WARSAW).replace(tzinfo=None)
    return "happens twice" if back == wall else "does not exist"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bigquery", action="store_true", help="add a BigQuery column")
    args = parser.parse_args()

    con = duckdb.connect()
    con.execute("set timezone = 'UTC'")
    locals_ = [local for _, local in CASES]
    bq = bigquery_utc(locals_) if args.bigquery else [""] * len(CASES)

    print(f"duckdb {duckdb.__version__}\n")
    header = f"{'case':20} {'local (Warsaw)':20} {'kind':15} {'duckdb':17} "
    header += f"{'bigquery':17} " if args.bigquery else ""
    header += f"{'fold=0':17} fold=1"
    print(header)
    print("-" * len(header))
    for (label, local), bq_utc in zip(CASES, bq, strict=True):
        line = f"{label:20} {local:20} {kind(local):15} {duck_utc(con, local):17} "
        line += f"{bq_utc:17} " if args.bigquery else ""
        line += f"{zoneinfo_utc(local, 0):17} {zoneinfo_utc(local, 1)}"
        print(line)


if __name__ == "__main__":
    main()
