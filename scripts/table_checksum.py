"""Row count and an order-independent checksum for every table, to prove a re-run changed nothing.

    uv run python scripts/table_checksums.py > data/before.json          # before the backfill
    airflow backfill create ... --reprocess-behavior completed           # (or any re-run)
    uv run python scripts/table_checksums.py --compare data/before.json  # exit 1 if any differ

The checksum is sum(hash(row)) over the whole row: independent of row order, sensitive to
any value, and (unlike xor) not fooled by two identical duplicate rows cancelling out.
Tables only, not views: a view stores nothing, its table parents are already compared
"""

import argparse
import json
import sys
from pathlib import Path

import duckdb

SCHEMAS = ("air_raw", "air_gold")


def checksums(db: Path) -> dict[str, list[int]]:
    with duckdb.connect(db, read_only=True) as con:
        tables = con.execute(
            "select schema_name || '.' || table_name from duckdb_tables() "
            "where schema_name in (?, ?) order by 1",
            list(SCHEMAS),
        ).fetchall()
        result: dict[str, list[int]] = {}
        for (table,) in tables:
            rows, digest = con.execute(
                f"select count(*), sum(hash(t)) from {table} as t"
            ).fetchone()  # type: ignore[misc]
            result[table] = [int(rows), int(digest or 0)]
        return result


def compare(before: dict[str, list[int]], after: dict[str, list[int]]) -> list[str]:
    problems = []
    for table in sorted(before.keys() | after.keys()):
        old, new = before.get(table), after.get(table)
        if old != new:
            problems.append(f"{table}: before {old}, after {new}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/airledger.duckdb"))
    parser.add_argument("--compare", type=Path, help="a JSON file this script wrote earlier")
    args = parser.parse_args()
    now = checksums(args.db)
    if args.compare is None:
        json.dump(now, sys.stdout, indent=1)
        return 0
    problems = compare(json.loads(args.compare.read_text()), now)
    for line in problems:
        print(line)
    print(f"{len(now)} tables compared, {len(problems)} differ")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
