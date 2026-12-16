"""Create a DuckDB file with the raw tables and no rows (dbt can then build on it).

    uv run python scripts/empty_warehouse.py data/docs.duckdb

Used by CI to generate the dbt docs site: docs need the tables to exist to read their
columns, not any data. Also handy to check a model compiles and runs on a clean slate.
"""

import sys
from pathlib import Path

from airledger.warehouse.base import RAW_TABLES
from airledger.warehouse.duckdb_wh import DuckDBWarehouse


def main() -> None:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "data/empty.duckdb")
    path.unlink(missing_ok=True)
    warehouse = DuckDBWarehouse(path, raw_schema="air_raw", gold_schema="air_gold")
    for spec in RAW_TABLES:
        warehouse.ensure_table(spec)
    print(f"created {len(RAW_TABLES)} empty raw tables in {path}")


if __name__ == "__main__":
    main()
