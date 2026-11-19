"""The single entrypoint, day-1 version: only `ingest` exists yet.

Day 2 replaces this file with the full version in §9.1, which adds `load`,
`transform` and `pipeline`. The `ingest` part does not change.
"""

import argparse
from collections.abc import Sequence

import httpx

from airledger.bronze import build_bronze_store
from airledger.clock import utc_now
from airledger.config import Settings
from airledger.gios import GiosClient
from airledger.ingest import IngestResult, ingest_current
from airledger.logs import configure_logging

USER_AGENT = "airledger/0.1 (+https://github.com/insideggg/krakow-air-lakehouse)"


def _ingest(settings: Settings) -> IngestResult:
    if not settings.sensor_ids:
        raise SystemExit("AIRLEDGER_SENSOR_IDS is empty: nothing to ingest")
    with httpx.Client(
        base_url=settings.gios_base_url, timeout=30.0, headers={"User-Agent": USER_AGENT}
    ) as http:
        return ingest_current(
            client=GiosClient(http, page_size=settings.page_size),
            store=build_bronze_store(settings.bronze_root),
            sensor_ids=settings.sensor_ids,
            clock=utc_now,
        )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="airledger")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ingest", help="API -> bronze")
    parser.parse_args(argv)

    configure_logging()
    return 1 if _ingest(Settings()).failed_sensor_ids else 0


if __name__ == "__main__":
    raise SystemExit(main())
