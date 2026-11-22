"""The single entrypoint. Local runs, Cloud Run Jobs and (from Phase 4) Airflow all call this.

This is the composition root: it reads settings and the clock once, builds the
real collaborators, and passes them down. Nothing below this file reads the
environment or the clock.

Every command is one named function with the same signature, so the parser
only maps a word to a function and `main` only calls it
"""

import argparse
from collections.abc import Callable, Sequence
from datetime import date

import httpx
import structlog

from airledger.bronze import build_bronze_store
from airledger.clock import utc_now
from airledger.config import Settings
from airledger.gios import GiosClient
from airledger.ingest import IngestResult, ingest_current
from airledger.landing import load_fetch_date
from airledger.logs import configure_logging
from airledger.transform import run_dbt_build
from airledger.warehouse import build_warehouse

log = structlog.stdlib.get_logger("airledger")

USER_AGENT = "airledger/0.1 (+https://github.com/insideggg/krakow-air-lakehouse)"

Command = Callable[[Settings, argparse.Namespace], int]


# steps, each performs its job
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


def _load(settings: Settings, fetch_date: date) -> None:
    load_fetch_date(
        store=build_bronze_store(settings.bronze_root),
        sink=build_warehouse(settings),
        fetch_date=fetch_date,
    )


def _transform(settings: Settings) -> None:
    run_dbt_build(project_dir=settings.dbt_project_dir, target=settings.dbt_target)


# commands
def _run_ingest(settings: Settings, args: argparse.Namespace) -> int:
    return 1 if _ingest(settings).failed_sensor_ids else 0


def _run_load(settings: Settings, args: argparse.Namespace) -> int:
    _load(settings, args.fetch_date or utc_now().date())
    return 0


def _run_transform(settings: Settings, args: argparse.Namespace) -> int:
    _transform(settings)
    return 0


def _run_pipeline(settings: Settings, args: argparse.Namespace) -> int:
    """Ingest, load, transform. Sensor failures still load and transform the rest"""
    result = _ingest(settings)
    # As i stated, fetch_date comes from the ingest result, never from second glance at clock
    # this ensure the straddled midnight run stays consistent
    _load(settings, result.fetch_date)
    _transform(settings)
    if result.failed_sensor_ids:
        log.error("sensors failed", failed_sensor_ids=list(result.failed_sensor_ids))
        return 1
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="airledger")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("ingest", help="API -> bronze").set_defaults(run=_run_ingest)

    load = commands.add_parser("load", help="bronze -> landing")
    load.add_argument("--fetch-date", type=date.fromisoformat, help="default: today in UTC")
    load.set_defaults(run=_run_load)

    commands.add_parser("transform", help="dbt build").set_defaults(run=_run_transform)
    commands.add_parser("pipeline", help="ingest, load, transform").set_defaults(run=_run_pipeline)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    run: Command = args.run
    return run(Settings(), args)


if __name__ == "__main__":
    raise SystemExit(main())
