"""The single entrypoint. Local runs, Cloud Run Jobs and (from Phase 4) Airflow all call this.

This is the composition root: it reads settings and the clock once, builds the
real collaborators, and passes them down. Nothing below this file reads the
environment or the clock.

Every command is one named function with the same signature, so the parser
only maps a word to a function and `main` only calls it
"""

import argparse
from collections.abc import Callable, Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path

import httpx
import structlog

from airledger.archival import plan_backfill, run_backfill
from airledger.bronze import build_bronze_store
from airledger.clock import utc_now
from airledger.config import Settings
from airledger.contracts import ContractViolation
from airledger.gios import GiosClient
from airledger.ingest import IngestResult, ingest_current, ingest_metadata, recheck_archival
from airledger.landing import load_fetch_date, load_range
from airledger.legacy import import_legacy
from airledger.logs import configure_logging
from airledger.metadata import load_metadata_date
from airledger.ratelimit import MinIntervalLimiter
from airledger.transform import run_dbt_build
from airledger.warehouse import build_warehouse

log = structlog.stdlib.get_logger("airledger")

USER_AGENT = "airledger/0.2 (+https://github.com/insideggg/krakow-air-lakehouse)"

Command = Callable[[Settings, argparse.Namespace], int]


# steps, each performs its job
def _http(settings: Settings, timeout_s: float) -> httpx.Client:
    return httpx.Client(
        base_url=settings.gios_base_url, timeout=timeout_s, headers={"User-Agent": USER_AGENT}
    )


def _require_sensors(settings: Settings) -> list[int]:
    if not settings.sensor_ids:
        raise SystemExit("AIRLEDGER_SENSOR_IDS is empty: nothing to fetch")
    return settings.sensor_ids


def _ingest(settings: Settings) -> IngestResult:
    sensor_ids = _require_sensors(settings)
    with _http(settings, settings.http_timeout_s) as http:
        return ingest_current(
            client=GiosClient(http, page_size=settings.page_size),
            store=build_bronze_store(settings.bronze_root),
            sensor_ids=sensor_ids,
            clock=utc_now,
        )


def _load(settings: Settings, fetch_dates: Iterable[date]) -> None:
    store, sink = build_bronze_store(settings.bronze_root), build_warehouse(settings)
    for fetch_date in sorted(set(fetch_dates)):
        load_fetch_date(store=store, sink=sink, fetch_date=fetch_date)


def _load_metadata(settings: Settings, fetch_dates: Iterable[date]) -> bool:
    """Metadata snapshots -> their raw tables. Returns False if a contract broke.

    A broken metadata contract must not stop measurements: the dims keep yesterday's
    versions, the facts stay fresh, and the job exits non-zero so someone looks.
    """
    store, sink = build_bronze_store(settings.bronze_root), build_warehouse(settings)
    ok = True
    for fetch_date in sorted(set(fetch_dates)):
        try:
            load_metadata_date(store=store, sink=sink, fetch_date=fetch_date)
        except ContractViolation as exc:
            log.error("metadata contract broken", fetch_date=str(fetch_date), error=str(exc))
            ok = False
    return ok


# The hourly job rebuilds only what the app reads. Every model reads all of landing until
# Phase 3 makes the fact incremental, so each extra model multiplies the bytes scanned
# every hour. The correction marts change once a day at most: the daily job builds them
HOURLY_SELECTION = "tag:hourly"


def _transform(settings: Settings, select: str | None = None, full_refresh: bool = False) -> None:
    run_dbt_build(
        project_dir=settings.dbt_project_dir,
        target=settings.dbt_target,
        select=select,
        full_refresh=full_refresh,
    )


# commands
def _run_ingest(settings: Settings, args: argparse.Namespace) -> int:
    return 1 if _ingest(settings).failed_sensor_ids else 0


def _run_load(settings: Settings, args: argparse.Namespace) -> int:
    _load(settings, [args.fetch_date or utc_now().date()])
    return 0


def _run_replay(settings: Settings, args: argparse.Namespace) -> int:
    """Reload a range of bronze into landing. Idempotent: loaded objects are skipped.

    Fetch dates older than the fact's lookback need `transform --full-refresh` afterwards.
    """
    until = args.until or utc_now().date()
    load_range(
        store=build_bronze_store(settings.bronze_root),
        sink=build_warehouse(settings),
        since=args.since,
        until=until,
    )
    days = [args.since + timedelta(days=n) for n in range((until - args.since).days + 1)]
    return 0 if _load_metadata(settings, days) else 1


def _run_transform(settings: Settings, args: argparse.Namespace) -> int:
    _transform(settings, select=args.select, full_refresh=args.full_refresh)
    return 0


def _run_pipeline(settings: Settings, args: argparse.Namespace) -> int:
    """Ingest, load, transform. Sensor failures still load and transform the rest"""
    result = _ingest(settings)
    # As i stated, fetch_date comes from the ingest result, never from second glance at clock
    # this ensure the straddled midnight run stays consistent
    _load(settings, [result.fetch_date])
    _transform(settings, HOURLY_SELECTION)
    if result.failed_sensor_ids:
        log.error("sensors failed", failed_sensor_ids=list(result.failed_sensor_ids))
        return 1
    return 0


def _run_archival(settings: Settings, args: argparse.Namespace) -> int:
    """Daily: metadata snapshot, archival re-check, backfill until the budget, load, transform.

    One limiter for the whole run: every archival and metadata call, retries included,
    is at least `archival_min_interval_s` after the previous one.
    """
    sensor_ids = _require_sensors(settings)
    store = build_bronze_store(settings.bronze_root)
    limiter = MinIntervalLimiter(settings.archival_min_interval_s)
    today = utc_now().date()
    fetch_dates = {today}
    exit_code = 0
    with _http(settings, settings.archival_timeout_s) as http:
        client = GiosClient(http, page_size=settings.page_size, limiter=limiter)
        meta = ingest_metadata(
            client=client, store=store, station_filter=settings.station_filter, clock=utc_now
        )
        recheck = recheck_archival(
            client=client,
            store=store,
            sensor_ids=sensor_ids,
            clock=utc_now,
            day_number=settings.recheck_day_number,
        )
        fetch_dates |= {meta.fetch_date, recheck.fetch_date}
        if not (meta.ok and recheck.ok):
            exit_code = 1
        if args.no_backfill or settings.backfill_start is None or settings.backfill_end is None:
            log.info("backfill skipped", configured=settings.backfill_start is not None)
        else:
            chunks = plan_backfill(
                sensor_ids,
                start=settings.backfill_start,
                end=settings.backfill_end,
                chunk_days=settings.backfill_chunk_days,
                today=today,
            )
            budget = args.budget_s if args.budget_s is not None else settings.backfill_budget_s
            backfill = run_backfill(
                client=client, store=store, chunks=chunks, clock=utc_now, budget_s=budget
            )
            fetch_dates |= backfill.fetch_dates
            if backfill.stopped_by == "failures":
                exit_code = 1
    _load(settings, fetch_dates)
    if not _load_metadata(settings, {meta.fetch_date}):
        exit_code = 1
    _transform(settings)
    return exit_code


def _run_import_legacy(settings: Settings, args: argparse.Namespace) -> int:
    import_legacy(
        root=args.root, store=build_bronze_store(settings.bronze_root), dry_run=args.dry_run
    )
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="airledger")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("ingest", help="API -> bronze").set_defaults(run=_run_ingest)

    load = commands.add_parser("load", help="bronze -> landing")
    load.add_argument("--fetch-date", type=date.fromisoformat, help="default: today in UTC")
    load.set_defaults(run=_run_load)

    replay = commands.add_parser("replay", help="bronze -> landing for a range of fetch dates")
    replay.add_argument("--since", type=date.fromisoformat, required=True)
    replay.add_argument("--until", type=date.fromisoformat, help="default: today in UTC")
    replay.set_defaults(run=_run_replay)

    transform = commands.add_parser("transform", help="dbt build")
    transform.add_argument("--select", help="a dbt selection, e.g. tag:hourly")
    transform.add_argument(
        "--full-refresh",
        action="store_true",
        help="rebuild incremental models from all of landing (after an old replay)",
    )
    transform.set_defaults(run=_run_transform)
    commands.add_parser("pipeline", help="ingest, load, transform").set_defaults(run=_run_pipeline)

    archival = commands.add_parser("archival", help="daily: metadata, re-check, backfill")
    archival.add_argument("--no-backfill", action="store_true")
    archival.add_argument("--budget-s", type=float, help="override AIRLEDGER_BACKFILL_BUDGET_S")
    archival.set_defaults(run=_run_archival)

    legacy = commands.add_parser("import-legacy", help="Phase 0 collector files -> bronze")
    legacy.add_argument("--root", type=Path, required=True)
    legacy.add_argument("--dry-run", action="store_true")
    legacy.set_defaults(run=_run_import_legacy)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    run: Command = args.run
    return run(Settings(), args)


if __name__ == "__main__":
    raise SystemExit(main())
