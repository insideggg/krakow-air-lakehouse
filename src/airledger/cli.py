"""The single entrypoint. Local runs, Cloud Run Jobs and (from Phase 4) Airflow all call this.

This is the composition root: it reads settings and the clock once, builds the
real collaborators, and passes them down. Nothing below this file reads the
environment or the clock.

Every command is one named function with the same signature, so the parser
only maps a word to a function and `main` only calls it
"""

import argparse
import os
from collections.abc import Callable, Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path

import httpx
import structlog

from airledger.alerts import Alert, Severity, raise_alert
from airledger.archival import BackfillResult, plan_backfill, run_backfill, run_recheck
from airledger.bronze import BronzeStore, build_bronze_store
from airledger.clock import utc_now
from airledger.config import Settings
from airledger.contracts import ContractViolation
from airledger.gios import GiosClient
from airledger.ingest import IngestResult, ingest_current, ingest_metadata
from airledger.landing import load_fetch_date, load_range
from airledger.legacy import import_legacy
from airledger.logs import configure_logging
from airledger.metadata import load_metadata_date
from airledger.ratelimit import MinIntervalLimiter
from airledger.transform import run_dbt_build, run_dbt_freshness
from airledger.warehouse import build_warehouse

log = structlog.stdlib.get_logger("airledger")

USER_AGENT = "airledger/0.2 (+https://github.com/insideggg/krakow-air-lakehouse)"

Command = Callable[[Settings, argparse.Namespace], int]


# steps, each performs its job
def _http(settings: Settings, timeout_s: float) -> httpx.Client:
    return httpx.Client(
        base_url=settings.gios_base_url, timeout=timeout_s, headers={"User-Agent": USER_AGENT}
    )


def _interval_day(args: argparse.Namespace) -> tuple[date, date]:
    """(D, today): the data-interval day to work on, and the real date for "is D over?".

    Airflow passes D (`--date {{ data_interval_start | ds }}`).
    Cloud Scheduler passes nothing, so D is yesterday in UTC: the only place a scheduled run reads the clock.
    """
    today = utc_now().date()
    return (args.date or today - timedelta(days=1)), today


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


def _recheck(
    setting: Settings, client: GiosClient, store: BronzeStore, day: date, today: date
) -> BackfillResult:
    return run_recheck(
        client=client,
        store=store,
        sensor_ids=_require_sensors(setting),
        day=day,
        days=setting.recheck_days,
        today=today,
        clock=utc_now,
    )


def _transform(settings: Settings, select: str | None = None, full_refresh: bool = False) -> None:
    run_dbt_build(
        project_dir=settings.dbt_project_dir,
        target=settings.dbt_target,
        select=select,
        full_refresh=full_refresh,
    )


def _quality(settings: Settings, day: date) -> int:
    """Tickets for day D's imperfect data; a page only if D has no data at all.

    Deterministic: it reads marts built from landing, so re-running a day raises the same
    alerts, which are already recorded, so nothing new is written
    """
    store, warehouse = build_bronze_store(settings.bronze_root), build_warehouse(settings)

    def alert(severity: Severity, check: str, subject: str, message: str) -> bool:
        return raise_alert(
            Alert(severity, "quality", check, subject, day.isoformat(), message),
            store=store,
            sink=warehouse,
            clock=utc_now,
        )

    sensors = warehouse.day_quality(day)
    if not sensors:
        alert("page", "no_data_for_day", "all_sensors", f"no hourly rows at all for {day}")
        return 1
    ticket = 0
    for s in sensors:
        if not s.meets_daily_rule:
            ticket += alert(
                "ticket",
                "completeness_below_rule",
                s.sensor_code,
                f"{s.hours_with_value} of 24 hours with value (rule: 18)",
            )
        if s.hours_quarantined:
            ticket += alert(
                "ticket",
                "values_quarantined",
                s.sensor_code,
                f"{s.hours_quarantined} hour(s) with value outside the plausible range",
            )
    log.info("quality checked", day=str(day), sensors=len(sensors), new_tickets=ticket)
    return 0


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
    """Daily (Cloud Run): metadata snapshot, re-check of day D, backfill slice, load, transform.

    One limiter for the whole run: every archival and metadata call, retries included,
    is at least `archival_min_interval_s` after the previous one.
    """
    sensor_ids = _require_sensors(settings)
    day, today = _interval_day(args)
    store = build_bronze_store(settings.bronze_root)
    limiter = MinIntervalLimiter(settings.archival_min_interval_s)
    fetch_dates = {today}
    exit_code = 0
    with _http(settings, settings.archival_timeout_s) as http:
        client = GiosClient(http, page_size=settings.page_size, limiter=limiter)
        meta = ingest_metadata(
            client=client, store=store, station_filter=settings.station_filter, clock=utc_now
        )
        recheck = _recheck(settings, client, store, day, today)
        fetch_dates |= {meta.fetch_date} | recheck.fetch_dates
        if not meta.ok or recheck.failed:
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
    if _quality(settings, day):
        exit_code = 1
    return exit_code


def _run_recheck(settings: Settings, args: argparse.Namespace) -> int:
    """[Owner: Airflow] Re-check of day D, then load what it points to. Airflow's daily task; safe to re-run.

    A second run of the same D calls nothing (the markers exist) and loads the same bronze
    objects again, which inserts nothing: identical tables.
    """
    day, today = _interval_day(args)
    store = build_bronze_store(settings.bronze_root)
    limiter = MinIntervalLimiter(settings.archival_min_interval_s)
    with _http(settings, settings.archival_timeout_s) as http:
        client = GiosClient(http, page_size=settings.page_size, limiter=limiter)
        result = _recheck(settings, client, store, day, today)
    _load(settings, result.fetch_dates)
    log.info("recheck loaded", day=str(day), fetch_dates=sorted(map(str, result.fetch_dates)))
    return 1 if result.failed else 0


def _run_metadata(settings: Settings, args: argparse.Namespace) -> int:
    """Snapshot station and sensor metadata now, and load it. Never for a past day"""
    store = build_bronze_store(settings.bronze_root)
    limiter = MinIntervalLimiter(settings.archival_min_interval_s)
    with _http(settings, settings.archival_timeout_s) as http:
        client = GiosClient(http, page_size=settings.page_size, limiter=limiter)
        meta = ingest_metadata(
            client=client, store=store, station_filter=settings.station_filter, clock=utc_now
        )
    loaded = _load_metadata(settings, {meta.fetch_date})
    return 0 if meta.ok and loaded else 1


def _run_quality(settings: Settings, args: argparse.Namespace) -> int:
    day, _ = _interval_day(args)
    return _quality(settings, day)


def _run_alert(settings: Settings, args: argparse.Namespace) -> int:
    """Record one alert. Airflow's on_failure_callback calls this."""
    raise_alert(
        Alert(args.severity, args.source, args.check, args.subject, args.window, args.message),
        store=build_bronze_store(settings.bronze_root),
        sink=build_warehouse(settings),
        clock=utc_now,
    )
    return 0


def _run_freshness(settings: Settings, args: argparse.Namespace) -> int:
    """dbt source freshness: exit 1 when landing is older than the SLO [>2h] (error_after)."""
    return run_dbt_freshness(project_dir=settings.dbt_project_dir, target=settings.dbt_target)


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

    day_help = "data-interval day D, YYYY-MM-DD (default: yesterday in UTC)"
    archival = commands.add_parser("archival", help="daily: metadata, re-check, backfill")
    archival.add_argument("--date", type=date.fromisoformat, help=day_help)
    archival.add_argument("--no-backfill", action="store_true")
    archival.add_argument("--budget-s", type=float, help="override AIRLEDGER_BACKFILL_BUDGET_S")
    archival.set_defaults(run=_run_archival)

    recheck = commands.add_parser("recheck", help="re-check day D from the archival endpoint")
    recheck.add_argument("--date", type=date.fromisoformat, help=day_help)
    recheck.set_defaults(run=_run_recheck)

    commands.add_parser("metadata", help="snapshot metadata now").set_defaults(run=_run_metadata)
    quality = commands.add_parser("quality", help="tickets for day D's data quality")
    quality.add_argument("--date", type=date.fromisoformat, help=day_help)
    quality.set_defaults(run=_run_quality)

    alert = commands.add_parser("alert", help="record one alert (at most once per key)")
    alert.add_argument("--severity", choices=["page", "ticket"], required=True)
    alert.add_argument("--source", required=True)
    alert.add_argument("--check", required=True)
    alert.add_argument("--subject", required=True)
    alert.add_argument("--window", required=True, help="the run id or day it is about")
    alert.add_argument("--message")
    alert.set_defaults(run=_run_alert)
    commands.add_parser("freshness", help="is landing within SLO?").set_defaults(run=_run_freshness)

    legacy = commands.add_parser("import-legacy", help="Phase 0 collector files -> bronze")
    legacy.add_argument("--root", type=Path, required=True)
    legacy.add_argument("--dry-run", action="store_true")
    legacy.set_defaults(run=_run_import_legacy)

    return parser


# Commands that report their own problems: alerting on their exit code would double them
_SELF_REPORTING = {"alert", "quality"}


def _alert_failure(settings: Settings, args: argparse.Namespace, what: str) -> None:
    """Best effort: a failed alert must never hide the failure it reports"""
    if not settings.alert_on_failure or args.command in _SELF_REPORTING:
        return
    execution = os.environ.get("CLOUD_RUN_EXECUTION")  # set by Cloud Run for every job run
    try:
        raise_alert(
            Alert(
                "ticket",  # a cause, not a symptom: stale data is what pages (freshness)
                "cloud_run" if execution else "cli",
                "command_failed",
                args.command,
                execution or utc_now().isoformat(timespec="seconds"),
                what,
            ),
            store=build_bronze_store(settings.bronze_root),
            sink=build_warehouse(settings),
            clock=utc_now,
        )
    except Exception:  # the original failure matters more tham its alert
        log.exception("could not record the failure alert")


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    settings = Settings()
    run: Command = args.run
    try:
        code = run(settings, args)
    except Exception as exc:
        _alert_failure(settings, args, f"raised {type(exc).__name__}: {exc}")
        raise
    if code != 0:
        _alert_failure(settings, args, f"exited with {code}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
