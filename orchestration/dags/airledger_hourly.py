"""Air Ledger hourly: fetch the current window, load it, build the fact, check freshness.

This DAG observes the PRESENT: the current endpoint only serves about three days, so an
old interval cannot be fetched again. It does not catch up, and LatestOnlyOperator skips
everything in a run that is not the latest. History belongs to airledger_daily.

Freshness runs even when the pipeline failed (trigger_rule all_done): during an outage,
the pipeline's failures are tickets, and freshness is the one task that pages, once a day,
when landing is older than the 2 h SLO. Because freshness is a leaf that survives a failed
pipeline, a `watcher` task keeps the run red when anything failed (found in the drill
rehearsal: without it the run showed success during the outage).
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable
from airledger_common import DEFAULT_ARGS, airledger, alert_on_failure, watcher

HOURLY = CronDataIntervalTimetable("35 * * * *", timezone="UTC")  # Gios pyblish by ~:30

with DAG(
    dag_id="airledger_hourly",
    schedule=HOURLY,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 2, "execution_timeout": timedelta(minutes=20)},
    tags=["airledger"],
    doc_md=__doc__,
):
    latest_only = LatestOnlyOperator(task_id="latest_only", pool="default_pool")
    pipeline = airledger("pipeline", "pipeline")
    freshness = airledger(
        "freshness",
        "freshness",
        retries=0,
        trigger_rule="all_done",
        on_failure_callback=alert_on_failure("page", "freshness_slo_breached", per_day=True),
    )

    latest_only >> pipeline >> freshness
    [pipeline, freshness] >> watcher()
