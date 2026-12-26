"""Air Ledger daily: re-check day D, rebuild every model, file tickets for D's data quality.

Data interval: one UTC day, [D 00:00, D+1 00:00). The run for D starts after D ends.
Every task is named by D, never by "now" (B06), so running D again (a retry, a backfill)
calls the API zero times and reproduces the same tables:

    airflow backfill create --dag-id airledger_daily \\
        --from-date 2026-12-08 --to-date 2026-12-14 --reprocess-behavior completed

The metadata snapshot is the one step that cannot be re-run for a past day: GIOŚ only
says what is true now. LatestOnlyOperator skips it in backfills.
"""

from datetime import UTC, datetime

from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable
from airledger_common import DEFAULT_ARGS, airledger

# Airflow 3: a cron STRING schedules runs without data intervals (CronTriggerTimetable)
# Asking for CronDataIntervalTimetable is what makes data_interval_start mean "day D".
DAILY = CronDataIntervalTimetable("0 0 * * *", timezone="UTC")
DAY = "{{ data_interval_start | ds }}"

with DAG(
    dag_id="airledger_daily",
    schedule=DAILY,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,  # history is filled by explicit backfills, not by accidental catch-up
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["airledger"],
    doc_md=__doc__,
):
    latest_only = LatestOnlyOperator(task_id="latest_only", pool="default_pool")
    metadata = airledger("snapshot_metadata", "metadata")
    recheck = airledger("recheck", f"recheck --date {DAY}")
    # none_failed: run after recheck even when latest_only skipped the metadata snaphot
    transform = airledger("transform", "transform", retries=1, trigger_rule="none_failed")
    # quality reports its own findings (tickets, or the no-data page): no second alert on top
    quality = airledger("quality", f"quality --date {DAY}", retries=0, on_failure_callback=None)

    latest_only >> metadata
    [metadata, recheck] >> transform >> quality
