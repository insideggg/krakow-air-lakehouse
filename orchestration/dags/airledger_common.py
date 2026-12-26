"""Wiring shared by the Air Ledger DAGs. Deliberately thin (B06's thin-DAG rule).

Every task runs ONE `airledger` CLI command, the same entrypoint Cloud Run Jobs call. No
business logic lives here: a DAG file only says what runs, in which order, with which
retries, and who is told when it fails. Everything else is tested in the package.

Decisions:
- One pool slot ("warehouse") for every task. DuckDB lets one process write at a time;
  two tasks writing at once would fail with a lock error. The pool makes it a queue.
- Page on the symptom, ticket the cause. A failed task is a cause (its retries ran, the
  next run usually heals it): a ticket. Stale data is the symptom: the freshness task
  pages. A three-hour outage is then one page, not one per failed hourly run.
- The alert callback calls the CLI too, so alerts go through bronze and the same
  at-most-once table as everything else. Run twice, it records once.
"""

import os
import subprocess
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import task

AIRLEDGER = os.environ.get("AIRLEDGER_BIN", "airledger")  # the job's own venv, not Airflow's
WAREHOUSE_POOL = "warehouse"
GIOS_URL_VARIABLE = "gios_base_url"  # set it to block the API in the drill
# Production waits 5, 10. 20 min between tries. A rehearsal compresses time (5s -> 5, 10, 20s)
# the retry LOGIC under test is the same
RETRY_DELAY = timedelta(seconds=float(os.environ.get("AIRLEDGER_RETRY_DELAY_S", "300")))


def alert_on_failure(severity: str, check: str, per_day: bool = False) -> Callable[..., None]:
    """An on_failure_callback that records one alert via `airledger alert`.

    It fires once, after the LAST retry. `per_day` keys the alert by the data-interval day
    instead of the run, so an outage that fails every hourly run still raises one alert."""

    def callback(context: dict[str, Any]) -> None:
        ti, dag_run = context["ti"], context["dag_run"]
        window = context["data_interval_start"].date().isoformat() if per_day else dag_run.run_id
        subprocess.run(
            [
                AIRLEDGER, "alert",
                "--severity", severity,
                "--source", "airflow",
                "--check", check,
                "--subject", f"{ti.dag_id}.{ti.task_id}",
                "--window", window,
                "--message", f"try {ti.try_number}: {context.get('exception')}"[:500],
            ],
            check=False,    # a callback that raises hides the failure it reports
            timeout=120,
        )  # fmt: skip

    return callback


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "airledger",
    "retries": 3,
    "retry_delay": RETRY_DELAY,
    "retry_exponential_backoff": 2.0,  # 2x multiplier, not a bool
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=45),
    "pool": WAREHOUSE_POOL,
    # per task per DAY: a 3-hour outage fails three hourly runs and files ONE ticket
    "on_failure_callback": alert_on_failure("ticket", "task_failed", per_day=True),
}


def airledger(task_id: str, command: str, **kwargs: Any) -> BashOperator:
    """A task that runs `airledger <command>`.

    The GIOŚ URL can be overridden at run time by an Airflow Variable, without a deploy:
    that is how the drill blocks the API. Unset, the CLI keeps its own default.
    """
    override = (
        f"{{% set url = var.value.get('{GIOS_URL_VARIABLE}', '') %}}"
        "{% if url %}AIRLEDGER_GIOS_BASE_URL={{ url }} {% endif %}"
    )
    return BashOperator(
        task_id=task_id,
        bash_command=f"{override}{AIRLEDGER} {command}",
        append_env=True,  # keep the container's AIRLEDGER_* settings
        **kwargs,
    )


@task(task_id="watcher", trigger_rule="one_failed", retries=0, on_failure_callback=None)
def watcher() -> None:
    """Fail the DAG run when any task failed.

    Airflow sets a run's state from its LEAF tasks. A leaf with trigger_rule all_done (the
    hourly freshness check) succeeds after a failed pipeline, and the run would show green
    during an outage. Wire this downstream of every task: when nothing failed it is skipped,
    and a skipped leaf does not fail the run. No callback: the failed task already alerted.
    """
    raise RuntimeError("an upstream task failed; see its log and its alert")
