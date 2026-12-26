"""The DAGs load, run by data interval, and render the commands we expect.

Runs in its own environment, with Airflow installed and our package NOT installed (the
DAGs only build command lines):  make dag-test
"""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pendulum
import pytest
from _pytest.monkeypatch import MonkeyPatch
from airflow.dag_processing.dagbag import DagBag
from airflow.timetables.interval import CronDataIntervalTimetable

DAGS = Path(__file__).parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))  # Airflow 3.4: examples are config switch, not an arg


class FakeVariables:
    def __init__(self, values: dict[str, Any]) -> None:
        self.values = values

    def get(self, name: str, default: str = "") -> str:
        return self.values.get(name, default)


def render(dag: Any, task_id: str, day: datetime, variables: dict[str, Any] | None = None) -> str:
    """The bash command a task would run for the data interval starting at `day`"""
    task = dag.get_task(task_id)
    env = dag.get_template_env()
    context = {
        "data_interval_start": pendulum.instance(day),
        "var": {"value": FakeVariables(variables or {})},
    }
    return env.from_string(task.bash_command).render(**context)


def test_both_dags_load_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"airledger_daily", "airledger_hourly"}


@pytest.mark.parametrize("dag_id", ["airledger_daily", "airledger_hourly"])
def test_schedules_have_read_data_intervals(dagbag: DagBag, dag_id: str) -> None:
    """Airflow 3 gives a cron STRING no data interval; ours must be explicit"""
    dag = dagbag.dags[dag_id]
    assert isinstance(dag.timetable, CronDataIntervalTimetable)
    assert dag.catchup is False and dag.max_active_runs == 1


def test_the_daily_interval_is_one_utc_day(dagbag: DagBag) -> None:
    dag = dagbag.dags["airledger_daily"]
    interval = dag.timetable.infer_manual_data_interval(
        run_after=pendulum.datetime(2026, 12, 15, 0, 5, tz="UTC")
    )
    assert (interval.start, interval.end) == (
        pendulum.datetime(2026, 12, 14, tz="UTC"),
        pendulum.datetime(2026, 12, 15, tz="UTC"),
    )


def test_daily_order_and_trigger_rules(dagbag: DagBag) -> None:
    dag = dagbag.dags["airledger_daily"]
    up = {t.task_id: sorted(t.upstream_task_ids) for t in dag.tasks}
    assert up == {
        "latest_only": [],
        "snapshot_metadata": ["latest_only"],
        "recheck": [],
        "transform": ["recheck", "snapshot_metadata"],
        "quality": ["transform"],
    }
    # skipped metadata (a backfill) must not skip the rebuild
    assert dag.get_task("transform").trigger_rule == "none_failed"


def test_hourly_freshness_runs_even_after_a_failed_pipeline(dagbag: DagBag) -> None:
    dag = dagbag.dags["airledger_hourly"]
    assert dag.get_task("freshness").upstream_task_ids == {"pipeline"}
    assert dag.get_task("freshness").trigger_rule == "all_done"


def test_a_failed_pipeline_still_fails_the_hourly_run(dagbag: DagBag) -> None:
    """freshness (all_done) is a leaf that succeeds after a failure; the watcher keeps it red"""
    dag = dagbag.dags["airledger_hourly"]
    watcher = dag.get_task("watcher")
    assert watcher.trigger_rule == "one_failed"
    assert watcher.upstream_task_ids == {"pipeline", "freshness"}
    assert {t.task_id for t in dag.leaves} == {"watcher"}


@pytest.mark.parametrize("dag_id", ["airledger_daily", "airledger_hourly"])
def test_every_cli_task_queues_on_the_one_warehouse_slot(dagbag: DagBag, dag_id: str) -> None:
    dag = dagbag.dags[dag_id]
    for task in dag.tasks:
        if task.task_id in {"latest_only", "watcher"}:
            continue
        assert task.pool == "warehouse", task.task_id
        # quality raises its own alerts (as in the CLI's _SELF_REPORTING); the rest need one
        assert bool(task.on_failure_callback) == (task.task_id != "quality"), task.task_id


def test_commands_are_named_by_the_interval_not_by_now(dagbag: DagBag) -> None:
    dag = dagbag.dags["airledger_daily"]
    day = datetime(2026, 12, 14, tzinfo=UTC)
    assert render(dag, "recheck", day).endswith("airledger recheck --date 2026-12-14")
    assert render(dag, "quality", day).endswith("airledger quality --date 2026-12-14")


def test_the_drill_variable_overrides_the_api_url_without_a_deploy(dagbag: DagBag) -> None:
    dag = dagbag.dags["airledger_hourly"]
    day = datetime(2026, 12, 14, 10, 35, tzinfo=UTC)
    normal = render(dag, "pipeline", day)
    drill = render(dag, "pipeline", day, {"gios_base_url": "http://10.255.255.1"})
    assert normal.strip() == "airledger pipeline"
    assert drill.strip() == "AIRLEDGER_GIOS_BASE_URL=http://10.255.255.1 airledger pipeline"


def test_the_failure_callback_records_one_alert_through_the_cli(
    monkeypatch: MonkeyPatch,
) -> None:
    import airledger_common

    calls: list[list[str]] = []
    monkeypatch.setattr(airledger_common.subprocess, "run", lambda argv, **kw: calls.append(argv))

    class TI:
        dag_id, task_id, try_number = "airledger_hourly", "freshness", 1

    class Run:
        run_id = "scheduled__2026-1214T10:35:00+00:00"

    context = {
        "ti": TI(),
        "dag_run": Run(),
        "data_interval_start": pendulum.datetime(2026, 12, 14, 9, 35, tz="UTC"),
        "exception": RuntimeError("stale"),
    }
    airledger_common.alert_on_failure("page", "freshness_slo_breached", per_day=True)(context)
    airledger_common.alert_on_failure("ticket", "task_failed")(context)
    page, ticket = calls
    # per_day: every failed hourly run of the 14th maps to ONE page
    assert page[page.index("--window") + 1] == "2026-12-14"
    assert page[page.index("--severity") + 1] == "page"
    assert ticket[ticket.index("--window") + 1] == Run.run_id
