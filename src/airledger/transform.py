"""Step 3 of the pipeline: run dbt. dbt's CLI is its stable interface, so call that"""

import shutil
import subprocess
import sys
from pathlib import Path

import structlog

log = structlog.stdlib.get_logger(__name__)


def dbt_executable() -> str:
    """The dbt installed alongside this Python, else whatever PATH finds.

    A virtual environment keeps its commands next to its interpreter
    (.venv/bin/dbt beside .venv/bin/python). Looking there first finds dbt even
    when the environment was never activated: an IDE test runner, or a cron line
    that calls .venv/bin/airledger directly"""
    besides_python = Path(sys.executable).with_name("dbt")
    if besides_python.is_file():
        return str(besides_python)
    on_path = shutil.which("dbt")
    if on_path is None:
        raise FileNotFoundError("dbt is not installed: run `uv sync --all-extras`")
    return on_path


def run_dbt_build(
    *, project_dir: Path, target: str, select: str | None = None, full_refresh: bool = False
) -> None:
    """`select` narrows the build, e.g. "tag:hourly"; None builds every model and test.

    `full_refresh` rebuilds incremental models from all of landing. Needed after loading
    fetch dates older than the fact's lookback (a replay or a legacy import): the
    incremental build only reads the newest fetch dates.
    """
    command = [
        dbt_executable(),
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        target,
        # cautious: with a selection, should be run only tests whose parents are ALL selected. The
        # hourly build must not run fact -> dim_sensor relationships: dims build daily.
        # (hourly job do not build dim_sensor)
        *(["--select", select, "--indirect-selection", "cautious"] if select else []),
        *(["--full-refresh"] if full_refresh else []),
    ]
    log.info("dbt build starting", target=target, select=select, full_refresh=full_refresh)
    subprocess.run(command, check=True)  # non-zero exit raises CalledProcessError


def run_dbt_freshness(*, project_dir: Path, target: str) -> int:
    """`dbt source freshness`; returns its exit code: 1 when a source is past error_after.

    A breach is not an exception here: it is the answer to the question asked. The caller
    turns a non-zero code into a failed task, and the failed task into an alert.
    """
    command = [
        dbt_executable(),
        "source",
        "freshness",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        target,
    ]
    log.info("dbt source freshness starting", target=target)
    return subprocess.run(command, check=False).returncode
