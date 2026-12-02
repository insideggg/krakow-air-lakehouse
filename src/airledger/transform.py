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


def run_dbt_build(*, project_dir: Path, target: str, select: str | None = None) -> None:
    """`select` narrows the build, e.g. "tag:hourly"; None builds every model and test."""
    command = [
        dbt_executable(),
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        target,
        *(["--select", select] if select else []),
    ]
    log.info("dbt build starting", target=target, select=select)
    subprocess.run(command, check=True)  # non-zero exit raises CalledProcessError
