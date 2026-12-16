from pathlib import Path
from typing import Any

import pytest

from airledger import transform


def test_selection_reaches_dbt_and_no_selection_builds_everything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands: list[list[str]] = []

    def fake_run(command: list[str], **_: Any) -> None:
        commands.append(command)

    monkeypatch.setattr(transform, "dbt_executable", lambda: "dbt")
    monkeypatch.setattr(transform.subprocess, "run", fake_run)
    transform.run_dbt_build(project_dir=Path("transform"), target="prod", select="tag:hourly")
    transform.run_dbt_build(project_dir=Path("transform"), target="prod")
    assert commands[0][-4:] == [
        "--select",
        "tag:hourly",
        "--indirect-selection",
        "cautious",
    ]
    assert "--select" not in commands[1]
    assert "--indirect-selection" not in commands[1]
