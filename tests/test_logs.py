import json
import logging
from collections.abc import Iterator

import pytest
import structlog

from airledger.logs import configure_logging


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    structlog.reset_defaults()
    logging.basicConfig(handlers=[logging.NullHandler()], force=True)


def test_json_lines_carry_cloud_logging_keys_and_bound_context(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(json_output=True)
    log = structlog.stdlib.get_logger("airledger.test")

    with structlog.contextvars.bound_contextvars(run_id="r-1"):
        log.info("ingest finished", pages=29, failed_sensor_ids=[])
    log.warning("outside the run")

    first, second = (json.loads(line) for line in capsys.readouterr().out.splitlines())
    assert first["severity"] == "INFO"
    assert first["message"] == "ingest finished"
    assert first["pages"] == 29
    assert first["run_id"] == "r-1"  # bound once, present on every line inside the block
    assert first["timestamp"].endswith("Z")
    assert "run_id" not in second  # the binding ended with the block


def test_third_party_stdlib_lines_get_the_same_format(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(json_output=True)
    logging.getLogger("some.library").error("connection reset")

    line = json.loads(capsys.readouterr().out)
    assert (line["severity"], line["message"], line["logger"]) == (
        "ERROR",
        "connection reset",
        "some.library",
    )


def test_exceptions_become_structured(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(json_output=True)
    try:
        raise ValueError("bad value")
    except ValueError:
        structlog.stdlib.get_logger("airledger.test").exception("load failed")

    line = json.loads(capsys.readouterr().out)
    assert line["exception"][0]["exc_type"] == "ValueError"


def test_console_mode_is_readable_text(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(json_output=False)
    structlog.stdlib.get_logger("airledger.test").info("ingest finished", pages=29)

    out = capsys.readouterr().out
    assert "ingest finished" in out
    assert "pages" in out
    assert not out.lstrip().startswith("{")
