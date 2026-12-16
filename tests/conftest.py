"""Shared fakes. No test in this suite touches the network or the real clock."""

import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from airledger.bronze import LocalBronzeStore
from airledger.gios import GiosClient
from airledger.transform import dbt_executable
from airledger.warehouse.duckdb_wh import DuckDBWarehouse

FIXTURES = Path(__file__).parent / "fixtures"


def _find_dbt() -> str | None:
    try:
        return dbt_executable()
    except FileNotFoundError:
        return None


# Resolved the same way the pipeline resolves it, so a test that runs here
# proves the pipeline would find dbt too
DBT = _find_dbt()

# Every dbt warning fails a test run (a deprecation today is a broken build tomorrow), except
# the result of a test whose severity is `warn`: that is a finding about the data, by design
STRICT = [
    "--warn-error-options",
    '{"error": "all", "warn": ["LogTestResult", "RunResultWarning", "RunResultWarningMessage"]}',
]
needs_dbt = pytest.mark.skipif(DBT is None, reason="dbt is not installed: uv sync --all-extras")
T0 = datetime(2026, 11, 16, 10, 5, 0, tzinfo=UTC)


class FakeClock:
    """A clock that only moves when a test moves it"""

    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += timedelta(**delta)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def current_body() -> str:
    return (FIXTURES / "current_pm10.json").read_text(encoding="utf-8")


@pytest.fixture
def store(tmp_path: Path) -> LocalBronzeStore:
    return LocalBronzeStore(tmp_path / "bronze")


@pytest.fixture
def warehouse(tmp_path: Path) -> DuckDBWarehouse:
    return DuckDBWarehouse(tmp_path / "wh.duckdb", raw_schema="air_raw", gold_schema="air_gold")


Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def make_client(clock: FakeClock) -> Iterator[Callable[[Handler], GiosClient]]:
    """Build a GiosClient whose HTTP layer is a function the test supplies"""
    opened: list[httpx.Client] = []

    def factory(handler: Handler) -> GiosClient:
        http = httpx.Client(
            base_url="https://api.test/pjp-api/v1/rest", transport=httpx.MockTransport(handler)
        )
        opened.append(http)
        return GiosClient(http, sleep=lambda _: None, clock=clock)

    yield factory
    for http in opened:
        http.close()


def page_with(body: str, **overrides: object) -> str:
    """Return the fixture body with top-level keys replaced"""
    return json.dumps({**json.loads(body), **overrides}, ensure_ascii=False)
