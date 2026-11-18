"""Shared fakes. No test in this suite touches the network or the real clock."""

import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from airledger.gios import GiosClient

FIXTURES = Path(__file__).parent / "fixtures"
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
