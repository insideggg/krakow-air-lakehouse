from itertools import pairwise

from airledger.ratelimit import MinIntervalLimiter


class FakeTime:
    """A monotonic clock that moves only when someone sleeps on it."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def test_calls_are_spaced_by_the_interval_and_the_first_is_free() -> None:
    t = FakeTime()
    limiter = MinIntervalLimiter(30, monotonic=t.monotonic, sleep=t.sleep)
    stamps = []
    for _ in range(4):
        limiter.acquire()
        stamps.append(t.now)
    assert [b - a for a, b in pairwise(stamps)] == [30, 30, 30]
    assert t.slept == [30, 30, 30]


def test_time_spent_elsewhere_counts_toward_the_interval() -> None:
    t = FakeTime()
    limiter = MinIntervalLimiter(30, monotonic=t.monotonic, sleep=t.sleep)
    limiter.acquire()
    t.now += 20  # 20 s response
    limiter.acquire()
    t.now += 45  # a slow response, longer than interval
    limiter.acquire()
    assert t.slept == [10]  # waits only for 20s response, and not at all for slow 45s response
