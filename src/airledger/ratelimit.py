"""A minimum interval between calls, enforced in our own code.

The probe (Q9) showed GIOS does not enforce its documented 2 requests a minute on the
archival and metadata endpoints. A limit the server will not enforce is ours to keep.
"""

import time
from collections.abc import Callable

import structlog

log = structlog.stdlib.get_logger(__name__)


class MinIntervalLimiter:
    """Blocks until at least `min_interval_s` has passed since the previous call was let through.

    Uses a monotonic clock: wall-clock time can jump (NTP, a clock change), monotonic
    time cannot. `monotonic` and `sleep` are injectable so tests run in microseconds.
    """

    def __init__(
        self,
        min_interval_s: float,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._min_interval_s = min_interval_s
        self._monotonic = monotonic
        self._sleep = sleep
        self._last: float | None = None

    def acquire(self) -> None:
        now = self._monotonic()
        if self._last is not None:
            wait = self._last + self._min_interval_s - now
            if wait > 0:
                log.debug("rate limit wait", wait_s=round(wait, 2))
                self._sleep(wait)
                now = self._monotonic()
        self._last = now
