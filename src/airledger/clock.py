"""The only module allowed to read the wall clock.

Everything else receives a time (or a Clock) as an argument, so a test can
freeze it and a backfill can replay it.
---
We introduce the dependency injection here: Object receives what it needs from outside
                                            instead of creating it inside
"""

from collections.abc import Callable
from datetime import UTC, datetime

Clock = Callable[[], datetime]


def utc_now() -> datetime:
    return datetime.now(UTC)
