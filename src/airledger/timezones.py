"""Local wall time -> UTC, one rule per source endpoint (ADR-004).

The two GIOS endpoints label hours on different clocks:
- current:  Europe/Warsaw wall time, which repeats 02:00 in October and skips it in March;
- archival: a fixed UTC+01:00 clock (CET all year), which never repeats or skips.

A wall time that happens twice or never cannot name one instant. It is converted
with fold=0 (the first occurrence) and flagged, so the fact table can prefer an
unflagged observation of the same hour, normally the archival one.
"""

from datetime import UTC, datetime, timedelta, timezone
from enum import StrEnum
from zoneinfo import ZoneInfo

WARSAW = ZoneInfo("Europe/Warsaw")
FIXED_CET = timezone(timedelta(hours=1), "CET")


class LocalTimeIssue(StrEnum):
    AMBIGUOUS = "ambiguous"  # happens twice: the autumn fall-back hour
    NONEXISTENT = "nonexistent"  # never happens: the spring skipped hour


def to_utc(local: datetime, source_endpoint: str) -> tuple[datetime, LocalTimeIssue | None]:
    """Return the UTC instant for a published wall time, and any issue with it"""
    if local.tzinfo is not None:
        raise ValueError("expected a naive wall time, as the API publishes it")
    if source_endpoint == "archival":
        return local.replace(tzinfo=FIXED_CET).astimezone(UTC), None
    if source_endpoint == "current":
        first = local.replace(tzinfo=WARSAW, fold=0)
        second = local.replace(tzinfo=WARSAW, fold=1)
        utc = first.astimezone(UTC)
        if first.utcoffset() == second.utcoffset():
            return utc, None
        # A real wall time survives a round trip through UTC, a skipped one does not
        round_trip = utc.astimezone(WARSAW).replace(tzinfo=None)
        issue = LocalTimeIssue.AMBIGUOUS if round_trip == local else LocalTimeIssue.NONEXISTENT
        return utc, issue
    raise ValueError(f"no time-zone rule for source_endpoint={source_endpoint}")
