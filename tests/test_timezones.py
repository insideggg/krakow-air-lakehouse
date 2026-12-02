"""ADR-004: every rule, on the two nights a year where they matter"""

import json
from datetime import UTC, datetime

import pytest

from airledger.contracts import parse_page
from airledger.timezones import LocalTimeIssue, to_utc
from tests.conftest import FIXTURES


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


def wall(*args: int) -> datetime:
    return datetime(*args)  # noqa: DTZ001 - the API publishes naive wall times


@pytest.mark.parametrize(
    ("local", "expected", "issue"),
    [
        # An ordinary winter and summer hour.
        (wall(2026, 11, 15, 14), utc(2026, 11, 15, 13), None),
        (wall(2026, 7, 1, 14), utc(2026, 7, 1, 12), None),
        # 25 Oct 2026, clocks go back at 03:00 CEST: 02:00 happens twice.
        (wall(2026, 10, 25, 1), utc(2026, 10, 24, 23), None),
        (wall(2026, 10, 25, 2), utc(2026, 10, 25, 0), LocalTimeIssue.AMBIGUOUS),  # fold=0
        (wall(2026, 10, 25, 3), utc(2026, 10, 25, 2), None),
        # 28 Mar 2027, clocks go forward at 02:00 CET: 02:00 never happens.
        (wall(2027, 3, 28, 1), utc(2027, 3, 28, 0), None),
        (wall(2027, 3, 28, 2), utc(2027, 3, 28, 1), LocalTimeIssue.NONEXISTENT),
        (wall(2027, 3, 28, 3), utc(2027, 3, 28, 1), None),  # the same instant as the guess
    ],
)
def test_current_endpoint_uses_warsaw_wall_time(
    local: datetime, expected: datetime, issue: LocalTimeIssue | None
) -> None:
    assert to_utc(local, "current") == (expected, issue)


@pytest.mark.parametrize(
    ("local", "expected"),
    [
        (wall(2026, 7, 1, 14), utc(2026, 7, 1, 13)),  # summer too: the archival clock is fixed
        (wall(2026, 10, 25, 2), utc(2026, 10, 25, 1)),
        (wall(2027, 3, 28, 2), utc(2027, 3, 28, 1)),
    ],
)
def test_archival_endpoint_uses_fixed_utc_plus_one(local: datetime, expected: datetime) -> None:
    assert to_utc(local, "archival") == (expected, None)


def test_real_archival_night_gives_eleven_distinct_hours_with_both_two_clocks() -> None:
    """The evidence behind ADR-004: GIOS's own archival file for the October night"""
    raw_file = (FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8")
    body = json.loads(raw_file)["body"]
    readings = parse_page(body, "archival").readings
    instants = {to_utc(r.measured_at_local, "archival")[0]: r.value for r in readings}
    assert len(instants) == 11
    assert instants[utc(2026, 10, 25, 0)] == 30.9  # the first 02:00 in Warsaw (CEST)
    assert instants[utc(2026, 10, 25, 1)] == 32.7  # the second 02:00 in Warsaw (CET)


def test_aware_input_and_unknown_endpoint_are_refused() -> None:
    with pytest.raises(ValueError, match="naive"):
        to_utc(utc(2026, 11, 15, 14), "current")
    with pytest.raises(ValueError, match="metadata"):
        to_utc(wall(2026, 11, 15, 14), "metadata")
