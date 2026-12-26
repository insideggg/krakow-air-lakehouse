"""Break the models on purpose and check that a test notices each break.

A passing suite proves little if it would also pass on wrong SQL. Each mutant below is
a realistic mistake: the B03 and B07 break-fix drills plus the bugs that came up while
the models were built. For each, the script edits one model, runs the one test that
should catch it, and restores the file, even when the run is interrupted.

    uv run python scripts/mutate_models.py      # ~80 s; exit 1 if any mutant survives
"""

import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).parents[1]
MODELS = REPO / "transform" / "models"
FACT = MODELS / "marts" / "core" / "fct_measurement_hourly.sql"
PM10 = MODELS / "marts" / "air_quality" / "mart_pm10_daily.sql"
TESTS = "tests/test_model.py"
QUALITY = MODELS / "marts" / "quality"


@dataclass(frozen=True)
class Mutant:
    name: str
    path: Path
    old: str
    new: str
    test: str


MUTANTS = [
    Mutant(
        "merge ranks new rows alone (no current winners)",
        FACT,
        "    select * from new_rows\n    union all\n    select * from current_winners\n",
        "    select * from new_rows\n",
        "test_incremental_build_equals_a_full_rebuild_on_the_dst_night",
    ),
    Mutant(
        "incremental without unique_key",
        FACT,
        "        unique_key=['sensor_id', 'measured_at_utc'],\n",
        "",
        "test_incremental_build_equals_a_full_rebuild_on_the_dst_night",
    ),
    Mutant(
        "no lookback: every build scans all of landing",
        FACT,
        "    {% if is_incremental() and since is not none %}",
        "    {% if false %}",
        "test_an_old_fetch_date_waits_for_a_full_refresh",
    ),
    Mutant(
        "as-of join without the validity window",
        PM10,
        "    and st.valid_from <= d.report_date\n    and d.report_date < st.valid_to\n",
        "",
        "test_pm10_daily_joins_the_station_as_of_the_day",
    ),
    Mutant(
        "every snapshot of a day kept (no last-of-day)",
        MODELS / "intermediate" / "int_station_versions.sql",
        "    select * from ranked_within_day where nth_today = 1",
        "    select * from ranked_within_day",
        "test_station_versions_are_scd2_with_the_last_snapshot_of_each_day",
    ),
    Mutant(
        "75 % rule off by one (> instead of >=)",
        PM10,
        "    d.hours_with_value >= {{ var('valid_day_min_hours') }} as is_valid_day,",
        "    d.hours_with_value > {{ var('valid_day_min_hours') }} as is_valid_day,",
        "test_pm10_day_boundaries_and_the_75_percent_rule",
    ),
    Mutant(
        "no inferred members",
        MODELS / "marts" / "core" / "dim_station.sql",
        "from inferred",
        "from inferred\nwhere false\n",
        "test_pm10_daily_joins_the_station_as_of_the_day",
    ),
    Mutant(
        "day bucketed by the end of label",
        PM10,
        "    cast(f.measured_at_utc as date) as report_date,",
        "    cast(f.measured_at_utc + interval '1 hour' as date) as report_date,",
        "test_pm10_day_boundaries_and_the_75_percent_rule",
    ),
    # Phase 4: quality layer
    Mutant(
        "quarantined values published (fact ignores the verdict)",
        FACT,
        "    where quarantine_reason is null\n",
        "    where true\n",
        "tests/test_interval_runs.py::test_impossible_values_are_quarantined_not_published",
    ),
    Mutant(
        "completeness counts rows, not values (a null hours looks complete)",
        QUALITY / "mart_sensor_completeness_daily.sql",
        "        count(value) as hours_with_value\n",
        "        count(*) as hours_with_value\n",
        "tests/test_late_data.py::test_a_late_hour_dips_completeness_then_recovers_without_paging",
    ),
    Mutant(
        "completeness without a spine (a dead sensor-day disappears)",
        QUALITY / "mart_sensor_completeness_daily.sql",
        "from sensor_days as sd\n",
        "from (select sensor_id, report_date from hourly) as sd\n",
        "tests/test_late_data.py::test_a_silent_sensor_day_is_a_zero_not_a_hole",
    ),
]


def _node(test: str) -> str:
    """A bare test name lives in test_models.py; Phase 4 mutants name their file"""
    return test if "::" in test else TESTS + test


def run(mutant: Mutant) -> bool:
    """True when the test fails on the mutant, i.e. the mistake is caught"""
    original = mutant.path.read_text(encoding="utf-8")
    if mutant.old not in original:
        raise SystemExit(f"state mutant, the model changed: {mutant.name}")
    mutant.path.write_text(original.replace(mutant.old, mutant.new), encoding="utf-8")
    try:
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "-p", "no:logging", "-x", _node(mutant.test)],
            cwd=REPO, capture_output=True, text=True, check=False,
        )  # fmt: skip
    finally:
        mutant.path.write_text(original, encoding="utf-8")
    return result.returncode != 0


def main() -> None:
    survivors = 0
    for mutant in MUTANTS:
        caught = run(mutant)
        survivors += not caught
        print(f"{'CAUGHT  ' if caught else 'SURVIVED'} {mutant.name}")
    print(f"{len(MUTANTS) - survivors}/{len(MUTANTS)} caught")
    raise SystemExit(1 if survivors else 0)


if __name__ == "__main__":
    main()
