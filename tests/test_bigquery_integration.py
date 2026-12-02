"""The same guarantees, against real BigQuery. Runs only in CI's `bigquery` job.

Fakes prove we build the right requests. Only BigQuery proves BigQuery accepts them,
answers 409 to a repeated job id, and computes the fact table the way DuckDB does.
ADR-001 named dialect drift as the main risk of two engines: this test is its guard.

It writes to throwaway datasets (air_raw_ci, air_gold_ci, 1-day table expiry) with a
sensor id unique to the CI run, so runs on the same day never read each other's rows.
"""

import json
import os
import subprocess
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from airledger.envelope import Envelope
from airledger.landing import parse_envelope
from tests.conftest import DBT, FIXTURES

pytestmark = [
    pytest.mark.bigquery,
    pytest.mark.skipif(os.environ.get("AIRLEDGER_BQ_IT") != "1", reason="set AIRLEDGER_BQ_IT=1"),
]

REPO = Path(__file__).parents[1]
# escape the possible collision after "Re-run jobs" in GitHub
_RUN_ID = os.environ.get("GITHUB_RUN_ID")
RUN = (
    f"{_RUN_ID}-{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"
    if _RUN_ID
    else f"local-{uuid.uuid4().hex[:8]}"
)
SENSOR = 9_000_000 + uuid.uuid4().int % 1_000_000  # no real GIOS sensor id is this large


def envelope(endpoint: str, body: str, fetched_at: datetime) -> Envelope:
    return Envelope(
        run_id=f"ci-{RUN}",
        source_endpoint=endpoint,
        sensor_id=SENSOR,
        url="/ci",
        page=0,
        fetched_at=fetched_at,
        status=200,
        body=body,
    )


def test_loads_once_and_builds_the_same_fact_as_duckdb() -> None:
    from google.cloud import bigquery

    from airledger.warehouse.bigquery_wh import BigQueryWarehouse

    project = os.environ["AIRLEDGER_GCP_PROJECT"]
    raw, gold = os.environ["AIRLEDGER_RAW_DATASET"], os.environ["AIRLEDGER_GOLD_DATASET"]
    client = bigquery.Client(project=project, location="europe-central2")
    wh = BigQueryWarehouse(client, raw_dataset=raw, gold_dataset=gold, max_bytes_billed=10**9)
    wh.ensure_landing_table()

    archival = json.loads((FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8"))["body"]  # fmt: skip
    guess = {
        "Lista danych pomiarowych": [
            {"Kod stanowiska": "ci", "Data": "2026-10-25 02:00:00", "Wartość": 99.0}
        ]
    }
    after_recheck = datetime(2026, 10, 26, 5, tzinfo=UTC)  # the guess is the newest fetch
    objects = [
        (f"gs://ci/{RUN}/archival", envelope("archival", archival, after_recheck.replace(hour=3))),
        (f"gs://ci/{RUN}/current", envelope("current", json.dumps(guess), after_recheck)),
    ]
    for uri, env in objects:
        rows = parse_envelope(env, bronze_uri=uri, fetch_date=date(2026, 10, 26))
        assert wh.append_landing(uri, rows) == len(rows)
        assert wh.append_landing(uri, rows) == 0  # BigQuery itself answered 409 Conflict

    transform = REPO / "transform"
    subprocess.run(
        [DBT, "--warn-error", "build", "--project-dir", str(transform),
         "--profiles-dir", str(transform), "--target", "prod"],
        check=True, cwd=REPO, env={**os.environ, "AIRLEDGER_DBT_TARGET": "prod"}
    )  # fmt: skip

    sql = f"""
        select measured_at_utc, value, source_endpoint, local_time_issue
        from `{project}.{gold}.fct_measurement_hourly`
        where sensor_id = @sensor
            and measured_at_utc in ('2026-10-25 00:00:00+00', '2026-10-25 01:00:00+00')
        order by measured_at_utc
    """
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("sensor", "INT64", SENSOR)],
        maximum_bytes_billed=10**9,
    )
    night = [tuple(r.values()) for r in client.query(sql, job_config=config).result()]
    assert [(r[1], r[2], r[3]) for r in night] == [
        (30.9, "archival", None),
        (32.7, "archival", None),
    ]  # the same answer test_end_to_end_dst_late_fill_and_correction gets on DuckDB
