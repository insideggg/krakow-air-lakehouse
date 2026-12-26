"""The same guarantees, against real BigQuery. Runs only in CI's `bigquery` job.

Fakes prove we build the right requests. Only BigQuery proves BigQuery accepts them,
answers 409 to a repeated job id, and computes the fact table the way DuckDB does.
ADR-001 named dialect drift as the main risk of two engines: this test is its guard.

---

Phase 3: dbt runs twice. The first build creates every model; the second is incremental,
so BigQuery's MERGE, the watermark query and the union with current winners all run for
real. The answer must not change between the two.

It writes to throwaway datasets (air_raw_ci, air_gold_ci, 1-day table expiry) with a
sensor id and a sensor code unique to this run, so runs on the same day, and re-runs of
one workflow, never see each other's rows or collide on a job id.
e.g. MpKrakCi<tag>-PM10-1g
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
from airledger.warehouse.base import LANDING, RAW_TABLES
from tests.conftest import DBT, FIXTURES, STRICT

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
TAG = uuid.uuid4().hex[:8]
SENSOR = 9_000_000 + uuid.uuid4().int % 1_000_000  # no real GIOS sensor id is this large
CODE = f"MpKrakCi{TAG}-PM10-1g"  # unique station and sensor code for this run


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


def dbt_build(*extra: str) -> None:
    transform = REPO / "transform"
    subprocess.run(
        [DBT, *STRICT, "build", "--project-dir", str(transform),
         "--profiles-dir", str(transform), "--target", "prod", *extra],
        check=True, cwd=REPO, env={**os.environ, "AIRLEDGER_DBT_TARGET": "prod"},
    )  # fmt: skip


def test_loads_once_and_builds_the_same_fact_as_duckdb() -> None:
    from google.cloud import bigquery

    from airledger.warehouse.bigquery_wh import BigQueryWarehouse

    project = os.environ["AIRLEDGER_GCP_PROJECT"]
    raw, gold = os.environ["AIRLEDGER_RAW_DATASET"], os.environ["AIRLEDGER_GOLD_DATASET"]
    client = bigquery.Client(project=project, location="europe-central2")
    wh = BigQueryWarehouse(client, raw_dataset=raw, gold_dataset=gold, max_bytes_billed=10**9)
    for spec in RAW_TABLES:
        wh.ensure_table(spec)

    archival = json.loads((FIXTURES / "archival_dst_2026_10_25.json").read_text(encoding="utf-8"))["body"]  # fmt: skip
    archival = archival.replace("MpKrakAlKras-PM10-1g", CODE)

    def guess(value: float) -> str:
        row = {"Kod stanowiska": CODE, "Data": "2026-10-25 02:00:00", "Wartość": value}
        return json.dumps({"Lista danych pomiarowych": [row]})

    first = [
        (f"gs://ci/{RUN}/archival",
         envelope("archival", archival, datetime(2026, 10, 26, 2, 10, tzinfo=UTC))),
        (f"gs://ci/{RUN}/current-1",
         envelope("current", guess(99.0), datetime(2026, 10, 26, 5, 35, tzinfo=UTC))),
    ]  # fmt: skip
    for uri, env in first:
        rows = parse_envelope(env, bronze_uri=uri, fetch_date=env.fetched_at.date())
        assert wh.append_rows(LANDING, uri, rows) == len(rows)
        assert wh.append_rows(LANDING, uri, rows) == 0  # BigQuery itself answered 409 Conflict

    # Full refresh first: the CI datasets keep tables for a day, so a fact build by an older
    # commit may be there, with older columns. Then the second build is real MERGE
    dbt_build("--full-refresh")

    # The guess again, a day later: the second build is incremental and must MERGE it
    # against the current winner, not let it replace the certain value.
    later = envelope("current", guess(99.5), datetime(2026, 10, 27, 5, 35, tzinfo=UTC))
    uri = f"gs://ci/{RUN}/current-2"
    wh.append_rows(
        LANDING, uri, parse_envelope(later, bronze_uri=uri, fetch_date=date(2026, 10, 27))
    )
    dbt_build("--vars", "{fact_lookback_days: 0}")

    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("sensor", "INT64", SENSOR)],
        maximum_bytes_billed=10**9,
    )
    sql = f"""
        select measured_at_utc, value, source_endpoint, local_time_issue
        from `{project}.{gold}.fct_measurement_hourly`
        where sensor_id = @sensor
            and measured_at_utc in ('2026-10-25 00:00:00+00', '2026-10-25 01:00:00+00')
        order by measured_at_utc
    """
    night = [tuple(r.values()) for r in client.query(sql, job_config=config).result()]
    assert [(r[1], r[2], r[3]) for r in night] == [
        (30.9, "archival", None),
        (32.7, "archival", None),
    ]  # the answer the DuckDB tests get, after a real BigQuery MERGE

    station_sql = f"""
        select s.station_code, st.is_inferred, st.station_name
        from `{project}.{gold}.dim_sensor` as s
        join `{project}.{gold}.dim_station` as st on st.station_code = s.station_code
        where s.sensor_id = @sensor
    """
    stations = [tuple(r.values()) for r in client.query(station_sql, job_config=config).result()]
    assert stations == [(f"MpKrakCi{TAG}", True, "Unknown station (not in GIOS metadata)")]

    hours_sql = f"""
        select count(value) from `{project}.{gold}.fct_measurement_hourly`
        where sensor_id = @sensor and date(measured_at_utc) = '2026-10-25'
    """
    hours = next(iter(client.query(hours_sql, job_config=config).result()))[0]
    mine = [q for q in wh.day_quality(date(2026, 10, 25)) if q.sensor_code == CODE]
    assert [(q.hours_with_value, q.hours_quarantined) for q in mine] == [(hours, 0)]
