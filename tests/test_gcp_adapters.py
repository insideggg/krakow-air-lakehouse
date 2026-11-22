"""The GCP adapters against in-memory fakes.

These tests prove the adapters build valid requests and translate results into
the project's own types. They do not prove Google accepts them: only a run
against the real services does that (see the verification ladder in the guide).
"""

from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from google.cloud import bigquery

from airledger.bronze import GcsBronzeStore
from airledger.records import LandingRow
from airledger.warehouse.bigquery_wh import LANDING_SCHEMA, BigQueryWarehouse


class FakeBlob:
    def __init__(self, bucket: "FakeBucket", name: str) -> None:
        self._bucket, self.name = bucket, name

    def upload_from_string(
        self, data: bytes, *, content_type: str, if_generation_match: int
    ) -> None:
        assert if_generation_match == 0, "bronze writes must be create-only"
        if self.name in self._bucket.objects:
            raise FileExistsError(self.name)  # the real client raises PreconditionFailed (412)
        self._bucket.objects[self.name] = data

    def download_as_bytes(self) -> bytes:
        return self._bucket.objects[self.name]


class FakeBucket:
    name = "air-bronze"

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self, name)

    def list_blobs(self, prefix: str) -> list[FakeBlob]:
        return [FakeBlob(self, n) for n in self.objects if n.startswith(prefix)]


def test_gcs_store_round_trip_and_prefix_handling() -> None:
    store = GcsBronzeStore(FakeBucket(), prefix="bronze")  # type: ignore[arg-type]
    key = "gios/current/fetch_date=2026-11-16/run-a.ndjson.gz"
    uri = store.write(key, ["one", "two"])
    assert uri == f"gs://air-bronze/bronze/{key}"
    assert store.list_keys("gios/current/fetch_date=2026-11-16/") == [key]
    assert list(store.read(key)) == ["one", "two"]
    with pytest.raises(FileExistsError):
        store.write(key, ["again"])


class FakeJob:
    def __init__(self, rows: list[dict[str, Any]] | None = None, output_rows: int = 0) -> None:
        self._rows, self.output_rows = rows or [], output_rows

    def result(self) -> list[dict[str, Any]]:
        return self._rows


class FakeBigQuery:
    project = "demo-project"

    def __init__(self) -> None:
        self.calls: list[SimpleNamespace] = []
        self.query_rows: list[dict[str, Any]] = []

    def create_table(self, table: bigquery.Table, exists_ok: bool) -> None:
        self.calls.append(SimpleNamespace(kind="create_table", table=table, exists_ok=exists_ok))

    def query(self, sql: str, job_config: bigquery.QueryJobConfig) -> FakeJob:
        self.calls.append(SimpleNamespace(kind="query", sql=sql, config=job_config))
        return FakeJob(self.query_rows)

    def load_table_from_json(
        self, rows: list[dict[str, Any]], destination: str, job_config: bigquery.LoadJobConfig
    ) -> FakeJob:
        self.calls.append(
            SimpleNamespace(kind="load", rows=rows, destination=destination, config=job_config)
        )
        return FakeJob(output_rows=len(rows))


@pytest.fixture
def fake_bq() -> FakeBigQuery:
    return FakeBigQuery()


@pytest.fixture
def bq(fake_bq: FakeBigQuery) -> BigQueryWarehouse:
    return BigQueryWarehouse(
        fake_bq,  # type: ignore[arg-type]
        raw_dataset="air_raw",
        gold_dataset="air_gold",
        max_bytes_billed=1_000_000_000,
    )


ROW = LandingRow(
    sensor_id=401,
    sensor_code="MpKrakAlKras-PM10-1g",
    measured_at_local=datetime(2026, 11, 16, 10, 0),  # noqa: DTZ001 - naive by contract
    value=None,
    source_endpoint="current",
    fetched_at=datetime(2026, 11, 16, 10, 5, tzinfo=UTC),
    fetch_date=date(2026, 11, 16),
    run_id="run-a",
    bronze_uri="gs://air-bronze/x",
)


def test_landing_table_is_partitioned_by_fetch_date(
    bq: BigQueryWarehouse, fake_bq: FakeBigQuery
) -> None:
    bq.ensure_landing_table()
    call = fake_bq.calls[0]
    assert call.exists_ok is True
    assert call.table.time_partitioning.field == "fetch_date"
    assert call.table.time_partitioning.expiration_ms is None  # no deletes before Phase 3
    assert str(call.table.reference) == "demo-project.air_raw.gios_measurements_landed"


def test_append_uses_an_append_only_load_job(bq: BigQueryWarehouse, fake_bq: FakeBigQuery) -> None:
    assert bq.append_landing([ROW]) == 1
    call = fake_bq.calls[0]
    assert call.kind == "load"
    assert call.config.write_disposition == "WRITE_APPEND"
    assert call.config.create_disposition == "CREATE_NEVER"
    assert set(call.rows[0]) == {field.name for field in LANDING_SCHEMA}
    assert call.rows[0]["measured_at_local"] == "2026-11-16 10:00:00"
    assert call.rows[0]["fetched_at"] == "2026-11-16T10:05:00+00:00"
    assert call.rows[0]["value"] is None


def test_empty_append_makes_no_job(bq: BigQueryWarehouse, fake_bq: FakeBigQuery) -> None:
    assert bq.append_landing([]) == 0
    assert fake_bq.calls == []


def test_every_query_carries_a_byte_ceiling_and_parameters(
    bq: BigQueryWarehouse, fake_bq: FakeBigQuery
) -> None:
    fake_bq.query_rows = [{"bronze_uri": "gs://air-bronze/x"}]
    assert bq.loaded_bronze_uris(date(2026, 11, 16)) == {"gs://air-bronze/x"}
    fake_bq.query_rows = []
    assert bq.latest_readings(401, datetime(2026, 11, 13, tzinfo=UTC)) == []
    for call in fake_bq.calls:
        assert call.config.maximum_bytes_billed == 1_000_000_000
        assert call.config.query_parameters  # values travel as parameters, never as SQL text
