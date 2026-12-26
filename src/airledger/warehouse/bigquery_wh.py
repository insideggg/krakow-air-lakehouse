"""BigQuery adapter: the hosted pipeline and the hosted app"""

import hashlib
from collections.abc import Sequence
from datetime import date, datetime

from google.api_core.exceptions import Conflict, GoogleAPICallError
from google.cloud import bigquery

from airledger.records import Reading, SensorDayQuality
from airledger.warehouse.base import COMPLETENESS_TABLE, FACT_TABLE, RawRow, TableSpec


def bigquery_schema(spec: TableSpec) -> list[bigquery.SchemaField]:
    return [
        bigquery.SchemaField(c.name, c.bigquery_type, mode="REQUIRED" if c.required else "NULLABLE")
        for c in spec.columns
    ]


MAX_LOAD_ATTEMPTS = 3


def landing_job_id(table: str, bronze_uri: str, attempt: int) -> str:
    """The same object always gets the same job id, so BigQuery itself refuses a second load.

    BigQuery job ids are unique within a project: creating a job with an id that exists
    fails with 409 Conflict. A failed job still holds its id, so a retry after a failure
    uses the next attempt's id, which is also deterministic
    """
    digest = hashlib.sha256(f"{table}|{bronze_uri}".encode()).hexdigest()[:40]
    return f"airledger_landing_{digest}_a{attempt}"


class BigQueryWarehouse:
    def __init__(
        self,
        client: bigquery.Client,
        *,
        raw_dataset: str,
        gold_dataset: str,
        max_bytes_billed: int,
    ) -> None:
        self._client = client
        self._raw = f"{client.project}.{raw_dataset}"
        self._fact = f"{client.project}.{gold_dataset}.{FACT_TABLE}"
        self._completeness = f"{client.project}.{gold_dataset}.{COMPLETENESS_TABLE}"
        self._max_bytes_billed = max_bytes_billed

    def _query_config(self, params: list[bigquery.ScalarQueryParameter]) -> bigquery.QueryJobConfig:
        # cost efficiency: a query that would scan more than the ceiling fails instead of billing
        return bigquery.QueryJobConfig(
            query_parameters=params, maximum_bytes_billed=self._max_bytes_billed
        )

    def _table(self, spec: TableSpec) -> str:
        return f"{self._raw}.{spec.name}"

    def ensure_table(self, spec: TableSpec) -> None:
        table = bigquery.Table(self._table(spec), schema=bigquery_schema(spec))
        # partitioned by arrival date
        # no expiry yet: until then the fact table is rebuild from this table on every run
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="fetch_date"
        )
        self._client.create_table(table, exists_ok=True)

    def loaded_bronze_uris(self, spec: TableSpec, fetch_date: date) -> set[str]:
        table = self._table(spec)
        sql = f"select distinct bronze_uri from `{table}` where fetch_date = @fetch_date"
        params = [bigquery.ScalarQueryParameter("fetch_date", "DATE", fetch_date)]
        rows = self._client.query(sql, job_config=self._query_config(params)).result()
        return {row["bronze_uri"] for row in rows}

    def append_rows(self, spec: TableSpec, bronze_uri: str, rows: Sequence[RawRow]) -> int:
        if not rows:
            return 0
        if any(row.bronze_uri != bronze_uri for row in rows):
            raise ValueError("every row must come from the bronze object being appended")
        table = self._table(spec)
        payload = [row.as_json() for row in rows]
        config = bigquery.LoadJobConfig(
            schema=bigquery_schema(spec),
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        )
        for attempt in range(1, MAX_LOAD_ATTEMPTS + 1):
            job_id = landing_job_id(table, bronze_uri, attempt)
            try:
                # a load job, NOT streaming inserts, load jobs are free and atomic
                job = self._client.load_table_from_json(
                    payload, table, job_config=config, job_id=job_id
                )
            except Conflict:
                existing = self._client.get_job(job_id)
                try:
                    existing.result()  # wait if a concurrent run is loading it right now
                except GoogleAPICallError:
                    continue  # that attempt failed earlier: !we will use the next attempt's id
                return 0
            job.result()  # wait, raises if job failed; the next run retries with the next id
            return int(job.output_rows or 0)
        raise RuntimeError(f"{MAX_LOAD_ATTEMPTS} load attempts for {bronze_uri} all failed!")

    def latest_readings(self, sensor_id: int, since: datetime) -> list[Reading]:
        sql = f"""
            select measured_at_utc, value, last_fetched_at
            from `{self._fact}`
            where sensor_id = @sensor_id and measured_at_utc >= @since
            order by measured_at_utc
        """
        params = [
            bigquery.ScalarQueryParameter("sensor_id", "INT64", sensor_id),
            bigquery.ScalarQueryParameter("since", "TIMESTAMP", since),
        ]
        rows = self._client.query(sql, job_config=self._query_config(params)).result()
        return [Reading(r["measured_at_utc"], r["value"], r["last_fetched_at"]) for r in rows]

    def day_quality(self, day: date) -> list[SensorDayQuality]:
        sql = f"""
            select sensor_code, hours_with_value, hours_quarantined, meets_daily_rule
            from `{self._completeness}`
            where report_date = @day
            order by sensor_code
        """
        params = [bigquery.ScalarQueryParameter("day", "DATE", day)]
        rows = self._client.query(sql, job_config=self._query_config(params)).result()
        return [
            SensorDayQuality(
                r["sensor_code"],
                r["hours_with_value"],
                r["hours_quarantined"],
                r["meets_daily_rule"],
            )
            for r in rows
        ]
