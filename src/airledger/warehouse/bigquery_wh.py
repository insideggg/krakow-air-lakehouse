"""BigQuery adapter: the hosted pipeline and the hosted app"""

from collections.abc import Sequence
from datetime import date, datetime

from google.cloud import bigquery

from airledger.records import LandingRow, Reading
from airledger.warehouse.base import FACT_TABLE, LANDING_TABLE

LANDING_SCHEMA = [
    bigquery.SchemaField("sensor_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("sensor_code", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("measured_at_local", "DATETIME", mode="REQUIRED"),
    bigquery.SchemaField("value", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("source_endpoint", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("fetch_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("bronze_uri", "STRING", mode="REQUIRED"),
]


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
        self._landing = f"{client.project}.{raw_dataset}.{LANDING_TABLE}"
        self._fact = f"{client.project}.{gold_dataset}.{FACT_TABLE}"
        self._max_bytes_billed = max_bytes_billed

    def _query_config(self, params: list[bigquery.ScalarQueryParameter]) -> bigquery.QueryJobConfig:
        # cost efficiency: a query that would scan more than the ceiling fails instead of billing
        return bigquery.QueryJobConfig(
            query_parameters=params, maximum_bytes_billed=self._max_bytes_billed
        )

    def ensure_landing_table(self) -> None:
        table = bigquery.Table(self._landing, schema=LANDING_SCHEMA)
        # partitioned by arrival date
        # no expiry yet: until then the fact table is rebuild from this table on every run
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="fetch_date"
        )
        self._client.create_table(table, exists_ok=True)

    def loaded_bronze_uris(self, fetch_date: date) -> set[str]:
        sql = f"select distinct bronze_uri from `{self._landing}` where fetch_date = @fetch_date"
        params = [bigquery.ScalarQueryParameter("fetch_date", "DATE", fetch_date)]
        rows = self._client.query(sql, job_config=self._query_config(params)).result()
        return {row["bronze_uri"] for row in rows}

    def append_landing(self, rows: Sequence[LandingRow]) -> int:
        if not rows:
            return 0
        # a load job, NOT streaming inserts, load jobs are free and atomic
        job = self._client.load_table_from_json(
            [row.as_json() for row in rows],
            self._landing,
            job_config=bigquery.LoadJobConfig(
                schema=LANDING_SCHEMA,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
            ),
        )
        job.result()  # wait, raises if job failed
        return int(job.output_rows or 0)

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
