"""Warehouse adapters and the one function that choose between them"""

from airledger.config import Settings
from airledger.warehouse.base import LandingSink, QualityRepo, ReadingRepo, Warehouse
from airledger.warehouse.duckdb_wh import DuckDBWarehouse

__all__ = ["LandingSink", "QualityRepo", "ReadingRepo", "Warehouse", "build_warehouse"]


def build_warehouse(settings: Settings) -> Warehouse:
    """Composition root -> the only place that knows which engine is in use"""
    if settings.warehouse == "bigquery":
        from google.cloud import bigquery

        from airledger.warehouse.bigquery_wh import BigQueryWarehouse

        client = bigquery.Client(project=settings.gcp_project, location=settings.bq_location)
        return BigQueryWarehouse(
            client,
            raw_dataset=settings.raw_dataset,
            gold_dataset=settings.gold_dataset,
            max_bytes_billed=settings.max_bytes_billed,
        )
    return DuckDBWarehouse(
        settings.duckdb_path,
        raw_schema=settings.raw_dataset,
        gold_schema=settings.gold_dataset,
    )
