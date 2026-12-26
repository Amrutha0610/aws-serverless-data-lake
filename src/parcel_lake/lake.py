"""Spark reads and writes shared by the two jobs."""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import Iterable
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from parcel_lake.catalog import Catalog
from parcel_lake.config import Table

log = logging.getLogger(__name__)


def get_spark() -> SparkSession:
    """The session that Glue provides, or a local one when AWS_ENDPOINT_URL names a simulator."""
    builder = SparkSession.builder.appName("parcel-lake")
    endpoint = os.getenv("AWS_ENDPOINT_URL")
    if endpoint:
        settings = {
            "spark.driver.memory": os.getenv("SPARK_DRIVER_MEMORY", "1g"),
            "spark.jars.packages": "org.apache.hadoop:hadoop-aws:3.4.2",
            "spark.ui.enabled": "false",
            "spark.sql.shuffle.partitions": "4",
            "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.endpoint": endpoint,
            "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        }
        builder = builder.master("local[4]").config(map=settings)
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def new_attempt(run_id: str) -> str:
    """A folder name for this attempt. A retry must not overwrite files that are already live."""
    return f"{run_id}-{uuid.uuid4().hex[:8]}"


def read_partitions(
    spark: SparkSession,
    catalog: Catalog,
    table: Table,
    dates: Iterable[date] | None = None,
    since: date | None = None,
) -> DataFrame:
    """Read the current files of some partitions, found through the catalog.

    The partition column is not in the files, and is left out here.
    """
    current = catalog.partitions(table)
    if dates is not None:
        wanted = set(dates)
        current = {day: location for day, location in current.items() if day in wanted}
    if since is not None:
        current = {day: location for day, location in current.items() if day >= since}
    schema = ", ".join(f"{name} {kind}" for name, kind in table.columns.items())
    if not current:
        return spark.createDataFrame([], schema)
    return spark.read.schema(schema).parquet(*current.values())


def write_and_publish(
    catalog: Catalog, table: Table, rows: DataFrame, attempt: str, rebuilt: set[date]
) -> None:
    """Write one file per partition to a new folder, then switch the catalog to it."""
    catalog.ensure_table(table)
    if rebuilt:
        (
            rows.where(F.col(table.partition).isin(sorted(rebuilt)))
            .select(*table.columns, table.partition)
            .repartition(table.partition)
            .write.partitionBy(table.partition)
            .parquet(catalog.run_folder(table, attempt))
        )
    catalog.publish(table, attempt, rebuilt)
