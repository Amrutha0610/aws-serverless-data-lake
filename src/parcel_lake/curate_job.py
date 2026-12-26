"""Glue job 2: processed tables -> curated tables, for the ship dates named in the manifest."""

from __future__ import annotations

import logging
import sys

from pyspark.sql import SparkSession

from parcel_lake import transforms as t
from parcel_lake.catalog import Catalog
from parcel_lake.config import (
    DEPOT_COLUMNS,
    DEPOT_DAILY,
    DIM_DEPOT,
    FACT_DELIVERY,
    REJECTED,
    SCANS,
    SHIPMENTS,
    JobArgs,
    parse_job_args,
)
from parcel_lake.lake import get_spark, new_attempt, read_partitions, write_and_publish

log = logging.getLogger(__name__)


def run(spark: SparkSession, args: JobArgs) -> None:
    catalog = Catalog(args.bucket, args.database)
    attempt = new_attempt(args.run_id)

    depot_schema = ", ".join(f"{name} {kind}" for name, kind in DEPOT_COLUMNS.items())
    depots = (
        spark.read.schema(depot_schema)
        .option("header", "true")
        .csv(f"s3://{args.bucket}/raw/depots/depots.csv")
    )
    folder = catalog.run_folder(DIM_DEPOT, attempt)
    depots.coalesce(1).write.parquet(folder)
    catalog.ensure_table(DIM_DEPOT, f"{folder}/")

    ship_dates = catalog.read_manifest(args.ingest_date)
    if not ship_dates:
        raise ValueError(f"No manifest for {args.ingest_date}: run the process job first")
    shipments = read_partitions(spark, catalog, SHIPMENTS.table, dates=ship_dates)
    scans = read_partitions(spark, catalog, SCANS.table, since=min(ship_dates))
    facts = t.deliveries(shipments, scans).cache()
    try:
        write_and_publish(catalog, FACT_DELIVERY, facts, attempt, ship_dates)
        write_and_publish(catalog, DEPOT_DAILY, t.depot_daily(facts), attempt, ship_dates)
    finally:
        facts.unpersist()

    tables = (SHIPMENTS.table, SCANS.table, REJECTED, FACT_DELIVERY, DEPOT_DAILY, DIM_DEPOT)
    log.info("Removed %d files of old versions", catalog.remove_old_versions(tables))


def main(argv: list[str]) -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    run(get_spark(), parse_job_args(argv))


if __name__ == "__main__":
    main(sys.argv[1:])
