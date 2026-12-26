"""Glue job 1: raw files of one arrival date -> validated, deduplicated processed tables."""

from __future__ import annotations

import logging
import sys
from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from parcel_lake import transforms as t
from parcel_lake.catalog import Catalog
from parcel_lake.config import (
    DEPOT_COLUMNS,
    HISTORY_DAYS,
    MAX_REJECTED_SHARE,
    REJECTED,
    SCANS,
    SHIPMENTS,
    JobArgs,
    Source,
    parse_job_args,
)
from parcel_lake.lake import get_spark, new_attempt, read_partitions, write_and_publish

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    """Too many unusable rows. Nothing was published except the rejected rows."""


def read_raw(spark: SparkSession, args: JobArgs, source: Source) -> DataFrame:
    folder = f"s3://{args.bucket}/raw/{source.name}/ingest_date={args.ingest_date}/"
    reader = spark.read.schema(t.raw_schema(source)).option("columnNameOfCorruptRecord", t.CORRUPT)
    if source is SHIPMENTS:
        # Fail on a renamed or reordered header rather than put values in the wrong column.
        rows = reader.option("header", "true").option("enforceSchema", "false").csv(folder)
    else:
        rows = reader.json(folder)
    return rows.withColumn("_file", F.element_at(F.split(F.input_file_name(), "/"), -1))


def run(spark: SparkSession, args: JobArgs) -> None:
    catalog = Catalog(args.bucket, args.database)
    attempt = new_attempt(args.run_id)
    depot_file = f"s3://{args.bucket}/raw/depots/depots.csv"
    depot_schema = ", ".join(f"{name} {kind}" for name, kind in DEPOT_COLUMNS.items())
    depots = [
        row.depot_id
        for row in spark.read.schema(depot_schema)
        .option("header", "true")
        .csv(depot_file)
        .collect()
    ]
    if not depots:
        raise ValueError("The depot list is empty")

    validated = {
        source: t.validate(read_raw(spark, args, source), source, args.ingest_date, depots).cache()
        for source in (SHIPMENTS, SCANS)
    }
    try:
        check_quality(catalog, args, attempt, validated)
        publish(spark, catalog, args, attempt, validated)
    finally:
        for frame in validated.values():
            frame.unpersist()


def check_quality(
    catalog: Catalog, args: JobArgs, attempt: str, validated: dict[Source, DataFrame]
) -> None:
    """Quarantine unusable rows, then stop the run if there are too many of them."""
    bad = [t.rejected(frame, source) for source, frame in validated.items()]
    write_and_publish(catalog, REJECTED, bad[0].unionByName(bad[1]), attempt, {args.ingest_date})
    for source, frame in validated.items():
        total, unusable = frame.agg(F.count("*"), F.count_if(F.size(t.REASONS) > 0)).first()
        log.info("%s: %d rows, %d rejected", source.name, total, unusable)
        if total == 0:
            raise DataQualityError(f"{source.name}: the files for {args.ingest_date} are empty")
        if unusable / total > MAX_REJECTED_SHARE:
            raise DataQualityError(
                f"{source.name}: {unusable} of {total} rows were rejected, "
                f"more than {MAX_REJECTED_SHARE:.0%}. See the rejected_rows table."
            )


def publish(
    spark: SparkSession,
    catalog: Catalog,
    args: JobArgs,
    attempt: str,
    validated: dict[Source, DataFrame],
) -> None:
    since = args.ingest_date - timedelta(days=HISTORY_DAYS)
    new, every = {}, {}
    for source, frame in validated.items():
        new[source] = t.accepted(frame, source)
        known = read_partitions(spark, catalog, source.table, since=since)
        every[source] = known.unionByName(new[source])

    # Shipments whose outcome may change: resent themselves, or named by any version of a new scan.
    scanned = every[SCANS].join(new[SCANS].select("scan_id").distinct(), "scan_id", "left_semi")
    changed = scanned.select("shipment_id").union(new[SHIPMENTS].select("shipment_id"))
    ship_dates = t.touched_dates(every[SHIPMENTS], changed, SHIPMENTS)
    catalog.add_to_manifest(args.ingest_date, ship_dates)

    for source in (SHIPMENTS, SCANS):
        rebuilt = t.touched_dates(every[source], new[source], source)
        rows = t.with_partition(t.latest(every[source], source), source)
        write_and_publish(catalog, source.table, rows, attempt, rebuilt)


def main(argv: list[str]) -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    run(get_spark(), parse_job_args(argv))


if __name__ == "__main__":
    main(sys.argv[1:])
