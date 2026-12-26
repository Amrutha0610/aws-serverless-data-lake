"""The data logic, as plain DataFrame functions that know nothing about AWS."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812

from parcel_lake.config import EVENT_TYPES, MAX_AGE_DAYS, SERVICES, SHIPMENTS, Source

CORRUPT = "_corrupt"
REASONS = "_reasons"
RAW = "_raw"


def raw_schema(source: Source) -> str:
    """Everything is read as text, so that a bad value can be reported instead of lost."""
    return ", ".join(f"{name} string" for name in (*source.fields, CORRUPT))


def validate(raw: DataFrame, source: Source, ingest_date: date, depots: Iterable[str]) -> DataFrame:
    """Return typed columns, plus the original row and the reasons it is unusable, if any."""
    given = {name: F.nullif(F.trim(F.col(name)), F.lit("")) for name in source.fields}
    checks: list[Column] = []
    typed = {}
    for name, kind in source.fields.items():
        typed[name] = given[name] if kind == "string" else given[name].try_cast(kind)
        checks.append(F.when(given[name].isNull(), F.lit(f"missing_{name}")))
        if kind != "string":
            bad = given[name].isNotNull() & typed[name].isNull()
            checks.append(F.when(bad, F.lit(f"invalid_{name}")))

    depots = list(depots)
    if source is SHIPMENTS:
        checks += [
            _unless(typed["service"].isin(*SERVICES), "unknown_service"),
            _unless(typed["origin_depot"].isin(depots), "unknown_origin_depot"),
            _unless(typed["destination_depot"].isin(depots), "unknown_destination_depot"),
            _unless(typed["weight_kg"] > 0, "weight_not_positive"),
        ]
    else:
        checks += [
            _unless(typed["event_type"].isin(*EVENT_TYPES), "unknown_event_type"),
            _unless(typed["depot_id"].isin(depots), "unknown_depot"),
        ]
    age = F.datediff(F.lit(ingest_date), F.to_date(typed[source.time_column]))
    checks += [
        _unless(age <= MAX_AGE_DAYS, f"{source.time_column}_too_old"),
        _unless(age >= 0, f"{source.time_column}_in_future"),
    ]

    corrupt = F.col(CORRUPT).isNotNull()
    return raw.select(
        *[column.alias(name) for name, column in typed.items()],
        F.to_json(F.struct(*source.fields, CORRUPT)).alias(RAW),
        F.col("_file"),
        F.when(corrupt, F.array(F.lit("malformed_row")))
        .otherwise(F.array_compact(F.array(*checks)))
        .alias(REASONS),
    ).withColumn("ingest_date", F.lit(ingest_date))


def _unless(condition: Column, reason: str) -> Column:
    """The reason when the condition is false. NULL values are reported by other checks."""
    return F.when(~condition, F.lit(reason))


def accepted(validated: DataFrame, source: Source) -> DataFrame:
    return validated.where(F.size(REASONS) == 0).select(*source.table.columns)


def rejected(validated: DataFrame, source: Source) -> DataFrame:
    return validated.where(F.size(REASONS) > 0).select(
        F.lit(source.name).alias("source"),
        F.col("_file").alias("file"),
        F.concat_ws(",", REASONS).alias("reasons"),
        F.col(RAW).alias("content"),
        "ingest_date",
    )


def latest(rows: DataFrame, source: Source) -> DataFrame:
    """One row per key: the highest version, and for equal versions the first that arrived.

    The last sort key only makes the choice repeatable when one delivery contradicts itself.
    """
    order = [F.desc("version"), F.asc("ingest_date"), F.asc(F.to_json(F.struct(*source.fields)))]
    ranked = rows.withColumn(
        "_rank", F.row_number().over(Window.partitionBy(source.key).orderBy(order))
    )
    return ranked.where("_rank = 1").drop("_rank")


def with_partition(rows: DataFrame, source: Source) -> DataFrame:
    return rows.withColumn(source.partition, F.to_date(source.time_column))


def touched_dates(rows: DataFrame, new: DataFrame, source: Source) -> set[date]:
    """Dates holding any version of the newly delivered keys, including dates a row moves from."""
    dates = (
        with_partition(rows, source)
        .join(new.select(source.key).distinct(), source.key, "left_semi")
        .select(source.partition)
        .distinct()
    )
    return {row[0] for row in dates.collect()}


def deliveries(shipments: DataFrame, scans: DataFrame) -> DataFrame:
    """One row per shipment with its delivery outcome.

    A parcel is on time when the first successful delivery is on or before the promised date.
    Scans from before the shipment was created are ignored.
    """
    scan = scans.select("shipment_id", "event_type", "event_time")
    joined = shipments.join(scan, "shipment_id", "left").withColumn(
        "event_time", F.when(F.col("event_time") >= F.col("created_at"), F.col("event_time"))
    )

    def first(event: str) -> Column:
        return F.min(F.when(F.col("event_type") == event, F.col("event_time")))

    keep = [c for c in SHIPMENTS.fields if c not in ("shipment_id", "version")]
    failed = (F.col("event_type") == "delivery_failed") & F.col("event_time").isNotNull()
    outcome = joined.groupBy("shipment_id", *keep).agg(
        first("picked_up").alias("picked_up_at"),
        first("delivered").alias("delivered_at"),
        F.count(F.when(failed, 1)).cast("int").alias("failed_attempts"),
    )
    return outcome.select(
        "shipment_id",
        *keep,
        F.when(F.col("delivered_at").isNotNull(), "delivered")
        .when(F.col("picked_up_at").isNotNull(), "in_transit")
        .otherwise("created")
        .alias("status"),
        "picked_up_at",
        "delivered_at",
        "failed_attempts",
        (F.to_date("delivered_at") <= F.col("promised_date")).alias("on_time"),
        F.to_date("created_at").alias("ship_date"),
    )


def depot_daily(facts: DataFrame) -> DataFrame:
    return facts.groupBy("ship_date", "destination_depot", "route_id").agg(
        F.count("*").alias("shipments"),
        F.count("delivered_at").alias("delivered"),
        F.count_if("on_time").alias("delivered_on_time"),
        F.sum("failed_attempts").alias("failed_attempts"),
    )
