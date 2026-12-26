"""Business rules, table definitions and job arguments."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date

SERVICES = ("standard", "express")
EVENT_TYPES = ("picked_up", "at_depot", "out_for_delivery", "delivered", "delivery_failed")

# Dates further back than this, or after the arrival date, are rejected.
MAX_AGE_DAYS = 30
# How far back the jobs look for earlier versions of a corrected row.
HISTORY_DAYS = 60
# The run stops before publishing when more than this share of a file set is unusable.
MAX_REJECTED_SHARE = 0.10


@dataclass(frozen=True)
class Table:
    """A catalog table. ``columns`` excludes the partition column."""

    zone: str
    name: str
    columns: dict[str, str]
    partition: str | None

    @property
    def prefix(self) -> str:
        return f"{self.zone}/{self.name}"


@dataclass(frozen=True, eq=False)
class Source:
    """A raw dataset and the processed table it feeds."""

    name: str
    key: str
    time_column: str
    fields: dict[str, str]
    partition: str

    @property
    def table(self) -> Table:
        columns = {**self.fields, "ingest_date": "date"}
        return Table("processed", self.name, columns, self.partition)


SHIPMENTS = Source(
    name="shipments",
    key="shipment_id",
    time_column="created_at",
    fields={
        "shipment_id": "string",
        "created_at": "timestamp",
        "service": "string",
        "origin_depot": "string",
        "destination_depot": "string",
        "route_id": "string",
        "promised_date": "date",
        "weight_kg": "decimal(8,2)",
        "version": "int",
    },
    partition="ship_date",
)
SCANS = Source(
    name="scans",
    key="scan_id",
    time_column="event_time",
    fields={
        "scan_id": "string",
        "shipment_id": "string",
        "depot_id": "string",
        "event_type": "string",
        "event_time": "timestamp",
        "version": "int",
    },
    partition="event_date",
)

DEPOT_COLUMNS = {"depot_id": "string", "name": "string", "region": "string"}
DIM_DEPOT = Table("curated", "dim_depot", DEPOT_COLUMNS, None)
FACT_DELIVERY = Table(
    "curated",
    "fact_delivery",
    {
        "shipment_id": "string",
        "created_at": "timestamp",
        "service": "string",
        "origin_depot": "string",
        "destination_depot": "string",
        "route_id": "string",
        "promised_date": "date",
        "weight_kg": "decimal(8,2)",
        "status": "string",
        "picked_up_at": "timestamp",
        "delivered_at": "timestamp",
        "failed_attempts": "int",
        "on_time": "boolean",
    },
    "ship_date",
)
DEPOT_DAILY = Table(
    "curated",
    "depot_daily",
    {
        "destination_depot": "string",
        "route_id": "string",
        "shipments": "bigint",
        "delivered": "bigint",
        "delivered_on_time": "bigint",
        "failed_attempts": "bigint",
    },
    "ship_date",
)
REJECTED = Table(
    "quarantine",
    "rejected_rows",
    {"source": "string", "file": "string", "reasons": "string", "content": "string"},
    "ingest_date",
)


@dataclass(frozen=True)
class JobArgs:
    bucket: str
    database: str
    ingest_date: date
    run_id: str


def parse_job_args(argv: list[str]) -> JobArgs:
    """Read the job's own arguments and ignore those that Glue adds."""
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--ingest_date", required=True, type=date.fromisoformat)
    parser.add_argument("--run_id", required=True)
    args, _ = parser.parse_known_args(argv)
    if not args.run_id.replace("-", "").replace("_", "").isalnum():
        parser.error("--run_id may contain only letters, digits, - and _")
    return JobArgs(**vars(args))
