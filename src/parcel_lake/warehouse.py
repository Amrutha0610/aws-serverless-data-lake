"""Load curated tables into Redshift Serverless. Runs as a Lambda function.

All ship dates named in the manifest are replaced in one transaction. MERGE would not be enough:
when a correction moves a shipment to another date or removes a date, the old rows must go.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from datetime import date
from importlib import resources

import boto3

from parcel_lake.catalog import Catalog
from parcel_lake.config import DEPOT_COLUMNS, DIM_DEPOT, FACT_DELIVERY

log = logging.getLogger()
log.setLevel(logging.INFO)


def schema_statements() -> list[str]:
    text = resources.files("parcel_lake").joinpath("redshift_schema.sql").read_text()
    lines = [line for line in text.splitlines() if not line.startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def write_copy_manifest(catalog: Catalog, name: str, folders: list[str]) -> str | None:
    """List the exact files to load, so that one COPY covers many partitions."""
    root = f"s3://{catalog.bucket}/"
    entries = []
    for folder in folders:
        pages = catalog.s3.get_paginator("list_objects_v2").paginate(
            Bucket=catalog.bucket, Prefix=folder.removeprefix(root)
        )
        entries += [
            {"url": root + o["Key"], "mandatory": True, "meta": {"content_length": o["Size"]}}
            for page in pages
            for o in page.get("Contents", [])
            if o["Key"].endswith(".parquet")
        ]
    if not entries:
        return None
    key = f"manifests/redshift/{name}.json"
    catalog.s3.put_object(
        Bucket=catalog.bucket, Key=key, Body=json.dumps({"entries": entries}).encode()
    )
    return root + key


def load_statements(catalog: Catalog, ingest_date: date, run_id: str, iam_role: str) -> list[str]:
    """The SQL for one load. Every value in it comes from the catalog, not from user input."""
    dates = catalog.read_manifest(ingest_date)
    if not dates:
        raise ValueError(f"No manifest for {ingest_date}: run the process job first")
    current = catalog.partitions(FACT_DELIVERY)
    facts = write_copy_manifest(
        catalog, f"{run_id}-facts", [current[d] for d in sorted(dates) if d in current]
    )
    table = catalog.glue.get_table(DatabaseName=catalog.database, Name=DIM_DEPOT.name)["Table"]
    depots = write_copy_manifest(
        catalog, f"{run_id}-depots", [table["StorageDescriptor"]["Location"]]
    )
    if not depots:
        raise ValueError("The depot table has no files")

    columns = ", ".join(FACT_DELIVERY.columns)
    depot_columns = ", ".join(DEPOT_COLUMNS)
    days = ", ".join(f"'{d}'" for d in sorted(dates))
    options = f"IAM_ROLE '{iam_role}' FORMAT AS PARQUET MANIFEST"
    statements = [
        "CREATE TEMP TABLE depot_stage AS "
        f"SELECT {depot_columns} FROM parcels.dim_depot WHERE false",
        f"COPY depot_stage FROM '{depots}' {options}",
        "DELETE FROM parcels.dim_depot",
        f"INSERT INTO parcels.dim_depot ({depot_columns}) SELECT {depot_columns} FROM depot_stage",
        f"DELETE FROM parcels.fact_delivery WHERE ship_date IN ({days})",
    ]
    if facts:
        statements += [
            "CREATE TEMP TABLE delivery_stage AS "
            f"SELECT {columns} FROM parcels.fact_delivery WHERE false",
            f"COPY delivery_stage FROM '{facts}' {options}",
            f"INSERT INTO parcels.fact_delivery ({columns}, ship_date) "
            f"SELECT {columns}, CAST(created_at AS date) FROM delivery_stage",
        ]
    return statements


class DataApi:
    """Runs statements through the Redshift Data API, so no network access to the VPC is needed."""

    def __init__(self, workgroup: str, database: str, secret_arn: str, client=None) -> None:
        self.client = client or boto3.client("redshift-data")
        self.target = {"WorkgroupName": workgroup, "Database": database, "SecretArn": secret_arn}

    def transaction(
        self, statements: list[str], timeout: float = 600, sleep: Callable = time.sleep
    ) -> None:
        """Run all statements in one transaction and wait for it to finish."""
        name = self.client.batch_execute_statement(Sqls=statements, **self.target)["Id"]
        waited, pause = 0.0, 1.0
        while True:
            answer = self.client.describe_statement(Id=name)
            if answer["Status"] == "FINISHED":
                return
            if answer["Status"] in ("FAILED", "ABORTED"):
                raise RuntimeError(f"Redshift load failed: {answer.get('Error', 'no details')}")
            if waited >= timeout:
                self.client.cancel_statement(Id=name)
                raise TimeoutError(f"Redshift load took longer than {timeout:.0f}s")
            sleep(pause)
            waited += pause
            pause = min(pause * 1.5, 10)


def handler(event: dict, _context) -> dict:
    catalog = Catalog(os.environ["LAKE_BUCKET"], os.environ["GLUE_DATABASE"])
    api = DataApi(
        os.environ["REDSHIFT_WORKGROUP"],
        os.environ["REDSHIFT_DATABASE"],
        os.environ["REDSHIFT_SECRET_ARN"],
    )
    ingest_date = date.fromisoformat(event["ingest_date"])
    statements = load_statements(
        catalog, ingest_date, event["run_id"], os.environ["REDSHIFT_COPY_ROLE_ARN"]
    )
    api.transaction(schema_statements())
    api.transaction(statements)
    log.info("Loaded %s with %d statements", ingest_date, len(statements))
    return {"ingest_date": event["ingest_date"], "statements": len(statements)}
