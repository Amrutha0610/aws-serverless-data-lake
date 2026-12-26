"""Run the whole pipeline on this computer, against simulated AWS services.

python local/simulate.py run      create files, run the jobs day by day, load the warehouse
python local/simulate.py verify   compare the lake and warehouse with the expected results
python local/simulate.py query sql/athena/late_routes.sql
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from datetime import date
from pathlib import Path

os.environ.setdefault("AWS_ENDPOINT_URL", "http://localhost:5000")
if not re.match(r"http://(localhost|127\.0\.0\.1|moto)[:/]", os.environ["AWS_ENDPOINT_URL"] + "/"):
    sys.exit("This script only talks to a simulator on this computer.")
# Placeholders, set even if real keys exist, so that real ones are never used here.
os.environ["AWS_ACCESS_KEY_ID"] = os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
os.environ.pop("AWS_SESSION_TOKEN", None)
os.environ.pop("AWS_PROFILE", None)
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

import boto3  # noqa: E402
import psycopg  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from parcel_lake import expected, warehouse  # noqa: E402
from parcel_lake.catalog import Catalog  # noqa: E402
from parcel_lake.config import (  # noqa: E402
    DEPOT_DAILY,
    FACT_DELIVERY,
    REJECTED,
    SCANS,
    SHIPMENTS,
    JobArgs,
    Table,
)
from parcel_lake.generator import build_files  # noqa: E402

BUCKET = "parcel-lake-local"
DATABASE = "parcel_lake"
GLUE_IMAGE = "public.ecr.aws/glue/aws-glue-libs:6.0"


def create_lake(files: dict[str, bytes], bucket: str = BUCKET, database: str = DATABASE) -> Catalog:
    catalog = Catalog(bucket, database)
    catalog.s3.create_bucket(Bucket=bucket)
    catalog.glue.create_database(DatabaseInput={"Name": database})
    for key, content in files.items():
        catalog.s3.put_object(Bucket=bucket, Key=key, Body=content)
    return catalog


def arrival_dates(files: dict[str, bytes]) -> list[date]:
    return sorted(
        {date.fromisoformat(d) for k in files for d in re.findall(r"ingest_date=(.{10})", k)}
    )


def job_args(catalog: Catalog, day: date, run_id: str = "local") -> JobArgs:
    return JobArgs(catalog.bucket, catalog.database, day, f"{run_id}-{day}")


def read_table(catalog: Catalog, table: Table) -> list[dict]:
    """All rows that the catalog currently points at, read without Spark or Trino."""
    rows = []
    for day, location in catalog.partitions(table).items():
        for content in read_files(catalog, location):
            rows += [{**row, table.partition: day} for row in content.to_pylist()]
    return rows


def read_files(catalog: Catalog, location: str):
    prefix = location.removeprefix(f"s3://{catalog.bucket}/")
    for key, _ in catalog._objects(prefix):
        if key.endswith(".parquet"):
            body = catalog.s3.get_object(Bucket=catalog.bucket, Key=key)["Body"].read()
            yield pq.read_table(io.BytesIO(body))


# Warehouse: PostgreSQL in place of Redshift


def connect_warehouse(database: str = "warehouse") -> psycopg.Connection:
    return psycopg.connect(
        host="localhost",
        port=int(os.getenv("WAREHOUSE_PORT", "5433")),
        user="lake",
        password=os.environ["WAREHOUSE_PASSWORD"],
        dbname=database,
    )


def load_warehouse(catalog: Catalog, day: date, connection: psycopg.Connection) -> None:
    """Run the Redshift load in one transaction, replacing only what PostgreSQL does not have."""
    statements = warehouse.load_statements(catalog, day, f"local-{day}", "arn:aws:iam::0:role/x")
    with connection.transaction(), connection.cursor() as cursor:
        for statement in warehouse.schema_statements():
            cursor.execute(re.sub(r"\) (DISTSTYLE|DISTKEY)[^;]*$", ")", statement))
        for statement in statements:
            copy = re.match(r"COPY (\w+) FROM 's3://[^/]+/([^']+)'", statement)
            if copy:
                _copy(catalog, cursor, *copy.groups())
            else:
                cursor.execute(statement)
        cursor.execute("DROP TABLE IF EXISTS depot_stage, delivery_stage")


def _copy(catalog: Catalog, cursor: psycopg.Cursor, table: str, manifest: str) -> None:
    body = catalog.s3.get_object(Bucket=catalog.bucket, Key=manifest)["Body"].read()
    for entry in json.loads(body)["entries"]:
        for content in read_files(catalog, entry["url"]):
            with cursor.copy(f"COPY {table} FROM STDIN") as copy:
                for row in content.to_pylist():
                    copy.write_row([_plain(v) for v in row.values()])


def _plain(value):
    """PostgreSQL's timestamp has no time zone. All times here are UTC."""
    return value.replace(tzinfo=None) if getattr(value, "tzinfo", None) else value


# Comparison with the expected results


def compare(files: dict[str, bytes], catalog: Catalog, connection=None) -> list[tuple]:
    """Return ``(check, expected, actual, passed)`` for each part of the lake."""
    want = expected.compute(files)
    results = []

    def check(name: str, wanted, got) -> None:
        results.append((name, len(wanted), len(got), wanted == got))

    for source, rows in ((SHIPMENTS, want.shipments), (SCANS, want.scans)):
        fields = list(source.fields)
        check(
            f"processed {source.name}",
            sorted(tuple(row[f] for f in fields) for row in rows.values()),
            sorted(tuple(_plain(r[f]) for f in fields) for r in read_table(catalog, source.table)),
        )
    rejected = [r["ingest_date"] for r in read_table(catalog, REJECTED)]
    check(
        "rejected rows",
        sorted(d for d, n in want.rejected.items() for _ in range(n)),
        sorted(rejected),
    )
    facts = read_table(catalog, FACT_DELIVERY)
    check("delivery facts", sorted(map(str, want.facts.items())), sorted(map(str, _facts(facts))))
    daily = {
        (r["ship_date"], r["destination_depot"], r["route_id"]): (
            r["shipments"], r["delivered"], r["delivered_on_time"], r["failed_attempts"],
        )
        for r in read_table(catalog, DEPOT_DAILY)
    }  # fmt: skip
    check("daily depot totals", want.daily, daily)
    if connection:
        columns = [
            "shipment_id",
            "ship_date",
            "status",
            "delivered_at",
            "failed_attempts",
            "on_time",
        ]
        rows = connection.execute(f"SELECT {', '.join(columns)} FROM parcels.fact_delivery")
        loaded = [dict(zip(columns, row, strict=True)) for row in rows]
        check(
            "warehouse facts",
            sorted(map(str, want.facts.items())),
            sorted(map(str, _facts(loaded))),
        )
    return results


def _facts(rows: list[dict]) -> list[tuple]:
    return [
        (
            r["shipment_id"],
            (
                r["ship_date"],
                r["status"],
                _plain(r["delivered_at"]),
                r["failed_attempts"],
                r["on_time"],
            ),
        )
        for r in rows
    ]


# Commands


def spark_jobs() -> Callable[[JobArgs], None]:
    """Run both jobs in one Spark session on this computer."""
    from parcel_lake import curate_job, process_job
    from parcel_lake.lake import get_spark

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    def run_jobs(args: JobArgs) -> None:
        process_job.run(spark, args)
        curate_job.run(spark, args)

    return run_jobs


def glue_image_jobs() -> Callable[[JobArgs], None]:
    """Run both jobs as Glue does: AWS's image, the scripts in glue/ and the zipped package."""
    root = Path(__file__).parents[1]
    package = shutil.make_archive(tempfile.mkdtemp() + "/parcel_lake", "zip", root / "src")
    variables = ("AWS_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
    docker = ["docker", "run", "--rm", "--network", "host", "-v", f"{root}/glue:/jobs:ro"]
    docker += ["-v", f"{package}:/package/parcel_lake.zip:ro", "-e", "AWS_DEFAULT_REGION"]
    docker += [part for name in variables for part in ("-e", name)]
    os.chmod(Path(package).parent, 0o755)  # the image runs as another user

    def run_jobs(args: JobArgs) -> None:
        options = [f"--{name}={value}" for name, value in vars(args).items()]
        for job in ("process", "curate"):
            command = ["spark-submit", "--py-files", "/package/parcel_lake.zip", f"/jobs/{job}.py"]
            subprocess.run([*docker, GLUE_IMAGE, *command, *options], check=True)

    return run_jobs


def command_run(files: dict[str, bytes], glue_image: bool = False) -> None:
    buckets = boto3.client("s3").list_buckets()["Buckets"]
    if BUCKET in [b["Name"] for b in buckets]:
        sys.exit("The local lake already exists. Start again with: docker compose down --volumes")
    catalog = create_lake(files)
    run_jobs = glue_image_jobs() if glue_image else spark_jobs()
    with connect_warehouse() as connection:
        # The database outlives the simulator, so it may hold rows of an earlier lake.
        connection.execute("DROP SCHEMA IF EXISTS parcels CASCADE")
        for day in arrival_dates(files):
            run_jobs(job_args(catalog, day))
            load_warehouse(catalog, day, connection)
            dates = catalog.read_manifest(day)
            print(f"{day}: rebuilt {len(dates)} ship dates, {min(dates)} to {max(dates)}")


def command_verify(files: dict[str, bytes]) -> int:
    with connect_warehouse() as connection:
        results = compare(files, Catalog(BUCKET, DATABASE), connection)
    print(f"{'check':<22} {'expected rows':>14} {'actual rows':>12}  result")
    for name, wanted, got, passed in results:
        print(f"{name:<22} {wanted:>14} {got:>12}  {'ok' if passed else 'MISMATCH'}")
    return 0 if all(r[3] for r in results) else 1


def run_query(path: Path) -> tuple[list[str], list[tuple]]:
    import trino

    connection = trino.dbapi.connect(
        host="localhost", port=8080, user="local", catalog="lake", schema=DATABASE
    )
    cursor = connection.cursor()
    cursor.execute(path.read_text().rstrip().rstrip(";"))
    rows = cursor.fetchall()
    return [c[0] for c in cursor.description], [tuple(r) for r in rows]


def command_query(path: Path) -> None:
    names, rows = run_query(path)
    table = [names] + [["" if v is None else str(v) for v in row] for row in rows]
    widths = [max(len(row[i]) for row in table) for i in range(len(names))]
    for row in table:
        print(
            "  ".join(value.ljust(width) for value, width in zip(row, widths, strict=True)).rstrip()
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("command", choices=("run", "verify", "query"))
    parser.add_argument("sql", nargs="?", type=Path)
    parser.add_argument("--days", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--glue-image", action="store_true", help="use AWS's image (5.7 GB)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    if args.command == "query":
        if not args.sql:
            parser.error("query needs the path of an SQL file")
        command_query(args.sql)
        return 0
    files = build_files(days=args.days, seed=args.seed)
    if args.command == "verify":
        return command_verify(files)
    command_run(files, args.glue_image)
    return 0


if __name__ == "__main__":
    sys.exit(main())
