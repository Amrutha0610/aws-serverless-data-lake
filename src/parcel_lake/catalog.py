"""Publishing through the Glue Data Catalog.

Data files are never changed in place. A run writes to its own folder, and a partition becomes
visible when its catalog entry is pointed at that folder. Readers see the old version of a
partition or the new one, never a half-written mix.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

import boto3
from botocore.exceptions import ClientError

from parcel_lake.config import Table

log = logging.getLogger(__name__)

BATCH = 25  # keeps requests well below Glue's limits


class Catalog:
    def __init__(self, bucket: str, database: str) -> None:
        self.bucket = bucket
        self.database = database
        self.glue = boto3.client("glue")
        self.s3 = boto3.client("s3")

    def run_folder(self, table: Table, run_id: str) -> str:
        return f"s3://{self.bucket}/{table.prefix}/run={run_id}"

    # Tables

    def ensure_table(self, table: Table, location: str | None = None) -> None:
        """Create the table, or update it when its definition or location changed."""
        wanted = {
            "Name": table.name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
            "PartitionKeys": (
                [{"Name": table.partition, "Type": "date"}] if table.partition else []
            ),
            "StorageDescriptor": self._storage(
                table, location or f"s3://{self.bucket}/{table.prefix}/"
            ),
        }
        try:
            current = self.glue.get_table(DatabaseName=self.database, Name=table.name)["Table"]
        except self.glue.exceptions.EntityNotFoundException:
            self.glue.create_table(DatabaseName=self.database, TableInput=wanted)
            return
        same = (
            current["StorageDescriptor"]["Columns"] == wanted["StorageDescriptor"]["Columns"]
            and current["StorageDescriptor"]["Location"] == wanted["StorageDescriptor"]["Location"]
        )
        if not same:
            self.glue.update_table(DatabaseName=self.database, TableInput=wanted)

    @staticmethod
    def _storage(table: Table, location: str) -> dict:
        return {
            "Columns": [{"Name": n, "Type": t} for n, t in table.columns.items()],
            "Location": location,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": (
                    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                )
            },
        }

    # Partitions

    def partitions(self, table: Table) -> dict[date, str]:
        """Current location of every partition."""
        pages = self.glue.get_paginator("get_partitions").paginate(
            DatabaseName=self.database, TableName=table.name
        )
        try:
            return {
                date.fromisoformat(p["Values"][0]): p["StorageDescriptor"]["Location"]
                for page in pages
                for p in page["Partitions"]
            }
        except self.glue.exceptions.EntityNotFoundException:
            return {}

    def publish(self, table: Table, run_id: str, rebuilt: Iterable[date]) -> None:
        """Point the rebuilt partitions at this run's files, and drop those that became empty."""
        folder = self.run_folder(table, run_id)
        written = self._written_dates(table, run_id)
        rebuilt = set(rebuilt)
        if not written <= rebuilt:
            raise ValueError(f"{table.name}: files written for unexpected dates")
        current = self.partitions(table)
        for day in sorted(written):
            entry = {
                "Values": [day.isoformat()],
                "StorageDescriptor": self._storage(table, f"{folder}/{table.partition}={day}/"),
            }
            names = {"DatabaseName": self.database, "TableName": table.name}
            if day in current:
                self.glue.update_partition(
                    **names, PartitionValueList=entry["Values"], PartitionInput=entry
                )
            else:
                self.glue.create_partition(**names, PartitionInput=entry)
        empty = sorted((rebuilt - written) & set(current))
        for i in range(0, len(empty), BATCH):
            answer = self.glue.batch_delete_partition(
                DatabaseName=self.database,
                TableName=table.name,
                PartitionsToDelete=[{"Values": [d.isoformat()]} for d in empty[i : i + BATCH]],
            )
            if answer.get("Errors"):
                raise RuntimeError(f"{table.name}: could not drop partitions: {answer['Errors']}")
        log.info("Published %s: %d partitions, %d dropped", table.name, len(written), len(empty))

    def _written_dates(self, table: Table, run_id: str) -> set[date]:
        prefix = f"{table.prefix}/run={run_id}/"
        marker = f"/{table.partition}="
        return {
            date.fromisoformat(key.split(marker)[1].split("/")[0])
            for key, _ in self._objects(prefix)
            if marker in key and key.endswith(".parquet")
        }

    # Manifests

    def add_to_manifest(self, ingest_date: date, ship_dates: Iterable[date]) -> set[date]:
        """Record which ship dates an arrival date affects, before anything is published.

        A repeated run adds to the earlier record. A correction can move a row to another date, and
        after a crash the old date could no longer be worked out from the data.
        """
        known = self.read_manifest(ingest_date) | set(ship_dates)
        self.s3.put_object(
            Bucket=self.bucket,
            Key=self._manifest_key(ingest_date),
            Body=json.dumps({"ship_dates": sorted(d.isoformat() for d in known)}).encode(),
        )
        return known

    def read_manifest(self, ingest_date: date) -> set[date]:
        try:
            body = self.s3.get_object(Bucket=self.bucket, Key=self._manifest_key(ingest_date))
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return set()
            raise
        return {date.fromisoformat(d) for d in json.loads(body["Body"].read())["ship_dates"]}

    @staticmethod
    def _manifest_key(ingest_date: date) -> str:
        return f"manifests/ingest_date={ingest_date}.json"

    # Clean-up

    def remove_old_versions(self, tables: Iterable[Table], keep_days: int = 7) -> int:
        """Delete files that no partition uses any more and that are older than ``keep_days``."""
        limit = datetime.now(UTC) - timedelta(days=keep_days)
        removed = 0
        for table in tables:
            if table.partition:
                live = list(self.partitions(table).values())
            else:
                entry = self.glue.get_table(DatabaseName=self.database, Name=table.name)["Table"]
                live = [entry["StorageDescriptor"]["Location"]]
            used = tuple(location.removeprefix(f"s3://{self.bucket}/") for location in live)
            old = [
                key
                for key, modified in self._objects(f"{table.prefix}/run=")
                if modified < limit and not (used and key.startswith(used))
            ]
            for i in range(0, len(old), 1000):
                answer = self.s3.delete_objects(
                    Bucket=self.bucket,
                    Delete={"Objects": [{"Key": k} for k in old[i : i + 1000]], "Quiet": True},
                )
                if answer.get("Errors"):
                    raise RuntimeError(f"Could not delete some files: {answer['Errors'][:3]}")
            removed += len(old)
        return removed

    def _objects(self, prefix: str) -> Iterable[tuple[str, datetime]]:
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        for page in pages:
            for item in page.get("Contents", []):
                yield item["Key"], item["LastModified"]
