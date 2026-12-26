"""Fast tests that need neither Spark nor services."""

from __future__ import annotations

from collections import Counter
from datetime import date
from pathlib import Path

import pytest
import sqlglot
import yaml

from parcel_lake import expected, warehouse
from parcel_lake.config import SCANS, SHIPMENTS, parse_job_args
from parcel_lake.generator import build_files

ROOT = Path(__file__).parents[1]
ARGS = ["--bucket", "b", "--database", "d", "--ingest_date", "2025-03-03", "--run_id", "r-1"]


def test_job_arguments_ignore_what_glue_adds():
    args = parse_job_args(["--JOB_NAME", "x", *ARGS, "--TempDir", "s3://b/temp/"])
    assert (args.bucket, args.ingest_date, args.run_id) == ("b", date(2025, 3, 3), "r-1")


@pytest.mark.parametrize("bad", [("2025-03-03", "03/03/2025"), ("r-1", "../curated")])
def test_job_arguments_are_checked(bad):
    with pytest.raises(SystemExit):
        parse_job_args([bad[1] if a == bad[0] else a for a in ARGS])


def test_partition_columns():
    assert (SHIPMENTS.table.partition, SCANS.table.partition) == ("ship_date", "event_date")


def test_files_are_repeatable():
    assert build_files(days=2) == build_files(days=2)
    assert build_files(days=2) != build_files(days=2, seed=1)


def test_expected_results_cover_every_planted_defect():
    files = build_files()
    want = expected.compute(files)
    # 5 shipments and 5 scans a day, and one scan file sent twice.
    assert sorted(want.rejected.values()) == [10, 10, 10, 10, 15]
    assert {s["version"] for s in want.scans.values()} == {1, 2}
    assert {s["version"] for s in want.shipments.values()} == {1, 2}
    assert Counter(f[1] for f in want.facts.values()).keys() == {
        "delivered",
        "in_transit",
        "created",
    }
    assert {f[4] for f in want.facts.values()} == {True, False, None}
    start = min(want.rejected)
    assert any(f[0] < start for f in want.facts.values())  # moved to an earlier date
    assert sum(v[0] for v in want.daily.values()) == len(want.shipments)


class FakeApi:
    def __init__(self, *statuses: str) -> None:
        self.statuses = list(statuses)
        self.cancelled = False

    def batch_execute_statement(self, **request) -> dict:
        self.request = request
        return {"Id": "1"}

    def describe_statement(self, Id: str) -> dict:  # noqa: N803
        status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        return {"Status": status, "Error": "disk full"}

    def cancel_statement(self, Id: str) -> None:  # noqa: N803
        self.cancelled = True


def run_load(client: FakeApi, **options) -> None:
    api = warehouse.DataApi("group", "db", "arn:secret", client)
    api.transaction(["SELECT 1", "SELECT 2"], sleep=lambda _: None, **options)


def test_redshift_load_is_one_transaction():
    client = FakeApi("SUBMITTED", "STARTED", "FINISHED")
    run_load(client)
    assert client.request["Sqls"] == ["SELECT 1", "SELECT 2"]


def test_redshift_failure_is_reported():
    with pytest.raises(RuntimeError, match="disk full"):
        run_load(FakeApi("STARTED", "FAILED"))


def test_redshift_load_is_cancelled_after_the_time_limit():
    client = FakeApi("STARTED")
    with pytest.raises(TimeoutError):
        run_load(client, timeout=5)
    assert client.cancelled


def test_redshift_schema_is_valid_redshift_sql():
    statements = warehouse.schema_statements()
    assert len(statements) == 4
    for statement in statements:
        parsed = sqlglot.parse_one(statement, dialect="redshift")
        assert not isinstance(parsed, sqlglot.exp.Command)


@pytest.mark.parametrize("path", sorted((ROOT / "sql/athena").glob("*.sql")), ids=lambda p: p.stem)
def test_athena_queries_parse_and_limit_the_dates(path):
    query = sqlglot.parse_one(path.read_text(), dialect="athena")
    filtered = {c.name for c in query.find(sqlglot.exp.Where).find_all(sqlglot.exp.Column)}
    assert filtered & {"ship_date", "ingest_date"}


def test_services_are_reachable_from_this_computer_only():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    ports = [p for s in compose["services"].values() for p in s["ports"]]
    assert ports
    assert all(p.startswith("127.0.0.1:") for p in ports)


def test_expensive_and_unattended_parts_are_off_by_default():
    text = (ROOT / "terraform/variables.tf").read_text()
    for name in ("enable_redshift", "enable_schedule", "force_destroy"):
        block = text.split(f'variable "{name}"')[1].split("\n}")[0]
        assert "default     = false" in block
