"""Runs the real jobs against simulated S3 and Glue, and compares with the expected results.

Needs: docker compose up -d --wait moto warehouse
Each test has its own bucket and catalog database.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, date, datetime, timedelta

import pytest

simulate = pytest.importorskip("simulate")

from parcel_lake import catalog as catalog_module  # noqa: E402
from parcel_lake import curate_job, process_job  # noqa: E402
from parcel_lake.config import DEPOT_DAILY, FACT_DELIVERY, REJECTED, SCANS, SHIPMENTS  # noqa: E402
from parcel_lake.generator import build_files  # noqa: E402
from parcel_lake.lake import get_spark  # noqa: E402

pytestmark = pytest.mark.skipif(
    not os.getenv("WAREHOUSE_PASSWORD"), reason="services and WAREHOUSE_PASSWORD are needed"
)
DAY = date(2025, 3, 3)


@pytest.fixture(scope="session")
def spark():
    session = get_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def lake():
    def create(files: dict[str, bytes]) -> catalog_module.Catalog:
        name = uuid.uuid4().hex[:8]
        return simulate.create_lake(files, f"test-{name}", f"test_{name}")

    return create


@pytest.fixture
def connection():
    with simulate.connect_warehouse() as admin:
        admin.autocommit = True
        name = f"test_{uuid.uuid4().hex[:8]}"
        admin.execute(f"CREATE DATABASE {name}")
        with simulate.connect_warehouse(name) as own:
            yield own
        admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


def run_day(spark, catalog, day: date) -> None:
    args = simulate.job_args(catalog, day)
    process_job.run(spark, args)
    curate_job.run(spark, args)


def assert_matches(files, catalog, connection=None) -> None:
    results = simulate.compare(files, catalog, connection)
    assert [r for r in results if not r[3]] == []


def snapshot(catalog) -> dict:
    tables = (SHIPMENTS.table, SCANS.table, REJECTED, FACT_DELIVERY, DEPOT_DAILY)
    return {
        t.name: sorted(str(sorted(r.items(), key=str)) for r in simulate.read_table(catalog, t))
        for t in tables
    }


def test_daily_runs_match_the_independent_calculation(spark, lake, connection):
    files = build_files(per_day=120)
    catalog = lake(files)
    for day in simulate.arrival_dates(files):
        run_day(spark, catalog, day)
        simulate.load_warehouse(catalog, day, connection)
    assert_matches(files, catalog, connection)

    # Running a day again must not change anything.
    before = snapshot(catalog)
    run_day(spark, catalog, DAY + timedelta(days=2))
    simulate.load_warehouse(catalog, DAY + timedelta(days=2), connection)
    assert snapshot(catalog) == before
    assert_matches(files, catalog, connection)


def test_days_can_be_run_in_any_order(spark, lake):
    files = build_files(days=3, per_day=80)
    catalog = lake(files)
    for offset in (2, 0, 1):
        run_day(spark, catalog, DAY + timedelta(days=offset))
    assert_matches(files, catalog)


def shipment(name: str, created: str, version: int = 1, **changes) -> str:
    row = {
        "service": "standard", "origin": "D01", "destination": "D02", "route": "D02-R1",
        "promised": "2025-03-06", "weight": "1.00", **changes,
    }  # fmt: skip
    return ",".join((name, created, *row.values(), str(version)))


def scan(name: str, parcel: str, event: str, at: str, version: int = 1) -> str:
    return json.dumps({
        "scan_id": name, "shipment_id": parcel, "depot_id": "D02",
        "event_type": event, "event_time": at, "version": version,
    })  # fmt: skip


def raw_files(days: dict[date, tuple[list[str], list[str]]]) -> dict[str, bytes]:
    header = (
        "shipment_id,created_at,service,origin_depot,destination_depot,"
        "route_id,promised_date,weight_kg,version"
    )
    files = {"raw/depots/depots.csv": b"depot_id,name,region\nD01,One,North\nD02,Two,East\n"}
    for day, (shipments, scans) in days.items():
        folder = f"ingest_date={day}"
        files[f"raw/shipments/{folder}/a.csv"] = "\n".join([header, *shipments, ""]).encode()
        files[f"raw/scans/{folder}/a.json"] = "\n".join([*scans, ""]).encode()
    return files


@pytest.fixture
def moving_rows() -> dict[str, bytes]:
    """On day 2 the only parcel of 3 March and its delivery scan both move to 2 March."""
    return raw_files({
        DAY: (
            [shipment("S1", "2025-03-03T08:00:00Z")],
            [scan("C1", "S1", "delivered", "2025-03-03T09:00:00Z")],
        ),
        DAY + timedelta(days=1): (
            [shipment("S1", "2025-03-02T08:00:00Z", version=2)],
            [scan("C1", "S1", "delivered", "2025-03-02T09:00:00Z", version=2)],
        ),
    })  # fmt: skip


def test_a_correction_that_empties_a_date_removes_its_partition(
    spark, lake, connection, moving_rows
):
    catalog = lake(moving_rows)
    for day in simulate.arrival_dates(moving_rows):
        run_day(spark, catalog, day)
        simulate.load_warehouse(catalog, day, connection)
    for table in (SHIPMENTS.table, SCANS.table, FACT_DELIVERY, DEPOT_DAILY):
        assert list(catalog.partitions(table)) == [date(2025, 3, 2)]
    assert_matches(moving_rows, catalog, connection)


@pytest.mark.parametrize("calls_before_crash", range(5))
def test_a_run_that_crashed_while_publishing_can_be_repeated(
    spark, lake, connection, moving_rows, monkeypatch, calls_before_crash
):
    """Crash at each catalog change in turn. Afterwards the old dates must still be cleaned up."""
    catalog = lake(moving_rows)
    first, second = simulate.arrival_dates(moving_rows)
    run_day(spark, catalog, first)
    simulate.load_warehouse(catalog, first, connection)
    original = catalog_module.Catalog.publish
    calls = []

    def publish_then_crash(self, *args):
        if len(calls) == calls_before_crash:
            raise ConnectionError("simulated crash")
        calls.append(args[0].name)
        original(self, *args)

    with monkeypatch.context() as patch:
        patch.setattr(catalog_module.Catalog, "publish", publish_then_crash)
        with pytest.raises(ConnectionError):
            run_day(spark, catalog, second)

    run_day(spark, catalog, second)
    simulate.load_warehouse(catalog, second, connection)
    assert_matches(moving_rows, catalog, connection)


def test_too_many_bad_rows_stop_the_run_before_anything_is_published(spark, lake):
    good = [shipment("S1", "2025-03-03T08:00:00Z")]
    scans = [scan("C1", "S1", "picked_up", "2025-03-03T09:00:00Z")]
    files = raw_files({DAY: (good, scans), DAY + timedelta(days=1): (good, ["{broken", *scans])})
    catalog = lake(files)
    run_day(spark, catalog, DAY)
    before = {t.name: catalog.partitions(t) for t in (SHIPMENTS.table, SCANS.table)}

    with pytest.raises(process_job.DataQualityError, match="scans: 1 of 2 rows"):
        run_day(spark, catalog, DAY + timedelta(days=1))
    assert {t.name: catalog.partitions(t) for t in (SHIPMENTS.table, SCANS.table)} == before
    assert [r["reasons"] for r in simulate.read_table(catalog, REJECTED)] == ["malformed_row"]


def test_a_changed_csv_header_stops_the_run(spark, lake):
    files = raw_files({DAY: ([shipment("S1", "2025-03-03T08:00:00Z")], [])})
    key = f"raw/shipments/ingest_date={DAY}/a.csv"
    files[key] = files[key].replace(
        b"origin_depot,destination_depot", b"destination_depot,origin_depot"
    )
    with pytest.raises(Exception, match="header"):
        process_job.run(spark, simulate.job_args(lake(files), DAY))


def test_old_versions_are_removed_but_live_files_are_kept(spark, lake, moving_rows, monkeypatch):
    catalog = lake(moving_rows)
    for day in simulate.arrival_dates(moving_rows):
        run_day(spark, catalog, day)
    before = snapshot(catalog)
    tables = [SHIPMENTS.table, SCANS.table, FACT_DELIVERY, DEPOT_DAILY]
    assert catalog.remove_old_versions(tables) == 0  # still too new

    class NextMonth(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(UTC) + timedelta(days=30)

    monkeypatch.setattr(catalog_module, "datetime", NextMonth)
    assert catalog.remove_old_versions(tables) > 0
    assert snapshot(catalog) == before
