"""Runs the Athena queries on Trino, against the lake that "simulate.py run" created.

Needs: docker compose up -d trino, and the environment variable TRINO_TESTS=1
"""

from __future__ import annotations

import os
from collections import Counter, defaultdict
from datetime import date, timedelta

import pytest

if not os.getenv("TRINO_TESTS"):
    pytest.skip("needs Trino and TRINO_TESTS=1", allow_module_level=True)

import simulate
import trino

from parcel_lake import expected
from parcel_lake.generator import build_files

SQL = simulate.Path(__file__).parents[1] / "sql" / "athena"


@pytest.fixture(scope="module")
def want() -> expected.Expected:
    return expected.compute(build_files())


def test_depot_performance(want):
    totals = defaultdict(lambda: [0, 0, 0, 0])
    for (day, depot, _), values in want.daily.items():
        if date(2025, 3, 3) <= day <= date(2025, 3, 5):
            totals[depot] = [a + b for a, b in zip(totals[depot], values, strict=True)]
    _, rows = simulate.run_query(SQL / "depot_performance.sql")
    assert sorted((r[2], r[3], r[5]) for r in rows) == sorted(
        (shipments, delivered, failed) for shipments, delivered, _, failed in totals.values()
    )
    shares = sorted(round(100 * v[2] / v[1], 1) for v in totals.values())
    assert sorted(float(r[4]) for r in rows) == pytest.approx(shares, abs=0.051)


def test_late_routes(want):
    late, hours = Counter(), defaultdict(list)
    for name, (day, _, delivered, _, on_time) in want.facts.items():
        if on_time is False and day >= date(2025, 3, 3):
            route = want.shipments[name]["route_id"]
            late[route] += 1
            due = want.shipments[name]["promised_date"] + timedelta(days=1)
            passed = delivered - delivered.combine(due, delivered.min.time())
            hours[route].append(passed // timedelta(hours=1))
    top = sorted(late.items(), key=lambda item: (-item[1], item[0]))[:5]
    _, rows = simulate.run_query(SQL / "late_routes.sql")
    assert [(r[0], r[1]) for r in rows] == top
    for route, _, average in rows:
        assert float(average) == pytest.approx(sum(hours[route]) / len(hours[route]), abs=0.051)


def test_rejected_rows(want):
    _, rows = simulate.run_query(SQL / "rejected_rows.sql")
    days = Counter()
    for day, _, _, count in rows:
        days[day] += count
    assert dict(days) == want.rejected  # each planted bad row has exactly one reason


def test_a_date_filter_reads_only_that_partition():
    connection = trino.dbapi.connect(
        host="localhost", port=8080, user="test", catalog="lake", schema=simulate.DATABASE
    )

    def rows_read(where: str) -> int:
        cursor = connection.cursor()
        cursor.execute(f"SELECT count(weight_kg), sum(failed_attempts) FROM fact_delivery {where}")
        cursor.fetchall()
        return cursor.stats["processedRows"]

    everything = rows_read("")
    one_day = rows_read("WHERE ship_date = DATE '2025-03-04'")
    assert 0 < one_day < everything / 3
