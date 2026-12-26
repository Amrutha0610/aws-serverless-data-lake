"""What the lake should contain, worked out in plain Python from the raw files.

This is a second implementation of the rules, without Spark and without incremental steps: it
reads every file at once. The tests compare it with what the jobs published day by day.
"""

from __future__ import annotations

import csv
import io
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

SERVICES = {"standard", "express"}
EVENTS = {"picked_up", "at_depot", "out_for_delivery", "delivered", "delivery_failed"}


@dataclass
class Expected:
    shipments: dict[str, dict]
    scans: dict[str, dict]
    rejected: dict[date, int]
    # shipment_id -> (ship date, status, delivered at, failed attempts, on time)
    facts: dict[str, tuple]
    # (ship date, depot, route) -> (shipments, delivered, on time, failed attempts)
    daily: dict[tuple, tuple]


def _time(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)


def _recent(at: datetime, arrived: date) -> bool:
    return 0 <= (arrived - at.date()).days <= 30


def _shipment(row: dict, arrived: date, depots: set[str]) -> dict | None:
    try:
        row = {
            **row,
            "created_at": _time(row["created_at"]),
            "promised_date": date.fromisoformat(row["promised_date"]),
            "weight_kg": Decimal(row["weight_kg"]),
            "version": int(row["version"]),
        }
    except (ValueError, InvalidOperation):
        return None
    good = (
        all(row.values())
        and row["service"] in SERVICES
        and {row["origin_depot"], row["destination_depot"]} <= depots
        and row["weight_kg"] > 0
        and _recent(row["created_at"], arrived)
    )
    return row if good else None


def _scan(line: str, arrived: date, depots: set[str]) -> dict | None:
    try:
        row = json.loads(line)
        row["event_time"] = _time(row["event_time"])
        good = (
            row["shipment_id"]
            and row["event_type"] in EVENTS
            and row["depot_id"] in depots
            and _recent(row["event_time"], arrived)
        )
    except (ValueError, KeyError):
        return None
    return row if good else None


def compute(files: dict[str, bytes]) -> Expected:
    depots = {r["depot_id"] for r in _rows(files["raw/depots/depots.csv"])}
    shipments: dict[str, dict] = {}
    scans: dict[str, dict] = {}
    rejected: dict[date, int] = defaultdict(int)

    def keep(store: dict[str, dict], key: str, row: dict | None, arrived: date) -> None:
        if row is None:
            rejected[arrived] += 1
        elif row[key] not in store or row["version"] > store[row[key]]["version"]:
            store[row[key]] = row

    dated = [(k.split("ingest_date=")[1][:10], k) for k in files if "ingest_date=" in k]
    for day, name in sorted(dated):
        arrived = date.fromisoformat(day)
        if "/shipments/" in name:
            for row in _rows(files[name]):
                keep(shipments, "shipment_id", _shipment(row, arrived, depots), arrived)
        else:
            for line in files[name].decode().splitlines():
                keep(scans, "scan_id", _scan(line, arrived, depots), arrived)

    history: dict[str, list[dict]] = defaultdict(list)
    for scan in scans.values():
        history[scan["shipment_id"]].append(scan)
    facts, totals = {}, defaultdict(lambda: [0, 0, 0, 0])
    for name, s in shipments.items():
        seen = [h for h in history[name] if h["event_time"] >= s["created_at"]]
        delivered = min(
            (h["event_time"] for h in seen if h["event_type"] == "delivered"), default=None
        )
        failed = sum(h["event_type"] == "delivery_failed" for h in seen)
        picked_up = any(h["event_type"] == "picked_up" for h in seen)
        status = "delivered" if delivered else "in_transit" if picked_up else "created"
        on_time = delivered.date() <= s["promised_date"] if delivered else None
        day = s["created_at"].date()
        facts[name] = (day, status, delivered, failed, on_time)
        total = totals[day, s["destination_depot"], s["route_id"]]
        for i, value in enumerate((1, bool(delivered), bool(on_time), failed)):
            total[i] += value
    return Expected(
        shipments, scans, dict(rejected), facts, {k: tuple(v) for k, v in totals.items()}
    )


def _rows(content: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(content.decode())))
