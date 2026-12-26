"""Synthetic parcel files with planted defects. The same arguments always give the same files."""

from __future__ import annotations

import csv
import io
import json
import random
from datetime import date, datetime, time, timedelta

DEPOTS = [
    ("D01", "Northfield", "North"),
    ("D02", "Eastgate", "East"),
    ("D03", "Southport", "South"),
    ("D04", "Westbrook", "West"),
    ("D05", "Central", "Central"),
    ("D06", "Harbour", "East"),
]
SHIPMENT_FIELDS = (
    "shipment_id", "created_at", "service", "origin_depot", "destination_depot",
    "route_id", "promised_date", "weight_kg", "version",
)  # fmt: skip
DEFAULT_START = date(2025, 3, 3)


def build_files(
    *, seed: int = 42, start: date = DEFAULT_START, days: int = 5, per_day: int = 400
) -> dict[str, bytes]:
    """Return ``{S3 key: content}`` for the raw zone.

    Planted on purpose: scans that arrive days late or before their shipment, corrected rows
    (some of which move to another date), rows sent twice, a whole file sent twice, and rows that
    must be rejected.
    """
    if days < 1 or per_day < 20:
        raise ValueError("days must be at least 1 and per_day at least 20")
    rng = random.Random(seed)
    shipments: dict[date, list[dict]] = {start + timedelta(days=i): [] for i in range(days)}
    scans: dict[date, list[dict]] = {day: [] for day in shipments}
    last = max(shipments)
    counter = 0

    def deliver(target: dict[date, list[dict]], row: dict, arrives: date) -> None:
        if arrives <= last:
            target[arrives].append(row)

    def scan(shipment: dict, depot: str, event: str, at: datetime) -> None:
        nonlocal counter
        counter += 1
        row = {
            "scan_id": f"SC{counter:08d}", "shipment_id": shipment["shipment_id"],
            "depot_id": depot, "event_type": event, "event_time": f"{at.isoformat()}Z",
            "version": 1,
        }  # fmt: skip
        late = rng.random() < 0.04
        arrives = at.date() + timedelta(days=rng.randint(1, 3) if late else 0)
        deliver(scans, row, arrives)
        if rng.random() < 0.02:  # sent twice
            deliver(scans, row, arrives + timedelta(days=rng.randint(0, 1)))
        if rng.random() < 0.02:  # the scanner's clock was wrong, corrected the next day
            fixed = at - timedelta(hours=rng.choice((1, 24)))
            deliver(
                scans,
                {**row, "event_time": f"{fixed.isoformat()}Z", "version": 2},
                arrives + timedelta(days=1),
            )

    for number, day in enumerate(shipments):
        for i in range(per_day):
            origin, destination = rng.sample([d[0] for d in DEPOTS], 2)
            express = rng.random() < 0.3
            created = datetime.combine(day, time()) + timedelta(seconds=rng.randint(0, 60_000))
            shipment = {
                "shipment_id": f"SH{number * per_day + i + 1:08d}",
                "created_at": f"{created.isoformat()}Z",
                "service": "express" if express else "standard",
                "origin_depot": origin,
                "destination_depot": destination,
                "route_id": f"{destination}-R{rng.randint(1, 3)}",
                "promised_date": (day + timedelta(days=1 if express else 3)).isoformat(),
                "weight_kg": f"{rng.uniform(0.1, 30):.2f}",
                "version": 1,
            }
            # Some shipments are registered a day after their first scans.
            arrives = day + timedelta(days=rng.random() < 0.02)
            deliver(shipments, shipment, arrives)
            if rng.random() < 0.02:  # corrected the next day, sometimes to another ship date
                moved = created - timedelta(days=rng.randint(0, 1))
                fix = {"weight_kg": f"{rng.uniform(0.1, 30):.2f}", "version": 2}
                fix["created_at"] = f"{moved.isoformat()}Z"
                deliver(shipments, {**shipment, **fix}, arrives + timedelta(days=1))

            at = created + timedelta(hours=rng.uniform(0.5, 6))
            scan(shipment, origin, "picked_up", at.replace(microsecond=0))
            at += timedelta(hours=rng.uniform(4, 14 if express else 40))
            scan(shipment, destination, "at_depot", at.replace(microsecond=0))
            while True:
                at += timedelta(hours=rng.uniform(2, 12))
                scan(shipment, destination, "out_for_delivery", at.replace(microsecond=0))
                at += timedelta(hours=rng.uniform(1, 6))
                if rng.random() < 0.9:
                    scan(shipment, destination, "delivered", at.replace(microsecond=0))
                    break
                scan(shipment, destination, "delivery_failed", at.replace(microsecond=0))
                at += timedelta(hours=12)

    files = {"raw/depots/depots.csv": _csv(("depot_id", "name", "region"), DEPOTS)}
    previous = None
    for day in shipments:
        good_shipment, good_scan = shipments[day][0], scans[day][0]
        bad_shipments = [
            {**good_shipment, "shipment_id": ""},
            {**good_shipment, "weight_kg": "-1.00"},
            {**good_shipment, "service": "teleport"},
            {**good_shipment, "destination_depot": "D99"},
            {**good_shipment, "promised_date": "soon"},
        ]
        bad_scans = [
            {**good_scan, "event_time": "2019-01-01T00:00:00Z"},
            {**good_scan, "event_time": "2099-01-01T00:00:00Z"},
            {**good_scan, "event_type": "lost"},
            {k: v for k, v in good_scan.items() if k != "shipment_id"},
        ]
        rows = [[r[f] for f in SHIPMENT_FIELDS] for r in shipments[day] + bad_shipments]
        lines = [json.dumps(r) for r in scans[day] + bad_scans] + ['{"scan_id": "cut off']
        content = ("\n".join(lines) + "\n").encode()
        files[f"raw/shipments/ingest_date={day}/shipments.csv"] = _csv(SHIPMENT_FIELDS, rows)
        files[f"raw/scans/ingest_date={day}/scans.json"] = content
        if previous and day == start + timedelta(days=2):
            files[f"raw/scans/ingest_date={day}/scans_resent.json"] = previous
        previous = content
    return files


def _csv(header, rows) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().encode()
