"""Synthetic, clearly-labelled sample data in the exact shape the City of Melbourne API returns.

Used only by the test-suite and the CI smoke build, so the whole pipeline
(ingest -> dbt -> dashboard) can be exercised without network access.
None of these numbers are real pedestrian counts.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import math
import random
import re
from urllib.parse import urlparse

from pipeline.ingest import COUNTS_DATASET, SENSORS_DATASET

N_SENSORS = 12
# Rough CBD bounding box so the map renders somewhere sensible.
LAT0, LON0 = -37.8136, 144.9631


def sample_sensors() -> list[dict]:
    rng = random.Random(7)
    rows = []
    for i in range(1, N_SENSORS + 1):
        rows.append(
            {
                "location_id": i,
                "sensor_description": f"SAMPLE sensor {i:02d}",
                "sensor_name": f"SMP{i:02d}_T",
                "installation_date": "2019-01-01",
                "note": "",
                "location_type": "Outdoor",
                "status": "A" if i != N_SENSORS else "I",
                "direction_1": "North",
                "direction_2": "South",
                "latitude": round(LAT0 + rng.uniform(-0.01, 0.01), 6),
                "longitude": round(LON0 + rng.uniform(-0.012, 0.012), 6),
            }
        )
    return rows


def _hour_shape(hour: int, weekend: bool) -> float:
    if weekend:
        return math.exp(-((hour - 14) ** 2) / 18)
    return 0.8 * math.exp(-((hour - 8.5) ** 2) / 2) + math.exp(-((hour - 12.5) ** 2) / 3) + 0.9 * math.exp(-((hour - 17.5) ** 2) / 2.5)


def sample_counts(start: dt.date, end: dt.date) -> list[dict]:
    rng = random.Random(42)
    scale = {i: rng.uniform(150, 1500) for i in range(1, N_SENSORS + 1)}
    rows, rid = [], 1
    day = start
    while day <= end:
        weekend = day.weekday() >= 5
        for loc in range(1, N_SENSORS + 1):
            if loc == N_SENSORS and day > end - dt.timedelta(days=10):
                continue  # an inactive sensor that stops reporting: exercises freshness checks
            for hour in range(24):
                total = max(0, int(scale[loc] * (_hour_shape(hour, weekend) + 0.03) * rng.uniform(0.85, 1.15)))
                d1 = int(total * rng.uniform(0.4, 0.6))
                rows.append(
                    {
                        "id": rid,
                        "location_id": loc,
                        "sensing_date": day.isoformat(),
                        "hourday": hour,
                        "direction_1": d1,
                        "direction_2": total - d1,
                        "pedestriancount": total,
                        "sensor_name": f"SMP{loc:02d}_T",
                    }
                )
                rid += 1
        day += dt.timedelta(days=1)
    return rows


def _to_csv(rows: list[dict], fields: list[str]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode()


class _Resp:
    def __init__(self, content: bytes):
        self.content = content
        self.status_code = 200

    def raise_for_status(self) -> None:
        return None


class FakeSession:
    """Stands in for requests.Session and answers the two export calls from sample data."""

    def __init__(self, counts: list[dict], sensors: list[dict]):
        self.counts = counts
        self.sensors = sensors
        self.headers: dict = {}
        self.calls: list[dict] = []

    def get(self, url: str, params: dict, timeout: int):
        self.calls.append({"url": url, **params})
        path = urlparse(url).path
        fields = params["select"].split(",")
        if f"/{SENSORS_DATASET}/" in path:
            return _Resp(_to_csv(self.sensors, fields))
        assert f"/{COUNTS_DATASET}/" in path
        lo, hi = _parse_window(params.get("where", ""))
        rows = [r for r in self.counts if lo <= r["sensing_date"] <= hi]
        return _Resp(_to_csv(rows, fields))


def _parse_window(where: str) -> tuple[str, str]:
    dates = re.findall(r"date'(\d{4}-\d{2}-\d{2})'", where)
    return dates[0], dates[1]
