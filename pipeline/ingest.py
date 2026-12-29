"""Incremental extract-and-load for the City of Melbourne Pedestrian Counting System.

Pulls hourly pedestrian counts and sensor metadata from the City of Melbourne
Open Data portal (Opendatasoft Explore API v2.1) and lands them as
month-partitioned Parquet files. Each run:

1. reads the high-water mark (latest ``sensing_date`` already landed),
2. re-requests a short look-back window before it, so late or corrected
   readings are picked up,
3. upserts the result into the affected month partitions on the natural key
   (location_id, sensing_date, hourday), so re-running a day never duplicates it,
4. appends one row per run to ``load_log.csv`` for auditing.

Usage:
    python -m pipeline.ingest                 # incremental run
    python -m pipeline.ingest --since 2024-01-01   # backfill from a date
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import logging
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb
import requests

LOG = logging.getLogger("ingest")

API_BASE = "https://data.melbourne.vic.gov.au/api/explore/v2.1/catalog/datasets"
COUNTS_DATASET = "pedestrian-counting-system-monthly-counts-per-hour"
SENSORS_DATASET = "pedestrian-counting-system-sensor-locations"

COUNT_FIELDS = [
    "id",
    "location_id",
    "sensing_date",
    "hourday",
    "direction_1",
    "direction_2",
    "pedestriancount",
    "sensor_name",
]
SENSOR_FIELDS = [
    "location_id",
    "sensor_description",
    "sensor_name",
    "installation_date",
    "note",
    "location_type",
    "status",
    "direction_1",
    "direction_2",
    "latitude",
    "longitude",
]

NATURAL_KEY = ("location_id", "sensing_date", "hourday")
DEFAULT_BACKFILL_START = dt.date(2024, 1, 1)
DEFAULT_LOOKBACK_DAYS = 7


@dataclass
class LoadResult:
    window_start: dt.date
    window_end: dt.date | None
    rows_fetched: int
    rows_inserted: int
    rows_updated: int
    partitions_written: int


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
def _get(url: str, params: dict, session: requests.Session, retries: int = 4) -> bytes:
    """GET with exponential back-off on network errors and 429/5xx."""
    for attempt in range(retries + 1):
        try:
            resp = session.get(url, params=params, timeout=120)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"retryable status {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.content
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status is not None and status < 500 and status != 429:
                raise
            if attempt == retries:
                raise
            wait = 2**attempt
            LOG.warning("Request failed (%s); retrying in %ss", exc, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def fetch_csv(dataset: str, fields: list[str], where: str | None, session: requests.Session) -> bytes:
    """Use the export endpoint, which has no row cap (unlike /records)."""
    params = {"select": ",".join(fields), "delimiter": ","}
    if where:
        params["where"] = where
    return _get(f"{API_BASE}/{dataset}/exports/csv", params, session)


# --------------------------------------------------------------------------- #
# Lake helpers
# --------------------------------------------------------------------------- #
def counts_dir(data_dir: Path) -> Path:
    return data_dir / "raw" / "pedestrian_counts"


def high_water_mark(data_dir: Path) -> dt.date | None:
    files = list(counts_dir(data_dir).glob("year_month=*/*.parquet"))
    if not files:
        return None
    glob = str(counts_dir(data_dir) / "year_month=*" / "*.parquet")
    with duckdb.connect() as con:
        row = con.execute(f"select max(sensing_date) from read_parquet('{glob}')").fetchone()
    return row[0] if row else None


def _csv_to_relation(con: duckdb.DuckDBPyConnection, payload: bytes, name: str) -> int:
    """Load a CSV payload into a typed temp table and return its row count."""
    path = Path(tempfile.gettempdir()) / f"mpp_{os.getpid()}_{name}.csv"
    path.write_bytes(payload)
    con.execute(
        f"""
        create or replace temp table {name} as
        select
            cast(id as bigint)              as id,
            cast(location_id as integer)    as location_id,
            cast(sensing_date as date)      as sensing_date,
            cast(hourday as integer)        as hourday,
            cast(direction_1 as integer)    as direction_1,
            cast(direction_2 as integer)    as direction_2,
            cast(pedestriancount as integer) as pedestriancount,
            cast(sensor_name as varchar)    as sensor_name,
            current_timestamp               as _loaded_at
        from read_csv('{path}', header = true, all_varchar = true)
        """
    )
    path.unlink(missing_ok=True)
    return con.execute(f"select count(*) from {name}").fetchone()[0]


def upsert_counts(con: duckdb.DuckDBPyConnection, staged: str, data_dir: Path) -> tuple[int, int, int]:
    """Merge a staged table into month partitions. Returns (inserted, updated, partitions)."""
    months = [
        r[0]
        for r in con.execute(
            f"select distinct strftime(sensing_date, '%Y-%m') from {staged} order by 1"
        ).fetchall()
    ]
    inserted = updated = 0
    key = ", ".join(NATURAL_KEY)
    for month in months:
        part_dir = counts_dir(data_dir) / f"year_month={month}"
        part_dir.mkdir(parents=True, exist_ok=True)
        target = part_dir / "data.parquet"
        new = f"(select * from {staged} where strftime(sensing_date, '%Y-%m') = '{month}')"
        if target.exists():
            existing = f"read_parquet('{target}')"
            n_new_keys, n_changed = con.execute(
                f"""
                with n as (select * from {new}), e as (select * from {existing})
                select
                    count(*) filter (where e.location_id is null),
                    count(*) filter (where e.location_id is not null
                                     and (n.pedestriancount is distinct from e.pedestriancount
                                          or n.direction_1 is distinct from e.direction_1
                                          or n.direction_2 is distinct from e.direction_2))
                from n left join e using ({key})
                """
            ).fetchone()
            merged = f"""
                select * exclude (rn) from (
                    select *, row_number() over (partition by {key} order by _loaded_at desc, id desc) as rn
                    from (select * from {existing} union all by name select * from {new})
                ) where rn = 1
            """
        else:
            n_new_keys = con.execute(f"select count(distinct ({key})) from {new}").fetchone()[0]
            n_changed = 0
            merged = f"""
                select * exclude (rn) from (
                    select *, row_number() over (partition by {key} order by id desc) as rn from {new}
                ) where rn = 1
            """
        tmp_target = part_dir / "data.parquet.tmp"
        con.execute(f"copy ({merged} order by sensing_date, location_id, hourday) to '{tmp_target}' (format parquet, compression zstd)")
        os.replace(tmp_target, target)  # atomic swap, a failed run never leaves a half-written partition
        inserted += n_new_keys
        updated += n_changed
    return inserted, updated, len(months)


def load_sensors(con: duckdb.DuckDBPyConnection, payload: bytes, data_dir: Path) -> int:
    path = data_dir / "raw" / "sensor_locations.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    target = data_dir / "raw" / "sensor_locations.parquet"
    con.execute(
        f"""
        copy (
            select *, current_timestamp as _loaded_at
            from read_csv('{path}', header = true, all_varchar = true)
        ) to '{target}' (format parquet)
        """
    )
    path.unlink(missing_ok=True)
    return con.execute(f"select count(*) from read_parquet('{target}')").fetchone()[0]


def append_load_log(data_dir: Path, result: LoadResult, sensors: int) -> None:
    log_path = data_dir / "load_log.csv"
    is_new = not log_path.exists()
    with log_path.open("a", newline="") as fh:
        writer = csv.writer(fh)
        if is_new:
            writer.writerow(
                ["run_at_utc", "window_start", "window_end", "rows_fetched",
                 "rows_inserted", "rows_updated", "partitions_written", "sensors"]
            )
        writer.writerow(
            [
                dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                result.window_start.isoformat(),
                result.window_end.isoformat() if result.window_end else "",
                result.rows_fetched,
                result.rows_inserted,
                result.rows_updated,
                result.partitions_written,
                sensors,
            ]
        )


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def month_windows(start: dt.date, end: dt.date) -> list[tuple[dt.date, dt.date]]:
    """Split [start, end] into calendar-month chunks so a backfill stays memory-bounded."""
    windows = []
    cur = start
    while cur <= end:
        nxt = (cur.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
        windows.append((cur, min(end, nxt - dt.timedelta(days=1))))
        cur = nxt
    return windows


def run(data_dir: Path, since: dt.date | None = None, lookback_days: int = DEFAULT_LOOKBACK_DAYS,
        session: requests.Session | None = None, today: dt.date | None = None) -> LoadResult:
    session = session or requests.Session()
    session.headers.setdefault("User-Agent", "melbourne-pedestrian-pipeline/1.0")
    today = today or dt.date.today()
    hwm = high_water_mark(data_dir)
    if since is None:
        since = (hwm - dt.timedelta(days=lookback_days)) if hwm else DEFAULT_BACKFILL_START
    LOG.info("High-water mark: %s. Requesting sensing_date >= %s", hwm, since)

    con = duckdb.connect()
    fetched = inserted = updated = partitions = 0
    for i, (lo, hi) in enumerate(month_windows(since, today)):
        where = f"sensing_date >= date'{lo.isoformat()}' and sensing_date <= date'{hi.isoformat()}'"
        payload = fetch_csv(COUNTS_DATASET, COUNT_FIELDS, where, session)
        staged = f"staged_{i}"
        n = _csv_to_relation(con, payload, staged)
        LOG.info("  %s to %s: %s rows", lo, hi, n)
        if n:
            ins, upd, parts = upsert_counts(con, staged, data_dir)
            fetched += n
            inserted += ins
            updated += upd
            partitions += parts

    sensors = load_sensors(con, fetch_csv(SENSORS_DATASET, SENSOR_FIELDS, None, session), data_dir)
    result = LoadResult(since, high_water_mark(data_dir), fetched, inserted, updated, partitions)
    append_load_log(data_dir, result, sensors)
    LOG.info("Done: %s", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", default=os.environ.get("PIPELINE_DATA_DIR", "data"))
    parser.add_argument("--since", type=dt.date.fromisoformat, help="Backfill from this date (YYYY-MM-DD)")
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(Path(args.data_dir), since=args.since, lookback_days=args.lookback_days)


if __name__ == "__main__":
    main()
