import datetime as dt
from pathlib import Path

import duckdb
import pytest

from pipeline import ingest
from pipeline.sample import FakeSession, sample_counts, sample_sensors

START = dt.date(2026, 11, 20)
END = dt.date(2026, 12, 10)


def _count_rows(data_dir: Path) -> tuple[int, int]:
    glob = str(data_dir / "raw" / "pedestrian_counts" / "year_month=*" / "*.parquet")
    with duckdb.connect() as con:
        return con.execute(
            f"""select count(*), count(distinct (location_id, sensing_date, hourday))
                from read_parquet('{glob}')"""
        ).fetchone()


@pytest.fixture()
def lake(tmp_path):
    counts = sample_counts(START, END)
    session = FakeSession(counts, sample_sensors())
    first_half = END - dt.timedelta(days=7)
    ingest.run(tmp_path, since=START, session=session, today=first_half)
    return tmp_path, session, counts


def test_month_windows_split_on_calendar_months():
    windows = ingest.month_windows(dt.date(2026, 11, 20), dt.date(2027, 1, 5))
    assert windows == [
        (dt.date(2026, 11, 20), dt.date(2026, 11, 30)),
        (dt.date(2026, 12, 1), dt.date(2026, 12, 31)),
        (dt.date(2027, 1, 1), dt.date(2027, 1, 5)),
    ]


def test_backfill_lands_partitions_and_watermark(lake):
    data_dir, _, _ = lake
    assert ingest.high_water_mark(data_dir) == END - dt.timedelta(days=7)
    assert {p.name for p in (data_dir / "raw" / "pedestrian_counts").iterdir()} == {
        "year_month=2026-11",
        "year_month=2026-12",
    }
    total, distinct = _count_rows(data_dir)
    assert total == distinct > 0


def test_incremental_run_uses_lookback_and_never_duplicates(lake):
    data_dir, session, _ = lake
    result = ingest.run(data_dir, session=session, today=END, lookback_days=3)
    # requested window starts 3 days before the previous high-water mark
    assert result.window_start == END - dt.timedelta(days=10)
    assert result.window_end == END
    assert result.rows_updated == 0  # overlap rows were unchanged
    total, distinct = _count_rows(data_dir)
    assert total == distinct


def test_rerun_is_idempotent(lake):
    data_dir, session, _ = lake
    before = _count_rows(data_dir)
    result = ingest.run(data_dir, since=START, session=session, today=END - dt.timedelta(days=7))
    assert result.rows_inserted == 0
    assert _count_rows(data_dir) == before


def test_corrected_readings_overwrite_old_values(lake):
    data_dir, session, counts = lake
    target_day = (END - dt.timedelta(days=8)).isoformat()
    for row in counts:
        if row["sensing_date"] == target_day and row["location_id"] == 1:
            row["pedestriancount"] += 1000
    result = ingest.run(data_dir, session=session, today=END, lookback_days=3)
    assert result.rows_updated == 24  # one sensor-day of 24 hourly readings was corrected
    glob = str(data_dir / "raw" / "pedestrian_counts" / "year_month=*" / "*.parquet")
    with duckdb.connect() as con:
        n_big = con.execute(
            f"""select count(*) from read_parquet('{glob}')
                where location_id = 1 and sensing_date = date '{target_day}' and pedestriancount >= 1000"""
        ).fetchone()[0]
    assert n_big == 24


def test_load_log_records_every_run(lake):
    data_dir, session, _ = lake
    ingest.run(data_dir, session=session, today=END)
    lines = (data_dir / "load_log.csv").read_text().strip().splitlines()
    assert lines[0].startswith("run_at_utc")
    assert len(lines) == 3
