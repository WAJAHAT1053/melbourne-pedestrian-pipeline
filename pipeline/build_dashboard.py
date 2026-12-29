"""Build the static dashboard (site/index.html) and Power BI-ready CSV exports from the dbt marts.

    python -m pipeline.build_dashboard
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
TEMPLATE = ROOT / "dashboard" / "template.html"

QUERIES = {
    "city_daily": """
        select strftime(sensing_date, '%Y-%m-%d') as date, day_name, total_footfall,
               footfall_7d_avg, sensors_reporting, pct_change_vs_last_week
        from marts.mart_city_daily order by sensing_date
    """,
    "hourly_profile": """
        select iso_day_of_week as dow, day_short, hour_of_day as hour, avg_city_footfall as value
        from marts.mart_hourly_profile order by dow, hour
    """,
    "leaderboard": """
        select location_id, sensor_description as name, latitude as lat, longitude as lon,
               avg_daily_footfall, pct_change, footfall_rank
        from marts.mart_sensor_leaderboard order by footfall_rank
    """,
    "health": """
        select h.location_id, h.sensor_description as name, h.sensor_status, h.health_status,
               strftime(h.last_reading_date, '%Y-%m-%d') as last_reading_date,
               h.days_since_last_reading, h.completeness_pct, h.zero_hours_pct,
               s.latitude as lat, s.longitude as lon
        from marts.mart_sensor_health h join marts.dim_sensor s using (location_id)
        order by case h.health_status when 'Offline' then 0 when 'Degraded' then 1 else 2 end, h.location_id
    """,
    "anomalies": """
        select strftime(sensing_date, '%Y-%m-%d') as date, sensor_description as name,
               daily_footfall, baseline_mean, z_score, anomaly_type
        from marts.mart_daily_anomalies
        where sensing_date > (select max(sensing_date) from marts.mart_city_daily) - interval 28 day
        order by sensing_date desc, abs(z_score) desc
        limit 15
    """,
}

EXPORTS = [
    "fct_daily_sensor_footfall",
    "mart_city_daily",
    "mart_hourly_profile",
    "mart_sensor_leaderboard",
    "mart_sensor_health",
    "mart_daily_anomalies",
    "dim_sensor",
    "dim_date",
]


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict]:
    cur = con.execute(sql)
    cols = [c[0] for c in cur.description]
    out = []
    for row in cur.fetchall():
        rec = {}
        for k, v in zip(cols, row):
            if isinstance(v, float) and v != v:  # NaN
                v = None
            elif hasattr(v, "is_integer") and not isinstance(v, (int, float)):
                v = float(v)  # Decimal
            rec[k] = v
        out.append(rec)
    return out


def build(db_path: Path, out_dir: Path, export_dir: Path | None, sample: bool) -> dict:
    con = duckdb.connect(str(db_path), read_only=True)
    data = {name: _rows(con, sql) for name, sql in QUERIES.items()}
    stats = con.execute(
        """
        select count(*), count(distinct location_id), min(sensing_date), max(sensing_date),
               sum(pedestrian_count)
        from marts.fct_pedestrian_hourly
        """
    ).fetchone()
    data["meta"] = {
        "hourly_rows": stats[0],
        "sensors": stats[1],
        "first_date": stats[2].isoformat() if stats[2] else None,
        "last_date": stats[3].isoformat() if stats[3] else None,
        "total_pedestrians": int(stats[4] or 0),
        "built_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "sample": sample,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    html = TEMPLATE.read_text().replace("/*__DATA__*/{}", json.dumps(data, default=str))
    (out_dir / "index.html").write_text(html)

    # Real runs keep findings in docs/ (committed, linked from the README); sample runs stay in the site folder.
    write_findings(con, data, out_dir / "FINDINGS.md" if sample else ROOT / "docs" / "FINDINGS.md")

    if export_dir:
        export_dir.mkdir(parents=True, exist_ok=True)
        for table in EXPORTS:
            con.execute(f"copy marts.{table} to '{export_dir / (table + '.csv')}' (header, delimiter ',')")
    con.close()
    return data["meta"]


def write_findings(con: duckdb.DuckDBPyConnection, data: dict, path: Path) -> None:
    """Write the headline numbers as markdown, so the README's findings always match real output."""
    q = lambda sql: con.execute(sql).fetchone()  # noqa: E731
    wk = q("""select avg(total_footfall) filter (where not is_weekend),
                     avg(total_footfall) filter (where is_weekend)
              from marts.mart_city_daily""")
    peak_wd = q("""select hour_of_day, avg(avg_city_footfall) v from marts.mart_hourly_profile
                   where iso_day_of_week <= 5 group by 1 order by v desc limit 1""")
    peak_we = q("""select hour_of_day, avg(avg_city_footfall) v from marts.mart_hourly_profile
                   where iso_day_of_week >= 6 group by 1 order by v desc limit 1""")
    busiest = q("select sensor_description, avg_daily_footfall from marts.mart_sensor_leaderboard order by footfall_rank limit 1")
    riser = q("""select sensor_description, pct_change from marts.mart_sensor_leaderboard
                 where pct_change is not null order by pct_change desc limit 1""")
    faller = q("""select sensor_description, pct_change from marts.mart_sensor_leaderboard
                  where pct_change is not null order by pct_change asc limit 1""")
    health = q("""select count(*) filter (where health_status = 'Healthy'),
                         count(*) filter (where health_status = 'Degraded'),
                         count(*) filter (where health_status = 'Offline'), count(*)
                  from marts.mart_sensor_health""")
    incomplete = q("""select count(*) filter (where not is_complete_day), count(*)
                      from marts.fct_daily_sensor_footfall""")
    anomalies = q("select count(*) from marts.mart_daily_anomalies")[0]
    m = data["meta"]

    def n(v):
        return "n/a" if v is None else f"{round(v):,}"

    lines = [
        "# Findings",
        "",
        f"_Generated automatically by `pipeline/build_dashboard.py` on {m['built_at']} "
        f"from data covering {m['first_date']} to {m['last_date']}._",
        "",
    ]
    if m["sample"]:
        lines += ["> **SAMPLE DATA.** These figures come from synthetic test data, not real counts.", ""]
    lines += [
        f"- **Volume:** {m['hourly_rows']:,} hourly readings from {m['sensors']} sensors, "
        f"{m['total_pedestrians']:,} pedestrians counted in total.",
        f"- **Weekday vs weekend:** the CBD averages {n(wk[0])} pedestrians on a weekday and {n(wk[1])} on a weekend day"
        + (f" ({100 * (wk[1] - wk[0]) / wk[0]:+.0f}%)." if wk[0] and wk[1] else "."),
        f"- **Peak hour:** weekdays peak at {peak_wd[0]:02d}:00 and weekends at {peak_we[0]:02d}:00 (last 28 days)."
        if peak_wd and peak_we else "- **Peak hour:** not enough data yet.",
        f"- **Busiest location:** {busiest[0]}, about {n(busiest[1])} pedestrians a day over the last 28 days."
        if busiest else "",
        f"- **Biggest movers (28 days vs the 28 before):** {riser[0]} {riser[1]:+.1f}%, {faller[0]} {faller[1]:+.1f}%."
        if riser and faller else "",
        f"- **Sensor health:** {health[0]} healthy, {health[1]} degraded and {health[2]} offline out of {health[3]}.",
        f"- **Data quality:** {incomplete[0]:,} of {incomplete[1]:,} sensor-days "
        f"({100 * incomplete[0] / max(incomplete[1], 1):.1f}%) were missing daytime hours and were left out of city totals.",
        f"- **Unusual days:** {anomalies} sensor-days flagged as spikes or drops (at least 3 standard deviations and 50% away from the same weekday).",
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(line for line in lines if line is not None) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=os.environ.get("DUCKDB_PATH", "warehouse.duckdb"))
    parser.add_argument("--out", default="site")
    parser.add_argument("--exports", default="exports", help="Folder for Power BI CSV exports ('' to skip)")
    args = parser.parse_args()
    sample = "sample" in os.environ.get("PIPELINE_DATA_DIR", "")
    meta = build(Path(args.db), Path(args.out), Path(args.exports) if args.exports else None, sample)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
