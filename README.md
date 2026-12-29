# Melbourne Pedestrian Footfall Pipeline

An end-to-end, automated data pipeline over the **City of Melbourne Pedestrian Counting System**:
hourly counts from sensors across the CBD are pulled every morning, landed incrementally,
modelled and tested with **dbt** on **DuckDB**, and published as a live dashboard.

**Live dashboard:** `https://WAJAHAT1053.github.io/melbourne-pedestrian-pipeline/`
**Data model docs:** `https://WAJAHAT1053.github.io/melbourne-pedestrian-pipeline/docs/`
**Latest findings:** [docs/FINDINGS.md](docs/FINDINGS.md) (regenerated on every run)

It answers questions a city, a retailer or an events team would ask:

- How many people walked through the CBD yesterday, and how does that compare with the same day last week?
- When does the city walk? Which hours and weekdays are busiest?
- Which locations are busiest, and which are rising or falling?
- Which sensors are offline or sending bad data, and which days were genuinely unusual?

## Architecture

```mermaid
flowchart LR
    A["City of Melbourne Open Data<br/>Explore API v2.1<br/>(counts per hour + sensor locations)"]
    -->|"pipeline/ingest.py<br/>incremental, 7-day look-back,<br/>idempotent upsert"| B[("Parquet lake<br/>data/raw/<br/>partitioned by month")]
    B --> C[("DuckDB warehouse")]
    C --> D["dbt staging<br/>clean, dedupe, type"]
    D --> E["dbt marts<br/>fct_pedestrian_hourly (incremental)<br/>daily, profile, leaderboard,<br/>health, anomalies"]
    E --> F["Static dashboard<br/>GitHub Pages"]
    E --> G["CSV exports<br/>Power BI"]
    E --> H["FINDINGS.md"]
    S(["GitHub Actions<br/>daily 05:00 Melbourne"]) -.-> A
```

| Layer | Tool | Why this tool |
|---|---|---|
| Extract & load | Python, `requests`, DuckDB | The portal's export endpoint has no row cap, so one call per month backfills cleanly. DuckDB writes Parquet natively. |
| Storage | Parquet lake + DuckDB | Free, serverless and fast for analytics; the same SQL runs on Snowflake or BigQuery with a profile change. |
| Transform | dbt (dbt-duckdb) | Version-controlled SQL with tests, lineage and documentation, the industry standard for analytics engineering. |
| Orchestration | GitHub Actions (cron) | Free, no server to run, logs every run, and the repo shows the history of daily loads. |
| Dashboard | Static HTML + SVG + Leaflet, GitHub Pages | Opens for anyone with no login or licence. A Power BI version is described in [docs/POWER_BI.md](docs/POWER_BI.md). |

## How the incremental load works

1. Read the **high-water mark**: the latest `sensing_date` already landed.
2. Request everything from **7 days before** that mark, because the city back-fills and corrects recent readings.
3. **Upsert** into month partitions on the natural key `(location_id, sensing_date, hourday)`:
   corrected readings replace old values and nothing is ever duplicated. Partitions are written
   to a temp file and swapped in atomically, so a failed run cannot corrupt the lake.
4. Append a row to [`data/load_log.csv`](data/load_log.csv): window, rows fetched, inserted, updated.

Two things learned from the real feed and built into the models:

- **The city keeps a rolling window of about two years.** A backfill from 2024 returns data from late December 2024 onwards.
- **Hours with nobody counted are left out of the feed** rather than published as zero: explicit zeros are
  almost absent and overnight hours have the fewest rows. So a missing overnight hour is treated as zero, and
  a sensor-day only counts as complete when every daytime hour (08:00 to 19:59) has a reading.

Downstream, `fct_pedestrian_hourly` is a dbt **incremental** model (`delete+insert`) that reprocesses
only the same look-back window, with the warehouse cached between Actions runs.

## Data model

| Model | Grain | What it gives you |
|---|---|---|
| `stg_pedestrian_counts` | sensor × hour | Typed, deduplicated readings with a local timestamp |
| `stg_sensor_locations` | sensor | Metadata with status codes spelled out |
| `dim_sensor`, `dim_date` | sensor, day | Conformed dimensions; `is_reporting` flag |
| `fct_pedestrian_hourly` | sensor × hour | Core fact, incremental |
| `fct_daily_sensor_footfall` | sensor × day | Daily total, peak hour, daytime completeness |
| `mart_city_daily` | day | City-wide total from complete sensor-days, 7-day average, week-on-week change |
| `mart_hourly_profile` | weekday × hour | Typical week heatmap (last 28 days) |
| `mart_sensor_leaderboard` | sensor | Busiest locations and their 28-day change |
| `mart_sensor_health` | sensor | Healthy / Degraded / Offline, completeness, zero-count hours |
| `mart_daily_anomalies` | sensor × day | Spikes and drops: z-score of 3+ and a 50%+ change against the same weekday over 8 weeks |

## Data quality

- **48 dbt data tests** run on every build: uniqueness of every grain, not-null keys, referential
  integrity, value ranges (hours 0 to 23, coordinates inside Melbourne), accepted status values,
  and two reconciliation tests (daily totals equal hourly totals; the fact table holds every staged row once).
- **Warnings, not failures,** for things the source itself gets wrong: direction counts that do not
  add up to the total, and data older than 45 days.
- **Source freshness** check on every run.
- **6 pytest unit tests** cover the load logic: month windows, watermark, look-back, idempotent re-runs
  and corrected readings.
- **CI** runs the unit tests and a full `dbt build` on synthetic sample data for every push and pull request.

## Run it yourself

```bash
git clone https://github.com/WAJAHAT1053/melbourne-pedestrian-pipeline
cd melbourne-pedestrian-pipeline
python -m venv .venv && source .venv/bin/activate
make install
make all          # ingest from the live API, dbt build, dashboard, docs
open site/index.html
```

No network? `make demo` runs everything on synthetic sample data (clearly labelled as such).

Useful targets: `make backfill SINCE=2024-01-01`, `make test`, `make transform`.

## Set up the daily run on GitHub

1. Push this repo to GitHub.
2. **Settings → Pages → Source: GitHub Actions.**
3. **Actions → Daily pipeline → Run workflow** once, with `since` set to `2024-01-01`, to backfill
   (the source only keeps about two years, so this loads everything available).
4. From then on it runs every morning by itself and commits the new data, exports and findings.

## Repository layout

```
pipeline/ingest.py           incremental extract and load
pipeline/build_dashboard.py  dashboard, findings, Power BI exports
dashboard/template.html      the dashboard page
dbt/models/staging, marts    dbt models with schema tests and docs
dbt/tests                    reconciliation and quality tests
tests/                       pytest unit tests
.github/workflows            CI and the daily schedule
data/raw                     landed Parquet (committed by the daily run)
exports/                     CSVs for Power BI
docs/                        findings and the Power BI guide
```

## Data source and licence

City of Melbourne Open Data, Pedestrian Counting System: counts per hour and sensor locations.
Check the licence shown on the dataset's page on the City of Melbourne portal before reusing the data. Counts are recorded by automated sensors and can include gaps or errors; the
`mart_sensor_health` model exists to surface them.
