{% docs __overview__ %}
# Melbourne pedestrian footfall

Daily pipeline over the City of Melbourne Pedestrian Counting System.

**Flow:** City of Melbourne Open Data API → `pipeline/ingest.py` (incremental, month-partitioned Parquet)
→ DuckDB → dbt staging views → dbt marts → static dashboard.

- `staging` cleans and deduplicates the raw feeds.
- `fct_pedestrian_hourly` is the core fact, built incrementally.
- The `mart_*` models answer specific questions: city-wide trend, typical week, busiest sensors,
  sensor health and unusual days.
{% enddocs %}
