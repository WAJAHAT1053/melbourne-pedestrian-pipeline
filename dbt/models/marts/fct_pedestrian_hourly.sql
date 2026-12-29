{{
    config(
        materialized = 'incremental',
        unique_key = ['location_id', 'reading_hour_local'],
        incremental_strategy = 'delete+insert',
        on_schema_change = 'fail'
    )
}}
-- Core fact: one row per sensor per hour. Incremental: each run only reprocesses the last
-- `lookback_days` of data, so late or corrected readings are replaced, not duplicated.
select
    c.location_id,
    c.sensing_date,
    c.hour_of_day,
    c.reading_hour_local,
    d.iso_day_of_week,
    d.is_weekend,
    c.direction_1_count,
    c.direction_2_count,
    c.pedestrian_count,
    c.loaded_at
from {{ ref('stg_pedestrian_counts') }} as c
join {{ ref('dim_date') }} as d on d.date_day = c.sensing_date

{% if is_incremental() %}
where c.sensing_date >= (
    select max(sensing_date) - interval {{ var('lookback_days') }} day from {{ this }}
)
{% endif %}
