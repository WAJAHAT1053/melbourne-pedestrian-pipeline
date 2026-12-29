-- Calendar spanning every date that has a reading.
with bounds as (
    select min(sensing_date) as first_day, max(sensing_date) as last_day
    from {{ ref('stg_pedestrian_counts') }}
),

spine as (
    select cast(unnest(generate_series(first_day, last_day, interval 1 day)) as date) as date_day
    from bounds
)

select
    date_day,
    year(date_day)                              as year,
    month(date_day)                             as month,
    strftime(date_day, '%Y-%m')                 as year_month,
    isodow(date_day)                            as iso_day_of_week,
    dayname(date_day)                           as day_name,
    isodow(date_day) in (6, 7)                  as is_weekend,
    date_trunc('week', date_day)::date          as week_start
from spine
