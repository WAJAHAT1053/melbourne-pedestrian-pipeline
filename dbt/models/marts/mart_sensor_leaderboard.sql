-- Busiest sensors in the recent window, and how each moved against the window before it.
with bounds as (
    select max(sensing_date) as last_day from {{ ref('fct_daily_sensor_footfall') }}
),

windows as (
    select
        f.location_id,
        avg(f.daily_footfall) filter (
            where f.sensing_date > b.last_day - interval {{ var('recent_days') }} day
        ) as avg_daily_recent,
        avg(f.daily_footfall) filter (
            where f.sensing_date <= b.last_day - interval {{ var('recent_days') }} day
              and f.sensing_date > b.last_day - interval {{ 2 * var('recent_days') }} day
        ) as avg_daily_prior,
        count(*) filter (
            where f.sensing_date > b.last_day - interval {{ var('recent_days') }} day
        ) as days_recent
    from {{ ref('fct_daily_sensor_footfall') }} as f
    cross join bounds as b
    where f.is_complete_day
    group by f.location_id
)

select
    w.location_id,
    s.sensor_description,
    s.latitude,
    s.longitude,
    round(w.avg_daily_recent)  as avg_daily_footfall,
    round(w.avg_daily_prior)   as avg_daily_footfall_prior,
    round(100.0 * (w.avg_daily_recent - w.avg_daily_prior) / nullif(w.avg_daily_prior, 0), 1) as pct_change,
    w.days_recent,
    rank() over (order by w.avg_daily_recent desc) as footfall_rank
from windows as w
join {{ ref('dim_sensor') }} as s using (location_id)
where w.avg_daily_recent is not null
