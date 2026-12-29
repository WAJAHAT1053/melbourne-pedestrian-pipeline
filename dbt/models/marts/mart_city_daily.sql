-- City-wide daily footfall. Only complete sensor-days (every daytime hour reported) count toward the
-- total, so a sensor outage shows up as fewer sensors rather than a fake dip in footfall.
with daily as (
    select
        sensing_date,
        sum(daily_footfall)       as total_footfall,
        count(*)                  as sensors_reporting,
        avg(daily_footfall)       as avg_footfall_per_sensor
    from {{ ref('fct_daily_sensor_footfall') }}
    where is_complete_day
    group by sensing_date
)

select
    daily.sensing_date,
    d.day_name,
    d.is_weekend,
    daily.total_footfall,
    daily.sensors_reporting,
    round(daily.avg_footfall_per_sensor)            as avg_footfall_per_sensor,
    round(avg(daily.total_footfall) over (
        order by daily.sensing_date rows between 6 preceding and current row
    ))                                              as footfall_7d_avg,
    lag(daily.total_footfall, 7) over (order by daily.sensing_date) as footfall_same_day_last_week,
    round(100.0 * (daily.total_footfall - lag(daily.total_footfall, 7) over (order by daily.sensing_date))
          / nullif(lag(daily.total_footfall, 7) over (order by daily.sensing_date), 0), 1) as pct_change_vs_last_week
from daily
join {{ ref('dim_date') }} as d on d.date_day = daily.sensing_date
