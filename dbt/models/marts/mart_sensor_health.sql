-- Data-quality view of the sensor network: is each sensor reporting, and how complete is it?
-- Completeness counts daytime hours (08:00 to 19:59) only, because the feed omits empty overnight hours.
-- Sensors listed in the metadata that never report in the loaded window are left out.
with bounds as (
    select max(sensing_date) as last_day from {{ ref('fct_pedestrian_hourly') }}
),

recent as (
    select
        h.location_id,
        count(*) filter (where h.hour_of_day between 8 and 19)   as hours_reported,
        sum(case when h.pedestrian_count = 0 then 1 else 0 end)   as zero_hours
    from {{ ref('fct_pedestrian_hourly') }} as h
    cross join bounds as b
    where h.sensing_date > b.last_day - interval {{ var('recent_days') }} day
    group by h.location_id
)

select
    s.location_id,
    s.sensor_description,
    s.sensor_status,
    s.last_reading_date,
    date_diff('day', s.last_reading_date, b.last_day)                     as days_since_last_reading,
    coalesce(r.hours_reported, 0)                                          as hours_reported_recent,
    round(100.0 * coalesce(r.hours_reported, 0) / ({{ var('recent_days') }} * 12), 1) as completeness_pct,
    round(100.0 * coalesce(r.zero_hours, 0) / nullif(r.hours_reported, 0), 1)       as zero_hours_pct,
    case
        when date_diff('day', s.last_reading_date, b.last_day) > 2 then 'Offline'
        when 100.0 * coalesce(r.hours_reported, 0) / ({{ var('recent_days') }} * 12) < 90
          or 100.0 * coalesce(r.zero_hours, 0) / nullif(r.hours_reported, 0) > 25 then 'Degraded'
        else 'Healthy'
    end                                                                    as health_status
from {{ ref('dim_sensor') }} as s
cross join bounds as b
left join recent as r using (location_id)
where s.last_reading_date is not null
