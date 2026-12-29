-- Daily footfall per sensor, with how complete the day's data is.
-- The feed leaves out hours in which nobody was counted (explicit zeros are rare and overnight
-- hours have the fewest rows), so a missing overnight hour means zero, not an outage.
-- A day counts as complete when every daytime hour (08:00 to 19:59) has a reading.
select
    location_id,
    sensing_date,
    any_value(iso_day_of_week)                      as iso_day_of_week,
    any_value(is_weekend)                           as is_weekend,
    sum(pedestrian_count)                           as daily_footfall,
    count(*)                                        as hours_reported,
    count(*) filter (where hour_of_day between 8 and 19) = 12 as is_complete_day,
    arg_max(hour_of_day, pedestrian_count)          as peak_hour,
    max(pedestrian_count)                           as peak_hour_count,
    sum(case when pedestrian_count = 0 then 1 else 0 end) as zero_count_hours
from {{ ref('fct_pedestrian_hourly') }}
group by location_id, sensing_date
