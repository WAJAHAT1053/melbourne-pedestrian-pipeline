-- Typical hour-by-hour footfall for each day of the week over the recent window:
-- the average, across days, of the city-wide total for that hour.
with recent as (
    select *
    from {{ ref('fct_pedestrian_hourly') }}
    where sensing_date > (select max(sensing_date) from {{ ref('fct_pedestrian_hourly') }})
                         - interval {{ var('recent_days') }} day
),

city_hour as (
    select sensing_date, iso_day_of_week, hour_of_day, sum(pedestrian_count) as city_count
    from recent
    group by all
)

select
    iso_day_of_week,
    case iso_day_of_week when 1 then 'Mon' when 2 then 'Tue' when 3 then 'Wed' when 4 then 'Thu'
                         when 5 then 'Fri' when 6 then 'Sat' else 'Sun' end as day_short,
    hour_of_day,
    round(avg(city_count))  as avg_city_footfall,
    count(*)                as days_observed
from city_hour
group by all
order by iso_day_of_week, hour_of_day
