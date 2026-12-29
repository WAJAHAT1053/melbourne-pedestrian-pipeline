-- Reconciliation: the daily mart must add up to exactly the hourly fact, nothing lost or double counted.
with hourly as (select sum(pedestrian_count) as total from {{ ref('fct_pedestrian_hourly') }}),
     daily  as (select sum(daily_footfall)  as total from {{ ref('fct_daily_sensor_footfall') }})
select hourly.total as hourly_total, daily.total as daily_total
from hourly, daily
where hourly.total <> daily.total
