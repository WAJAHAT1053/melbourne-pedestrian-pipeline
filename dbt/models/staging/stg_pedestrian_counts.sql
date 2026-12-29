-- One clean row per sensor per local hour. Removes duplicate readings (keeps the latest load)
-- and drops readings outside the valid 0-23 hour range.
with source as (
    select * from {{ source('city_of_melbourne', 'pedestrian_counts') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by location_id, sensing_date, hourday
            order by _loaded_at desc, id desc
        ) as row_rank
    from source
    where hourday between 0 and 23
)

select
    cast(location_id as integer)                                     as location_id,
    cast(sensing_date as date)                                       as sensing_date,
    cast(hourday as integer)                                         as hour_of_day,
    cast(sensing_date as timestamp) + to_hours(cast(hourday as integer)) as reading_hour_local,
    cast(coalesce(direction_1, 0) as integer)                        as direction_1_count,
    cast(coalesce(direction_2, 0) as integer)                        as direction_2_count,
    cast(pedestriancount as integer)                                 as pedestrian_count,
    sensor_name,
    _loaded_at                                                       as loaded_at
from ranked
where row_rank = 1
  and pedestriancount is not null
