-- One row per sensor: metadata plus when it first and last reported.
with activity as (
    select
        location_id,
        min(sensing_date)       as first_reading_date,
        max(sensing_date)       as last_reading_date,
        count(*)                as hourly_readings
    from {{ ref('stg_pedestrian_counts') }}
    group by location_id
),

latest_day as (
    select max(sensing_date) as dataset_last_date from {{ ref('stg_pedestrian_counts') }}
),

-- Sensors that appear in counts but are missing from the metadata feed still get a row.
all_ids as (
    select location_id from {{ ref('stg_sensor_locations') }}
    union
    select location_id from activity
)

select
    ids.location_id,
    coalesce(loc.sensor_description, 'Sensor ' || ids.location_id) as sensor_description,
    loc.sensor_name,
    loc.sensor_status,
    loc.location_type,
    loc.installation_date,
    loc.latitude,
    loc.longitude,
    act.first_reading_date,
    act.last_reading_date,
    coalesce(act.hourly_readings, 0) as hourly_readings,
    coalesce(act.last_reading_date >= latest_day.dataset_last_date - interval 2 day, false) as is_reporting
from all_ids as ids
left join {{ ref('stg_sensor_locations') }} as loc using (location_id)
left join activity as act using (location_id)
cross join latest_day
