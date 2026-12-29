select
    cast(location_id as integer)            as location_id,
    trim(sensor_description)                as sensor_description,
    trim(sensor_name)                       as sensor_name,
    try_cast(installation_date as date)     as installation_date,
    nullif(trim(note), '')                  as note,
    nullif(trim(location_type), '')         as location_type,
    case upper(trim(status))
        when 'A' then 'Active'
        when 'I' then 'Inactive'
        when 'R' then 'Removed'
        else 'Unknown'
    end                                     as sensor_status,
    nullif(trim(direction_1), '')           as direction_1_label,
    nullif(trim(direction_2), '')           as direction_2_label,
    cast(latitude as double)                as latitude,
    cast(longitude as double)               as longitude
from {{ source('city_of_melbourne', 'sensor_locations') }}
