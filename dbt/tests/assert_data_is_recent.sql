{{ config(severity = 'warn') }}
-- Warn when the newest reading is more than 45 days old: the source may have stopped publishing.
select max(sensing_date) as latest_reading
from {{ ref('stg_pedestrian_counts') }}
having max(sensing_date) < current_date - interval 45 day
