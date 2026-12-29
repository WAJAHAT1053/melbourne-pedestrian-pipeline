{{ config(severity = 'warn') }}
-- The source publishes both directions and their total. Flag hours where they disagree.
select *
from {{ ref('stg_pedestrian_counts') }}
where direction_1_count + direction_2_count <> pedestrian_count
  and direction_1_count + direction_2_count > 0
