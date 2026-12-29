-- The fact table should hold every staged reading once: no rows dropped by joins or duplicated.
select
    (select count(*) from {{ ref('stg_pedestrian_counts') }}) as staged_rows,
    (select count(*) from {{ ref('fct_pedestrian_hourly') }}) as fact_rows
where staged_rows <> fact_rows
