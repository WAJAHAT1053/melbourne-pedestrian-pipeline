-- Flags sensor-days whose footfall is unusual for that sensor and weekday: at least 3 standard
-- deviations AND at least 50% away from the same weekday over the previous 8 weeks, on sensors that
-- usually see 500+ people a day. The double test keeps noise on quiet sensors out.
with base as (
    select
        location_id,
        sensing_date,
        iso_day_of_week,
        daily_footfall,
        avg(daily_footfall) over w   as baseline_mean,
        stddev_samp(daily_footfall) over w as baseline_std,
        count(*) over w              as baseline_days
    from {{ ref('fct_daily_sensor_footfall') }}
    where is_complete_day
    window w as (
        partition by location_id, iso_day_of_week
        order by sensing_date
        rows between 8 preceding and 1 preceding
    )
)

select
    b.location_id,
    s.sensor_description,
    b.sensing_date,
    b.daily_footfall,
    round(b.baseline_mean) as baseline_mean,
    round((b.daily_footfall - b.baseline_mean) / nullif(b.baseline_std, 0), 2) as z_score,
    round(100.0 * (b.daily_footfall - b.baseline_mean) / b.baseline_mean, 1)  as pct_vs_baseline,
    case
        when (b.daily_footfall - b.baseline_mean) / nullif(b.baseline_std, 0) >= 3 then 'Spike'
        when (b.daily_footfall - b.baseline_mean) / nullif(b.baseline_std, 0) <= -3 then 'Drop'
    end as anomaly_type
from base as b
join {{ ref('dim_sensor') }} as s using (location_id)
where b.baseline_days >= 6
  and b.baseline_mean >= 500
  and abs(b.daily_footfall - b.baseline_mean) >= 0.5 * b.baseline_mean
  and abs((b.daily_footfall - b.baseline_mean) / nullif(b.baseline_std, 0)) >= 3
