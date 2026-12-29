# Building the Power BI version

The pipeline already produces a free, always-on web dashboard (GitHub Pages). Many Melbourne
analyst roles ask for Power BI, so the same marts are exported as CSV every day in `exports/`,
ready for a Power BI report. Power BI Desktop is free and runs on Windows.

## 1. Connect to the data

Use the **Web** connector so the report picks up each daily commit:

1. Power BI Desktop → **Get data → Web**.
2. Paste the raw URL of each file, for example
   `https://raw.githubusercontent.com/<your-github-username>/melbourne-pedestrian-pipeline/main/exports/fct_daily_sensor_footfall.csv`
3. Load these tables: `fct_daily_sensor_footfall`, `dim_sensor`, `dim_date`, `mart_hourly_profile`,
   `mart_sensor_health`, `mart_daily_anomalies`.

(Working offline? **Get data → Text/CSV** on the files in `exports/` works the same.)

## 2. Model (star schema)

In **Model view**, create:

| From | To | Cardinality |
|---|---|---|
| `dim_sensor[location_id]` | `fct_daily_sensor_footfall[location_id]` | one to many |
| `dim_date[date_day]` | `fct_daily_sensor_footfall[sensing_date]` | one to many |
| `dim_sensor[location_id]` | `mart_sensor_health[location_id]` | one to one |

Mark `dim_date` as the date table (**Table tools → Mark as date table**, column `date_day`).

## 3. DAX measures

```DAX
Total Footfall = SUM ( fct_daily_sensor_footfall[daily_footfall] )

Complete-Day Footfall =
CALCULATE ( [Total Footfall], fct_daily_sensor_footfall[is_complete_day] = TRUE () )

Avg Daily Footfall = AVERAGEX ( VALUES ( dim_date[date_day] ), [Complete-Day Footfall] )

Footfall Same Day Last Week =
CALCULATE ( [Complete-Day Footfall], DATEADD ( dim_date[date_day], -7, DAY ) )

WoW % = DIVIDE ( [Complete-Day Footfall] - [Footfall Same Day Last Week], [Footfall Same Day Last Week] )

Footfall 7-Day Avg =
AVERAGEX (
    DATESINPERIOD ( dim_date[date_day], MAX ( dim_date[date_day] ), -7, DAY ),
    [Complete-Day Footfall]
)

Healthy Sensors = CALCULATE ( COUNTROWS ( mart_sensor_health ), mart_sensor_health[health_status] = "Healthy" )
```

## 4. Report page (mirrors the web dashboard)

| Visual | Fields |
|---|---|
| Cards | `Complete-Day Footfall` (latest day), `Footfall 7-Day Avg`, `WoW %`, `Healthy Sensors` |
| Line chart | Axis `dim_date[date_day]`; values `Complete-Day Footfall`, `Footfall 7-Day Avg` |
| Matrix heatmap | Rows `mart_hourly_profile[day_short]` (sort by `dow`), columns `hour_of_day`, values `avg_city_footfall`, conditional formatting → background colour scale |
| Bar chart | Axis `dim_sensor[sensor_description]`, value `Avg Daily Footfall`, Top N filter = 10 |
| Map (or Azure Map) | Latitude/longitude from `dim_sensor`, size `Avg Daily Footfall`, legend `mart_sensor_health[health_status]` |
| Table | `mart_daily_anomalies` |
| Slicers | `dim_date[date_day]` (between), `dim_date[is_weekend]`, `dim_sensor[location_type]` |

## 5. Publish and refresh

**Publish** to the Power BI Service, then in the dataset settings turn on **Scheduled refresh** (daily,
after 07:00 Melbourne time so it follows the GitHub Actions run). Web sources on public URLs need no
gateway. Take a screenshot of the finished report for the README and your portfolio.
