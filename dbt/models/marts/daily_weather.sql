select
    city,
    (observed_at at time zone 'UTC')::date as weather_date,
    round(avg(temperature_c)::numeric, 2)
        as avg_temperature_c,
    round(sum(precipitation_mm)::numeric, 2)
        as total_precipitation_mm,
    round(avg(humidity_pct)::numeric, 2)
        as avg_humidity_pct,
    count(*) as hourly_records
from {{ ref('stg_weather') }}
group by
    city,
    (observed_at at time zone 'UTC')::date