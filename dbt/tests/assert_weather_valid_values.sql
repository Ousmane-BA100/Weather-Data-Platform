select *
from {{ ref('stg_weather') }}
where
    temperature_c not between -90 and 60
    or humidity_pct not between 0 and 100
    or precipitation_mm < 0
    or wind_speed_kmh < 0