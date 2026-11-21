select city, observed_at, temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh
from {{ source('raw', 'weather_observations') }}
where observed_at is not null
