select *
from {{ ref('daily_weather') }}
where
    hourly_records < 1
    or hourly_records > 24
    or hourly_records is null