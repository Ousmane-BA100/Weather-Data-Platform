select
    city,
    weather_date,
    count(*) as duplicate_count
from {{ ref('daily_weather') }}
group by
    city,
    weather_date
having count(*) > 1