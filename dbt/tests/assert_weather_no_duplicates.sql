select
    city,
    observed_at,
    count(*) as duplicate_count
from {{ ref('stg_weather') }}
group by
    city,
    observed_at
having count(*) > 1