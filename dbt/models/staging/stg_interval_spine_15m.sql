-- Every 15-minute interval from each system's first to last reading, so a missing
-- interval is an explicit row downstream instead of an absent one.

with bounds as (
    select
        system_id,
        time_bucket(interval 15 minute, min(interval_start_utc)) as first_interval,
        time_bucket(interval 15 minute, max(interval_start_utc)) as last_interval
    from {{ ref('stg_measurements') }}
    group by system_id
)

select
    system_id,
    unnest(generate_series(first_interval, last_interval, interval 15 minute)) as interval_start_utc
from bounds
