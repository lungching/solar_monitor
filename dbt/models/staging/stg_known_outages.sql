-- Annotated outages with their windows converted to UTC. Seed times are local; the
-- optional utc_offset_hours columns resolve the repeated fall-back hour (decision 11).
-- Windows include their start and exclude their end.

with outages as (
    select o.*, s.timezone
    from {{ ref('known_outages') }} as o
    join {{ ref('systems') }} as s using (system_id)
)

select
    outage_id,
    system_id,
    source,
    metric_id,
    action,
    note,
    start_local,
    end_local,
    case
        when start_utc_offset_hours is not null
            then start_local - to_minutes(cast(start_utc_offset_hours * 60 as integer))
        else {{ local_to_utc('start_local', 'timezone') }}
    end as start_utc,
    case
        when end_utc_offset_hours is not null
            then end_local - to_minutes(cast(end_utc_offset_hours * 60 as integer))
        else {{ local_to_utc('end_local', 'timezone') }}
    end as end_utc
from outages
