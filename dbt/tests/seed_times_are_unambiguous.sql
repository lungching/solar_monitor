-- Seed timestamps are local clock time (decision 11). One in the skipped spring-forward
-- hour never happened; one in the repeated fall-back hour happened twice. Either needs
-- an explicit utc_offset_hours, or this test fails.
select outage_id, system_id, start_local, end_local
from {{ ref('stg_known_outages') }}
where start_utc is null or end_utc is null
