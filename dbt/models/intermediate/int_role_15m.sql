-- One value per system, interval and role, combining that role's sensors by status
-- (decision 11):
--   member             all members combine: summed for power roles, median otherwise.
--                      A sum is only reported when every member is complete, since a
--                      missing inverter would understate the total.
--   primary/reference  the sensor's own value
--   backup             used when no primary is complete
-- sensors_used and source_detail record what went into each value.

{% set summed_roles = ['inverter_ac_power'] %}

-- Used twice; not materialized, so each use streams (decision 27 added 224 trackers).
with sensors as not materialized (
    select * from {{ ref('int_sensor_15m') }}
),

members as (
    select
        system_id,
        interval_start_utc,
        role,
        count(*) as sensors_expected,
        count(*) filter (where is_complete) as sensors_used,
        case
            when role in ({{ "'" ~ summed_roles | join("', '") ~ "'" }})
                then case when bool_and(is_complete) then sum(value) end
            else median(value) filter (where is_complete)
        end as value,
        bool_or(is_night_fill) as any_night_fill
    from sensors
    where status = 'member'
    group by system_id, interval_start_utc, role
),

singles as (
    select
        *,
        case when status = 'backup' then 2 else 1 end as priority
    from sensors
    where status in ('primary', 'backup', 'reference')
),

picked as (
    select
        system_id,
        interval_start_utc,
        role,
        count(*) as sensors_expected,
        count(*) filter (where is_complete) as sensors_used,
        arg_min(value, priority) filter (where is_complete) as value,
        arg_min(metric_id, priority) filter (where is_complete) as metric_used,
        arg_min(status, priority) filter (where is_complete) as status_used,
        bool_or(is_night_fill) filter (where is_complete) as any_night_fill
    from singles
    group by system_id, interval_start_utc, role
)

select
    system_id,
    interval_start_utc,
    role,
    value,
    value is not null as is_complete,
    sensors_expected,
    sensors_used,
    coalesce(any_night_fill, false) as is_night_fill,
    sensors_used || ' of ' || sensors_expected || ' members' as source_detail
from members

union all

select
    system_id,
    interval_start_utc,
    role,
    value,
    value is not null as is_complete,
    sensors_expected,
    sensors_used,
    coalesce(any_night_fill, false) as is_night_fill,
    case
        when metric_used is null then 'no complete sensor'
        else status_used || ' ' || metric_used
    end as source_detail
from picked
