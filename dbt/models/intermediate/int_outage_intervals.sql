-- known_outages expanded to the 15-minute intervals and roles they touch. An outage
-- scoped to a metric affects that sensor's role; scoped to a source, every role fed by
-- that file; with neither, every role of the system. An interval counts when it overlaps
-- the outage window at all.

with sensors as (
    select distinct system_id, source, metric_id, role
    from {{ ref('int_sensor_15m') }}
),

outage_roles as (
    select distinct o.outage_id, o.system_id, o.action, o.start_utc, o.end_utc, s.role
    from {{ ref('stg_known_outages') }} as o
    join sensors as s
      on s.system_id = o.system_id
     and (o.metric_id is null or s.metric_id = o.metric_id)
     and (o.source is null or s.source = o.source)
)

select
    o.outage_id,
    o.system_id,
    spine.interval_start_utc,
    o.role,
    o.action
from outage_roles as o
join {{ ref('stg_interval_spine_15m') }} as spine
  on spine.system_id = o.system_id
 and spine.interval_start_utc < o.end_utc
 and spine.interval_start_utc + interval 15 minute > o.start_utc
