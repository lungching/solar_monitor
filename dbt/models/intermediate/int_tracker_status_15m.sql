-- One row per tracker per 15-minute interval: where it pointed against the rest of the
-- plant (decision 27). The plant's angle is the median across trackers
-- (int_model_inputs_15m.tracker_angle_deg), which a few misbehaving trackers can't move.
--   not_expected  the sun is down
--   no_data       no complete reading (exactly 0.0 is a sentinel: no reading)
--   tracking      within var tracker_misaligned_deg of the plant
--   stuck         farther off, and it didn't move while the plant moved at least a degree
--   misaligned    farther off, and moving
-- is_block_event: at least var tracker_block_event_share of the tracker's block was
-- misaligned or stuck at once (block 1.1 ran about 14 degrees ahead from late March to
-- early June 2024), as opposed to a single tracker's fault.

with trackers as (
    select
        s.system_id,
        s.interval_start_utc,
        s.metric_id,
        split_part(m.sensor_name, '_', 2) as tracker,
        split_part(split_part(m.sensor_name, '_', 2), '-', 1) as block,
        s.value as angle_deg,
        s.is_complete
    from {{ ref('int_sensor_15m') }} as s
    join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
    where s.role = 'tracker_angle'
),

plant as (
    select
        system_id,
        interval_start_utc,
        cast(interval_start_local as date) as local_date,
        is_night,
        case when tracker_angle_deg_complete then tracker_angle_deg end as plant_angle_deg
    from {{ ref('int_model_inputs_15m') }}
),

joined as (
    select
        t.*,
        p.local_date,
        p.is_night,
        p.plant_angle_deg,
        t.angle_deg - p.plant_angle_deg as deviation_deg,
        t.angle_deg - lag(t.angle_deg) over w as moved_deg,
        p.plant_angle_deg - lag(p.plant_angle_deg) over w as plant_moved_deg
    from trackers as t
    join plant as p using (system_id, interval_start_utc)
    window w as (partition by t.system_id, t.metric_id order by t.interval_start_utc)
),

classified as (
    select
        *,
        case
            when is_night then 'not_expected'
            when not is_complete or plant_angle_deg is null then 'no_data'
            when abs(deviation_deg) <= {{ var('tracker_misaligned_deg') }} then 'tracking'
            when abs(moved_deg) < 0.1 and abs(plant_moved_deg) >= 1 then 'stuck'
            else 'misaligned'
        end as status
    from joined
)

select
    system_id,
    interval_start_utc,
    local_date,
    metric_id,
    tracker,
    block,
    angle_deg,
    plant_angle_deg,
    deviation_deg,
    status,
    avg(case when status in ('stuck', 'misaligned') then 1 else 0 end)
        over (partition by system_id, block, interval_start_utc)
        >= {{ var('tracker_block_event_share') }} as is_block_event
from classified
