-- Tracker health per tracker per day, for monitoring (decision 27): how long each tracker
-- pointed away from the plant, whether it was stuck or part of a block-wide event, and
-- what that cost. lost_kwh is the tracker's share of the plant's modeled energy at the
-- plant's angle over usable intervals, times the share of light its own angle lost
-- (1 - pvlib.tracker_irradiance_15m.irradiance_ratio). It can be negative: pointing less
-- steeply at low sun can dodge a neighbour's shade.
--
-- day_status, most serious first: stuck (stuck on its own at least once), misaligned
-- (misaligned on its own), block_event (off only together with most of its block, such
-- as a stow or block 1.1's offset), no_data (no reading in daylight at all), tracking,
-- not_expected.

with status as (
    select
        *,
        count(distinct metric_id) over (partition by system_id) as tracker_count
    from {{ ref('int_tracker_status_15m') }}
),

lost as (
    select
        st.system_id,
        st.metric_id,
        st.local_date,
        sum(perf.modeled_ac_kw_plant_angle / st.tracker_count * 0.25 * (1 - coalesce(ti.irradiance_ratio, 1)))
            filter (where perf.is_usable) as lost_kwh
    from status as st
    join {{ ref('fct_performance_15m') }} as perf using (system_id, interval_start_utc)
    left join {{ source('pvlib', 'tracker_irradiance_15m') }} as ti
        using (system_id, metric_id, interval_start_utc)
    group by st.system_id, st.metric_id, st.local_date
),

daily as (
    select
        system_id,
        local_date,
        metric_id,
        tracker,
        block,
        count(*) filter (where status <> 'not_expected') as daylight_intervals,
        count(*) filter (where status = 'tracking') as tracking_intervals,
        count(*) filter (where status = 'misaligned' and not is_block_event) as misaligned_intervals,
        count(*) filter (where status = 'stuck' and not is_block_event) as stuck_intervals,
        count(*) filter (where status in ('misaligned', 'stuck') and is_block_event) as block_event_intervals,
        count(*) filter (where status = 'no_data') as no_data_intervals,
        max(abs(deviation_deg)) filter (where status <> 'not_expected') as max_deviation_deg
    from status
    group by system_id, local_date, metric_id, tracker, block
)

select
    d.*,
    case
        when d.daylight_intervals = 0 then 'not_expected'
        when d.stuck_intervals > 0 then 'stuck'
        when d.misaligned_intervals > 0 then 'misaligned'
        when d.block_event_intervals > 0 then 'block_event'
        when d.no_data_intervals = d.daylight_intervals then 'no_data'
        else 'tracking'
    end as day_status,
    l.lost_kwh
from daily as d
left join lost as l using (system_id, metric_id, local_date)
