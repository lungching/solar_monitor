-- Inverter health per inverter per day, for monitoring (decision 24): which inverters
-- were off, which were missing strings, and the modeled energy that cost. lost_kwh is
-- the inverter's share of the plant's modeled energy over usable intervals, times the
-- share of its DC not working (all of it in intervals it was off; missing strings or
-- combiners otherwise, int_inverter_missing_dc_daily).

with lost as (
    select
        st.system_id,
        st.local_date,
        st.metric_id,
        sum(
            perf.modeled_ac_kw / p.inverter_count * 0.25
            * case
                when st.status = 'off' then 1
                else h.missing_dc_fraction
            end
        ) filter (where perf.is_usable)
        + coalesce(sum(lim.lost_kw * 0.25) filter (where perf.is_usable), 0) as lost_kwh,
        -- What held the inverter back that day, if anything did (at most one per day).
        max(lim.limit_cause) as limit_cause,
        max(lim.ceiling_kw) as ceiling_kw
    from {{ ref('int_inverter_status_15m') }} as st
    join {{ ref('int_inverter_missing_dc_daily') }} as h using (system_id, metric_id, local_date)
    join {{ ref('fct_performance_15m') }} as perf using (system_id, interval_start_utc)
    left join {{ ref('fct_inverter_limits_15m') }} as lim using (system_id, metric_id, interval_start_utc)
    join {{ ref('int_system_parameters') }} as p using (system_id)
    group by st.system_id, st.local_date, st.metric_id
),

-- A dim day doesn't show that a power limit ended: the plant just never reached it. So a
-- limit stays in force from the first day it is seen until the inverter goes more than
-- var limit_release_margin above the last ceiling.
days as (
    select
        st.system_id,
        st.metric_id,
        st.local_date,
        max(st.ac_kw) as highest_kw,
        max(l.ceiling_kw) filter (where l.limit_cause = 'power_limit') as seen_ceiling_kw
    from {{ ref('int_inverter_status_15m') }} as st
    left join {{ ref('int_inverter_limit_15m') }} as l using (system_id, metric_id, interval_start_utc)
    group by st.system_id, st.metric_id, st.local_date
),

last_ceiling as (
    select
        *,
        last_value(seen_ceiling_kw ignore nulls) over (
            partition by system_id, metric_id order by local_date
        ) as last_ceiling_kw
    from days
),

in_force as (
    select
        system_id,
        metric_id,
        local_date,
        last_ceiling_kw,
        coalesce(last_value(
            case
                when seen_ceiling_kw is not null then true
                when highest_kw > last_ceiling_kw * (1 + {{ var('limit_release_margin') }}) then false
            end ignore nulls
        ) over (partition by system_id, metric_id order by local_date), false) as is_power_limited
    from last_ceiling
)

select
    h.system_id,
    h.local_date,
    h.inverter,
    h.metric_id,
    -- int_inverter_health_daily can't see limits, modules or combiners, so a running
    -- inverter with one of those reads as healthy there.
    case
        when h.day_status = 'healthy' and f.is_power_limited then 'output_limited'
        when h.day_status = 'healthy' and lost.limit_cause = 'module_off' then 'module_down'
        when h.day_status = 'healthy' and dc.missing_dc_source = 'combiners' and dc.missing_dc_fraction > 0
            then 'combiners_down'
        else h.day_status
    end as day_status,
    h.strings_producing,
    h.strings_per_inverter,
    h.strings_source,
    h.off_intervals,
    h.expected_intervals,
    h.graded_intervals,
    h.level,
    dc.missing_dc_fraction,
    dc.missing_dc_source,
    case when f.is_power_limited then 'power_limit' else lost.limit_cause end as limit_cause,
    coalesce(lost.ceiling_kw, case when f.is_power_limited then f.last_ceiling_kw end) as ceiling_kw,
    lost.lost_kwh
from {{ ref('int_inverter_health_daily') }} as h
join {{ ref('int_inverter_missing_dc_daily') }} as dc using (system_id, local_date, metric_id)
left join lost using (system_id, local_date, metric_id)
left join in_force as f using (system_id, metric_id, local_date)
