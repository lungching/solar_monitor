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
        ) filter (where perf.is_usable) as lost_kwh
    from {{ ref('int_inverter_status_15m') }} as st
    join {{ ref('int_inverter_missing_dc_daily') }} as h using (system_id, metric_id, local_date)
    join {{ ref('fct_performance_15m') }} as perf using (system_id, interval_start_utc)
    join {{ ref('int_system_parameters') }} as p using (system_id)
    group by st.system_id, st.local_date, st.metric_id
)

select
    h.system_id,
    h.local_date,
    h.inverter,
    h.metric_id,
    -- int_inverter_health_daily can't see combiners, so a running inverter with one down
    -- reads as healthy there.
    case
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
    lost.lost_kwh
from {{ ref('int_inverter_health_daily') }} as h
join {{ ref('int_inverter_missing_dc_daily') }} as dc using (system_id, local_date, metric_id)
left join lost using (system_id, local_date, metric_id)
