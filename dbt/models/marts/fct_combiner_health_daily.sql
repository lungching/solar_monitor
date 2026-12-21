-- Combiner health per combiner box per day, for monitoring (decision 30): which combiners
-- were dead, off or down, by how much, and the modeled energy that cost. lost_kwh is the
-- combiner's share of the plant's modeled energy over usable intervals (its inverter's
-- share times its size_share), times the share of its DC that was missing, in intervals
-- its inverter was running (an off inverter's loss is the inverter's, not its combiners').

with lost as (
    select
        c.system_id,
        c.local_date,
        c.metric_id,
        sum(perf.modeled_ac_kw / p.inverter_count * 0.25 * c.size_share * c.lost_fraction)
            filter (where perf.is_usable and st.status <> 'off') as lost_kwh
    from {{ ref('int_combiner_health_daily') }} as c
    join {{ ref('int_inverter_status_15m') }} as st using (system_id, local_date, inverter)
    join {{ ref('fct_performance_15m') }} as perf using (system_id, interval_start_utc)
    join {{ ref('int_system_parameters') }} as p using (system_id)
    group by c.system_id, c.local_date, c.metric_id
)

select
    c.system_id,
    c.local_date,
    c.combiner,
    c.inverter,
    c.metric_id,
    c.day_status,
    c.level,
    c.level_source,
    c.lost_fraction,
    c.size_share,
    c.graded_intervals,
    lost.lost_kwh
from {{ ref('int_combiner_health_daily') }} as c
left join lost using (system_id, local_date, metric_id)
