-- Inverter power modules per day, for monitoring (decision 33): which were off, and the
-- modeled energy that cost. A module's siblings carry its share until they reach their own
-- limit, so a module can be off all day and cost nothing. When it does cost, the loss is
-- split evenly among the modules that were off.
-- Off for fewer than var health_min_intervals intervals counts as healthy: modules drop
-- out for a few minutes on some days. A module that reported but had nothing to do all day,
-- because its whole inverter was off, is idle, which is not the same as no_data.

with lost as (
    select
        s.system_id,
        s.metric_id,
        s.interval_start_utc,
        l.lost_kw / count(*) over (partition by s.system_id, s.inverter, s.interval_start_utc) as lost_kw
    from {{ ref('int_module_status_15m') }} as s
    join {{ ref('fct_inverter_limits_15m') }} as l using (system_id, inverter, interval_start_utc)
    where s.status = 'off' and l.limit_cause = 'module_off'
)

select
    s.system_id,
    s.local_date,
    s.module,
    s.inverter,
    s.metric_id,
    count(*) filter (where s.status = 'off') as off_intervals,
    count(*) filter (where s.status in ('off', 'producing')) as expected_intervals,
    count(*) filter (where s.status = 'no_data') as no_data_intervals,
    case
        when expected_intervals = 0 and no_data_intervals >= count(*) / 2 then 'no_data'
        when expected_intervals = 0 then 'idle'
        when off_intervals = expected_intervals then 'off'
        when off_intervals >= {{ var('health_min_intervals') }} then 'partly_off'
        else 'healthy'
    end as day_status,
    coalesce(sum(lost.lost_kw * 0.25) filter (where perf.is_usable), 0) as lost_kwh
from {{ ref('int_module_status_15m') }} as s
join {{ ref('fct_performance_15m') }} as perf using (system_id, interval_start_utc)
left join lost using (system_id, metric_id, interval_start_utc)
group by all
