-- Monthly roll-up of fct_performance_daily.

select
    system_id,
    date_trunc('month', local_date) as month,
    sum(measured_kwh) as measured_kwh,
    sum(modeled_kwh) as modeled_kwh,
    sum(measured_kwh) / nullif(sum(modeled_kwh), 0) as performance_index,
    sum(poa_kwh_m2) as poa_kwh_m2,
    sum(usable_intervals) / nullif(sum(daylight_intervals), 0) as usable_fraction,
    count(*) as days
from {{ ref('fct_performance_daily') }}
group by all
