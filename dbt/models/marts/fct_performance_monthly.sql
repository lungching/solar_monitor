-- Monthly roll-up of fct_performance_daily.

select
    system_id,
    date_trunc('month', local_date) as month,
    sum(measured_kwh) as measured_kwh,
    sum(modeled_kwh) as modeled_kwh,
    sum(measured_kwh) / nullif(sum(modeled_kwh), 0) as performance_index,
    sum(inverters_off_kwh) as inverters_off_kwh,
    sum(strings_missing_kwh) as strings_missing_kwh,
    sum(modules_off_kwh) as modules_off_kwh,
    sum(power_limit_kwh) as power_limit_kwh,
    sum(tracker_control_kwh) as tracker_control_kwh,
    sum(tracker_misalignment_kwh) as tracker_misalignment_kwh,
    sum(row_shading_kwh) as row_shading_kwh,
    sum(modeled_available_kwh) as modeled_available_kwh,
    sum(modeled_available_kwh) / nullif(sum(modeled_kwh), 0) as available_fraction,
    sum(measured_kwh) / nullif(sum(modeled_available_kwh), 0) as hardware_adjusted_index,
    sum(poa_kwh_m2) as poa_kwh_m2,
    sum(usable_intervals) / nullif(sum(daylight_intervals), 0) as usable_fraction,
    count(*) as days
from {{ ref('fct_performance_daily') }}
group by all
