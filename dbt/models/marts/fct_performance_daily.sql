-- Daily measured and modeled energy over the usable intervals, with how much of the
-- day's daylight was usable. performance_index = measured / modeled energy: 1.0 means
-- the plant made what the model expects from the irradiance and temperature it saw.

select
    system_id,
    local_date,
    sum(measured_ac_kw * 0.25) filter (where is_usable) as measured_kwh,
    sum(modeled_ac_kw * 0.25) filter (where is_usable) as modeled_kwh,
    measured_kwh / nullif(modeled_kwh, 0) as performance_index,
    sum(poa_wm2 * 0.25 / 1000) filter (where is_usable) as poa_kwh_m2,
    count(*) filter (where not is_night) as daylight_intervals,
    count(*) filter (where is_usable) as usable_intervals,
    usable_intervals / nullif(daylight_intervals, 0) as usable_fraction,
    count(*) filter (where exclusion_reason = 'low_sun') as low_sun_intervals,
    count(*) filter (where exclusion_reason = 'known_outage') as outage_intervals,
    count(*) filter (where exclusion_reason = 'model_inputs_incomplete') as inputs_incomplete_intervals,
    count(*) filter (where exclusion_reason = 'measured_incomplete') as measured_incomplete_intervals
from {{ ref('fct_performance_15m') }}
group by all
