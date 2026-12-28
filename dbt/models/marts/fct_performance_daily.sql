-- Daily measured and modeled energy over the usable intervals, with how much of the
-- day's daylight was usable. performance_index = measured / modeled energy: 1.0 means
-- the plant made what the model expects from the irradiance and temperature it saw.
--
-- Hardware (decision 24): the modeled energy the plant lost to inverters switched off
-- and to strings down. hardware_adjusted_index = measured / modeled energy from the
-- strings that were working: it tests the model, while performance_index also includes
-- equipment failures. available_fraction is weighted by modeled energy.
-- Limits (decision 33): modules_off_kwh and power_limit_kwh are lost to inverters held below
-- what their panels could give, by a failed power module or by a cap on output.
-- Trackers: tracker_control_kwh is lost to the plant's median angle pointing away from
-- ideal; tracker_misalignment_kwh to single trackers pointing away from the median; row_shading_kwh is the expected loss to rows shading each other (part of the
-- model, not a fault).

select
    system_id,
    local_date,
    sum(measured_ac_kw * 0.25) filter (where is_usable) as measured_kwh,
    sum(modeled_ac_kw * 0.25) filter (where is_usable) as modeled_kwh,
    measured_kwh / nullif(modeled_kwh, 0) as performance_index,
    sum(modeled_ac_kw * inverters_off_fraction * 0.25) filter (where is_usable) as inverters_off_kwh,
    sum(modeled_ac_kw * strings_missing_fraction * 0.25) filter (where is_usable) as strings_missing_kwh,
    sum(modules_off_kw * 0.25) filter (where is_usable) as modules_off_kwh,
    sum(power_limit_kw * 0.25) filter (where is_usable) as power_limit_kwh,
    sum(tracker_control_kw * 0.25) filter (where is_usable) as tracker_control_kwh,
    sum(tracker_misalignment_kw * 0.25) filter (where is_usable) as tracker_misalignment_kwh,
    sum(row_shading_kw * 0.25) filter (where is_usable) as row_shading_kwh,
    sum(modeled_available_ac_kw * 0.25) filter (where is_usable) as modeled_available_kwh,
    modeled_available_kwh / nullif(modeled_kwh, 0) as available_fraction,
    measured_kwh / nullif(modeled_available_kwh, 0) as hardware_adjusted_index,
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
