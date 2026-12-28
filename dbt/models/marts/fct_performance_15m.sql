-- Measured inverter AC power against the pvlib model, per system and 15-minute interval.
-- An interval is usable for performance when the sun is at least
-- var min_performance_elevation_deg high, the model ran (all inputs
-- complete), the inverter sum is complete, and no known_outages window marked
-- exclude_from_performance or exclude_all touches a role the comparison uses.
--
-- Hardware (decision 24): inverters_off_fraction and strings_missing_fraction are the
-- shares of the plant's strings lost to inverters switched off and to strings down
-- (int_inverter_status_15m, int_inverter_missing_dc_daily: counted strings for 2107,
-- combiner currents for 9068, decision 30). modeled_available_ac_kw scales
-- the model to the strings that were working, so measured against it tests the model
-- rather than the equipment. Scaling the plant-level AC output is an approximation when
-- the model clips: a working inverter still clips at its own share of ac_limit_kw.
--
-- Trackers (decisions 26, 27 and 29): modeled_ac_kw is the expected plant, every tracker
-- at the ideal angle with row shading. tracker_control_kw is what the plant's median angle
-- cost against ideal (plant-wide pointing, such as a controller clock);
-- tracker_misalignment_kw what single trackers cost against the median (negative when
-- pointing off happens to dodge shade); row_shading_kw what rows shading each other cost.
-- All are 0 for a fixed plant.
--
-- Output limits (decision 33): power_limit_kw and modules_off_kw are what inverters held
-- below their panels' output cost, from fct_inverter_limits_15m. available_fraction leaves
-- them out: it is about strings, and a limit takes nothing while the sun is low.
-- modeled_available_ac_kw starts from the measured tracker angles and takes off strings and
-- limits, so it reflects every hardware state the pipeline sees.

with inputs as (
    select * from {{ ref('int_model_inputs_15m') }}
),

model as (
    select * from {{ source('pvlib', 'modeled_output') }}
),

excluded as (
    select system_id, interval_start_utc, min(outage_id) as outage_id
    from {{ ref('int_outage_intervals') }}
    where action in ('exclude_from_performance', 'exclude_all')
      and role in ('poa_irradiance', 'ambient_temperature', 'wind_speed', 'module_temperature', 'inverter_ac_power')
    group by all
),

hardware as (
    select
        st.system_id,
        st.interval_start_utc,
        avg(case when st.status = 'off' then 1 else 0 end) as inverters_off_fraction,
        avg(case when st.status = 'off' then 0 else h.missing_dc_fraction end) as strings_missing_fraction
    from {{ ref('int_inverter_status_15m') }} as st
    join {{ ref('int_inverter_missing_dc_daily') }} as h using (system_id, metric_id, local_date)
    group by st.system_id, st.interval_start_utc
),

limits as (
    select
        system_id,
        interval_start_utc,
        coalesce(sum(lost_kw) filter (where limit_cause = 'power_limit'), 0) as power_limit_kw,
        coalesce(sum(lost_kw) filter (where limit_cause = 'module_off'), 0) as modules_off_kw
    from {{ ref('fct_inverter_limits_15m') }}
    group by all
),

joined as (
    select
        i.system_id,
        i.interval_start_utc,
        i.interval_start_local,
        cast(i.interval_start_local as date) as local_date,
        i.solar_elevation_deg,
        i.is_night,
        i.poa_wm2,
        m.poa_array_wm2,
        m.effective_irradiance_wm2,
        i.ambient_c,
        m.cell_temp_c,
        i.inverter_ac_kw as measured_ac_kw,
        m.modeled_dc_kw,
        m.modeled_ac_kw,
        m.modeled_ac_kw_sensor_plane,
        m.modeled_ac_kw_plant_angle,
        m.modeled_ac_kw_measured_angles,
        m.modeled_ac_kw_no_row_shading,
        m.modeled_ac_kw - m.modeled_ac_kw_plant_angle as tracker_control_kw,
        m.modeled_ac_kw_plant_angle - m.modeled_ac_kw_measured_angles as tracker_misalignment_kw,
        m.modeled_ac_kw_no_row_shading - m.modeled_ac_kw as row_shading_kw,
        hw.inverters_off_fraction,
        hw.strings_missing_fraction,
        1 - hw.inverters_off_fraction - hw.strings_missing_fraction as available_fraction,
        m.modeled_ac_kw_measured_angles
            * (1 - hw.inverters_off_fraction - hw.strings_missing_fraction)
            - coalesce(lim.power_limit_kw, 0) - coalesce(lim.modules_off_kw, 0) as modeled_available_ac_kw,
        coalesce(lim.power_limit_kw, 0) as power_limit_kw,
        coalesce(lim.modules_off_kw, 0) as modules_off_kw,
        coalesce(m.is_modeled, false) as is_modeled,
        p.ac_limit_kw,
        m.modeled_ac_kw >= p.ac_limit_kw * 0.999 as is_modeled_clipping,
        e.outage_id as excluded_by_outage_id,
        case
            when i.is_night then 'night'
            when i.solar_elevation_deg < {{ var('min_performance_elevation_deg') }} then 'low_sun'
            when e.outage_id is not null then 'known_outage'
            when not coalesce(m.is_modeled, false) then 'model_inputs_incomplete'
            when not i.inverter_ac_kw_complete then 'measured_incomplete'
        end as exclusion_reason
    from inputs as i
    left join model as m using (system_id, interval_start_utc)
    left join excluded as e using (system_id, interval_start_utc)
    left join hardware as hw using (system_id, interval_start_utc)
    left join limits as lim using (system_id, interval_start_utc)
    join {{ ref('int_system_parameters') }} as p using (system_id)
)

select
    *,
    exclusion_reason is null as is_usable,
    case when exclusion_reason is null then measured_ac_kw - modeled_ac_kw end as difference_kw
from joined
