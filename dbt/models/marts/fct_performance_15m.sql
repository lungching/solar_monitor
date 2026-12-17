-- Measured inverter AC power against the pvlib model, per system and 15-minute interval.
-- An interval is usable for performance when the sun is at least
-- var min_performance_elevation_deg high, the model ran (all inputs
-- complete), the inverter sum is complete, and no known_outages window marked
-- exclude_from_performance or exclude_all touches a role the comparison uses.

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
    join {{ ref('int_system_parameters') }} as p using (system_id)
)

select
    *,
    exclusion_reason is null as is_usable,
    case when exclusion_reason is null then measured_ac_kw - modeled_ac_kw end as difference_kw
from joined
