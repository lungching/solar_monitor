-- One row per system per 15-minute interval: the roles pivoted to columns, plus sun
-- elevation. tracker_angle_deg is the median across a tracking plant's trackers. This is what the pvlib model reads, and the easiest table to eyeball.

{% set inputs = [
    ('poa_irradiance', 'poa_wm2'),
    ('ambient_temperature', 'ambient_c'),
    ('wind_speed', 'wind_ms'),
    ('module_temperature', 'module_temp_c'),
    ('inverter_ac_power', 'inverter_ac_kw'),
    ('meter_ac_power', 'meter_kw'),
    ('tracker_angle', 'tracker_angle_deg'),
] %}

with roles as (
    select * from {{ ref('int_role_15m') }}
)

select
    spine.system_id,
    spine.interval_start_utc,
    {{ utc_to_local('spine.interval_start_utc', 'sys.timezone') }} as interval_start_local,
    sun.solar_elevation_deg,
    sun.solar_zenith_deg,
    sun.solar_azimuth_deg,
    sun.solar_elevation_deg < {{ var('night_elevation_deg') }} as is_night,
    {% for role, column in inputs %}
    max(r.value) filter (where r.role = '{{ role }}') as {{ column }},
    coalesce(bool_or(r.is_complete) filter (where r.role = '{{ role }}'), false) as {{ column }}_complete,
    {% endfor %}
from {{ ref('stg_interval_spine_15m') }} as spine
join {{ ref('systems') }} as sys using (system_id)
left join {{ source('pvlib', 'solar_position') }} as sun using (system_id, interval_start_utc)
left join roles as r using (system_id, interval_start_utc)
group by all
