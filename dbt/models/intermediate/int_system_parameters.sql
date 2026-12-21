-- system_parameters pivoted to one row per system for the pvlib model asset (decision 11).
-- A parameter missing for a system is null here; the model asset refuses to run without it.

{% set parameters = [
    'dc_capacity_kw', 'ac_limit_kw', 'dc_losses_pct', 'eta_inv_nom', 'gamma_pdc',
    'sapm_a', 'sapm_b', 'sapm_delta_t', 'surface_tilt', 'surface_azimuth',
    'sensor_tilt', 'sensor_azimuth', 'albedo', 'inverter_count', 'strings_per_inverter',
    'axis_tilt', 'axis_azimuth', 'gcr', 'sensor_iam_correction', 'max_angle', 'backtrack',
] %}

select
    system_id,
    {% for p in parameters %}
    max(value) filter (where parameter = '{{ p }}') as {{ p }}{% if not loop.last %},{% endif %}
    {% endfor %}
from {{ ref('system_parameters') }}
group by system_id
