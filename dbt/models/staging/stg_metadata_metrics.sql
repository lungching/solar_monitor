-- One row per metric per system, from the flattened metadata.

{% for system_id in raw_system_ids() %}
select
    system_id,
    metric_id,
    metric_key,
    sensor_name,
    common_name as sensor_type,
    units,
    aggregation_type,
    source_type,
    calc_scale,
    calc_offset,
    offline
from {{ source('raw', system_id ~ '_metadata_metrics') }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
