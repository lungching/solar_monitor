-- Every sensor named in sensor_roles exists in that system's metadata.
select r.system_id, r.metric_id
from {{ ref('sensor_roles') }} as r
left join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
where m.metric_id is null
