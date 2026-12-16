-- primary, backup and excluded are choices, so each needs a note saying why.
select system_id, metric_id, role, status
from {{ ref('sensor_roles') }}
where status in ('primary', 'backup', 'excluded')
  and (note is null or trim(note) = '')
