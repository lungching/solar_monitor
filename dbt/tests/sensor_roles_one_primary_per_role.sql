-- A role picks one sensor first; two primaries would make the choice arbitrary.
select system_id, role, count(*) as primaries
from {{ ref('sensor_roles') }}
where status = 'primary'
group by system_id, role
having count(*) > 1
