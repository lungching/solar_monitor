-- Working strings lie between 1 and the inverter's string count. An inverter that is off
-- is a status, not 0 strings.
select system_id, local_date, inverter, strings_producing, strings_per_inverter
from {{ ref('int_inverter_health_daily') }}
where strings_producing < 1 or strings_producing > strings_per_inverter
