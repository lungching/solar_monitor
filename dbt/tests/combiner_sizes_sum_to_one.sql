-- An inverter's combiners, dead ones included, make up all of its DC, and each combiner
-- loses between none and all of its own (decision 30).
select system_id, local_date, inverter, sum(size_share) as total, min(lost_fraction) as min_lost, max(lost_fraction) as max_lost
from {{ ref('int_combiner_health_daily') }}
group by all
having abs(sum(size_share) - 1) > 1e-6 or min(lost_fraction) < 0 or max(lost_fraction) > 1
