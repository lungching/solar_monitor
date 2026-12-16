-- Modeled AC power is never negative and never above the plant's AC limit.
select system_id, interval_start_utc, modeled_ac_kw, ac_limit_kw
from {{ ref('fct_performance_15m') }}
where modeled_ac_kw < 0 or modeled_ac_kw > ac_limit_kw * 1.0001
