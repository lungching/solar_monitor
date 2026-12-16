-- Every interval with complete model inputs has a modeled value, and no other does.
select system_id, interval_start_utc, is_modeled, modeled_ac_kw
from {{ ref('fct_performance_15m') }}
where is_modeled = (modeled_ac_kw is null)
