-- The median daily inverter-to-meter energy ratio sits in the expected band (vars
-- reconciliation_ratio_min/max): inverters slightly above the meter because of
-- transformer and cable losses. Days with little energy are left out of the median.
select system_id, median(inverter_to_meter_ratio) as median_ratio, count(*) as days
from {{ ref('fct_meter_reconciliation_daily') }}
where meter_kwh >= 100
group by system_id
having median(inverter_to_meter_ratio)
    not between {{ var('reconciliation_ratio_min') }} and {{ var('reconciliation_ratio_max') }}
