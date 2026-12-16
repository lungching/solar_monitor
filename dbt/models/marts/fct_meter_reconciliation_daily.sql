-- Daily energy from the inverter sum against the revenue meter, over the same intervals.
-- The inverters should read slightly higher: transformer and cable losses sit between
-- them and the meter. Intervals where either side is incomplete, or that fall in a
-- known_outages window marked exclude_from_reconciliation or exclude_all, are left out
-- and counted.

with inputs as (
    select * from {{ ref('int_model_inputs_15m') }}
),

excluded as (
    select distinct system_id, interval_start_utc
    from {{ ref('int_outage_intervals') }}
    where action in ('exclude_from_reconciliation', 'exclude_all')
      and role in ('inverter_ac_power', 'meter_ac_power')
),

flagged as (
    select
        i.*,
        cast(i.interval_start_local as date) as local_date,
        e.system_id is not null as is_excluded,
        i.inverter_ac_kw_complete and i.meter_kw_complete as both_complete
    from inputs as i
    left join excluded as e using (system_id, interval_start_utc)
)

select
    system_id,
    local_date,
    sum(inverter_ac_kw * 0.25) filter (where both_complete and not is_excluded) as inverter_kwh,
    sum(meter_kw * 0.25) filter (where both_complete and not is_excluded) as meter_kwh,
    inverter_kwh / nullif(meter_kwh, 0) as inverter_to_meter_ratio,
    count(*) filter (where both_complete and not is_excluded) as intervals_used,
    count(*) filter (where is_excluded) as intervals_excluded_outage,
    count(*) filter (where not both_complete and not is_excluded) as intervals_incomplete
from flagged
group by all
