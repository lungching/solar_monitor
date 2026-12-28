-- One row per inverter and interval in which something held its output below what its
-- panels could give (decision 33), with the power that cost: the inverter's share of the
-- modeled output with its working strings, above the ceiling (or above what it made, if a
-- drifting limit let it make more than the day's median ceiling). Zero when the panels
-- couldn't have reached the ceiling anyway.

select
    l.system_id,
    l.interval_start_utc,
    l.local_date,
    l.metric_id,
    l.inverter,
    l.limit_cause,
    l.ceiling_kw,
    l.dc_voltage,
    l.voltage_rise,
    greatest(
        coalesce(m.modeled_ac_kw_measured_angles, 0) / p.inverter_count * (1 - dc.missing_dc_fraction)
            - greatest(l.ceiling_kw, l.ac_kw),
        0
    ) as lost_kw
from {{ ref('int_inverter_limit_15m') }} as l
join {{ source('pvlib', 'modeled_output') }} as m using (system_id, interval_start_utc)
join {{ ref('int_inverter_missing_dc_daily') }} as dc using (system_id, metric_id, local_date)
join {{ ref('int_system_parameters') }} as p using (system_id)
where l.is_limited
