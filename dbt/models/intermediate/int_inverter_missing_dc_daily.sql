-- One row per inverter per local day: the share of its DC that wasn't producing while
-- the inverter ran (decisions 24 and 30). Two sources, whichever the system has:
--   strings    2107: strings counted from the inverter's own output (int_inverter_health_daily)
--   combiners  9068: combiner currents (int_combiner_health_daily), weighted by size
-- An inverter with neither counts as complete (0). An inverter that is off loses
-- everything, which int_inverter_status_15m covers per interval, not this model.

with combiners as (
    select system_id, local_date, inverter, sum(inverter_missing_fraction) as missing_fraction
    from {{ ref('int_combiner_health_daily') }}
    group by all
)

select
    h.system_id,
    h.local_date,
    h.metric_id,
    h.inverter,
    coalesce(
        1 - h.strings_producing / h.strings_per_inverter,
        c.missing_fraction,
        0
    ) as missing_dc_fraction,
    case
        when h.strings_per_inverter is not null then 'strings'
        when c.missing_fraction is not null then 'combiners'
    end as missing_dc_source
from {{ ref('int_inverter_health_daily') }} as h
left join combiners as c using (system_id, local_date, inverter)
