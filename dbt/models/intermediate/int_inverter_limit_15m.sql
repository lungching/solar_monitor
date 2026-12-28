-- One row per inverter per 15-minute interval: was something holding its output below what
-- its panels could give, how low, and why (decision 33). Only for systems with DC voltage
-- readings (role combiner_voltage).
--
-- Peer comparison (int_inverter_health_daily) can't see a limit that hits every inverter
-- at once. The DC voltage can: an inverter normally runs its panels at the voltage where
-- they give the most power, which depends mainly on their temperature. To make less, it
-- moves them to a higher voltage. Clouds, dirt and snow cut the output without raising it.
--   1. healthy_kw_per_wm2: the inverter's own 90th percentile of output per unit of POA;
--      output_share is an interval's output against it, a rough scale that needs no model;
--   2. normal voltage: a straight line in module temperature per inverter, fitted on
--      graded intervals with near-healthy output;
--   3. is_held: voltage above normal by var limit_min_voltage_rise, and by more the more
--      output is missing (snow raises the voltage a little and cuts the output a lot);
--   4. ceiling_kw: the day's median output while held, if there are enough held
--      intervals and they are flat. Null on days without a limit.
-- Some limits drift during the day (900 to 1,070 kW on 2024-09-13), so a limit is in force
-- (is_limited) up to the highest output seen while held; anything above that means it
-- wasn't on yet or had ended.
-- limit_cause: 'module_off' if any of the inverter's power modules was off during most
-- held intervals (the others can't carry full output), else 'power_limit'.

with volts as (
    select
        s.system_id,
        s.interval_start_utc,
        'inverter_' || split_part(split_part(m.sensor_name, '_', 2), '.', 1) as inverter,
        median(s.value) as dc_voltage
    from {{ ref('int_sensor_15m') }} as s
    join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
    where s.role = 'combiner_voltage' and s.is_complete
    group by all
),

modules as (
    select system_id, interval_start_utc, inverter, count(*) filter (where status = 'off') as modules_off
    from {{ ref('int_module_status_15m') }}
    group by all
),

inputs as (
    select
        st.system_id,
        st.interval_start_utc,
        st.local_date,
        st.metric_id,
        st.inverter,
        st.ac_kw,
        st.poa_wm2,
        st.status,
        st.is_graded_interval,
        i.module_temp_c,
        v.dc_voltage,
        coalesce(mo.modules_off, 0) as modules_off,
        p.ac_limit_kw / p.inverter_count as inverter_limit_kw
    from {{ ref('int_inverter_status_15m') }} as st
    join volts as v using (system_id, interval_start_utc, inverter)
    join {{ ref('int_model_inputs_15m') }} as i using (system_id, interval_start_utc)
    join {{ ref('int_system_parameters') }} as p using (system_id)
    left join modules as mo using (system_id, interval_start_utc, inverter)
),

scaled as (
    select
        *,
        ac_kw / nullif(poa_wm2 * quantile_cont(ac_kw / poa_wm2, 0.9) filter (where is_graded_interval and status = 'producing')
            over (partition by system_id, metric_id), 0) as output_share
    from inputs
),

voltage_line as (
    select
        system_id,
        metric_id,
        regr_slope(dc_voltage, module_temp_c) as slope,
        regr_intercept(dc_voltage, module_temp_c) as intercept
    from scaled
    where is_graded_interval and status = 'producing' and output_share >= 0.92
    group by all
),

held as (
    select
        s.*,
        s.dc_voltage / (l.intercept + l.slope * s.module_temp_c) - 1 as voltage_rise,
        coalesce(
            s.status = 'producing'
            and s.ac_kw < {{ var('limit_max_share_of_rating') }} * s.inverter_limit_kw
            and s.dc_voltage / (l.intercept + l.slope * s.module_temp_c) - 1
                >= {{ var('limit_min_voltage_rise') }}
                    + {{ var('limit_voltage_rise_per_loss') }} * greatest(1 - s.output_share, 0),
            false
        ) as is_held
    from scaled as s
    join voltage_line as l using (system_id, metric_id)
),

daily as (
    select
        system_id,
        metric_id,
        local_date,
        median(ac_kw) as ceiling_kw,
        max(ac_kw) as highest_held_kw,
        case when median(least(modules_off, 1)) >= 0.5 then 'module_off' else 'power_limit' end as limit_cause
    from held
    where is_held and poa_wm2 >= 200
    group by all
    having count(*) >= {{ var('limit_min_intervals') }}
       and quantile_cont(ac_kw, 0.9) - quantile_cont(ac_kw, 0.1)
            <= {{ var('limit_max_spread') }} * median(ac_kw)
)

select
    h.system_id,
    h.interval_start_utc,
    h.local_date,
    h.metric_id,
    h.inverter,
    h.dc_voltage,
    h.voltage_rise,
    h.output_share,
    h.modules_off,
    h.is_held,
    d.ceiling_kw,
    d.limit_cause,
    h.ac_kw,
    coalesce(h.status = 'producing' and h.ac_kw <= d.highest_held_kw * 1.01, false) as is_limited
from held as h
left join daily as d using (system_id, metric_id, local_date)
