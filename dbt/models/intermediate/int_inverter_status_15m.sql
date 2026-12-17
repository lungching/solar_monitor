-- One row per inverter per 15-minute interval with what the inverter was doing
-- (decision 24). An inverter that is switched off reports exactly 0 kW, a true reading
-- of no output, so it stays a complete reading for the plant total and gets a status:
--   not_expected  sun down, POA below var inverter_expected_min_poa_wm2, POA missing,
--                 or the peers' median at or below var inverter_off_max_kw
--   off           reading at or below var inverter_off_max_kw while output is expected
--   producing     otherwise
--   no_data       no complete reading
-- is_graded_interval marks the bright, unclipped intervals int_inverter_health_daily
-- uses to count working strings.

with inverters as not materialized (
    select
        s.system_id,
        s.interval_start_utc,
        s.metric_id,
        split_part(m.metric_key, '_ac_power', 1) as inverter,
        s.value as ac_kw,
        s.is_complete
    from {{ ref('int_sensor_15m') }} as s
    join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
    where s.role = 'inverter_ac_power'
),

peers as (
    select
        system_id,
        interval_start_utc,
        median(ac_kw) filter (where is_complete) as peer_median_kw,
        max(ac_kw) filter (where is_complete) as peer_max_kw,
        bool_and(is_complete) as all_complete
    from inverters
    group by system_id, interval_start_utc
),

inputs as (
    select
        i.system_id,
        i.interval_start_utc,
        cast(i.interval_start_local as date) as local_date,
        i.is_night,
        i.poa_wm2,
        i.poa_wm2_complete,
        p.ac_limit_kw / p.inverter_count as inverter_limit_kw
    from {{ ref('int_model_inputs_15m') }} as i
    join {{ ref('int_system_parameters') }} as p using (system_id)
)

select
    inv.system_id,
    inv.interval_start_utc,
    i.local_date,
    inv.metric_id,
    inv.inverter,
    inv.ac_kw,
    i.poa_wm2,
    peers.peer_median_kw,
    case
        when not inv.is_complete then 'no_data'
        when i.is_night
          or not i.poa_wm2_complete
          or i.poa_wm2 < {{ var('inverter_expected_min_poa_wm2') }}
          or peers.peer_median_kw <= {{ var('inverter_off_max_kw') }} then 'not_expected'
        when inv.ac_kw <= {{ var('inverter_off_max_kw') }} then 'off'
        else 'producing'
    end as status,
    coalesce(
        i.poa_wm2_complete
        and i.poa_wm2 >= {{ var('health_min_poa_wm2') }}
        and peers.all_complete
        and peers.peer_max_kw < i.inverter_limit_kw * 0.98,
        false
    ) as is_graded_interval
from inverters as inv
join inputs as i using (system_id, interval_start_utc)
join peers using (system_id, interval_start_utc)
