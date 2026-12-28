-- One row per inverter power module per 15-minute interval (decision 33). A central
-- inverter such as 9068's is several identical modules in parallel; one can fail while the
-- rest carry on, and up to their limit they pick up its share.
--   off           at or below var module_off_max_kw while a sibling makes at least
--                 var module_min_peer_kw
--   producing     otherwise, while a sibling makes that much
--   not_expected  no sibling does (night, low sun, or the whole inverter off)
--   no_data       no complete reading

with modules as (
    select
        s.system_id,
        s.interval_start_utc,
        s.metric_id,
        split_part(m.metric_key, '_', 3) as module,
        'inverter_' || split_part(split_part(m.metric_key, '_', 3), '.', 1) as inverter,
        s.value as ac_kw,
        s.is_complete
    from {{ ref('int_sensor_15m') }} as s
    join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
    where s.role = 'module_ac_power'
),

peers as (
    select
        *,
        max(ac_kw) filter (where is_complete) over (
            partition by system_id, inverter, interval_start_utc
        ) as best_sibling_kw
    from modules
)

select
    p.system_id,
    p.interval_start_utc,
    cast(i.interval_start_local as date) as local_date,
    p.metric_id,
    p.module,
    p.inverter,
    p.ac_kw,
    case
        when not p.is_complete then 'no_data'
        when coalesce(p.best_sibling_kw, 0) < {{ var('module_min_peer_kw') }} then 'not_expected'
        when p.ac_kw <= {{ var('module_off_max_kw') }} then 'off'
        else 'producing'
    end as status
from peers as p
join {{ ref('int_model_inputs_15m') }} as i using (system_id, interval_start_utc)
