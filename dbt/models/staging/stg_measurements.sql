-- Every reading from every landed measurement file, one row per sensor per timestamp
-- (decision 16). The seed-driven cleaning rules are applied here, once:
--   1. unpivot each wide file and parse the metric ID from the column name (decision 8)
--   2. keep only sensors listed in sensor_roles, minus excluded ones
--   3. null placeholder codes listed in sentinel_values
--   4. convert to canonical units (degC, m/s, kW, W/m2)
--   5. clip slightly negative irradiance to 0
--   6. turn the local timestamp into the UTC start of the reading's interval, using the
--      file's label convention (decision 10); ambiguous and skipped DST times drop out
-- raw_value keeps the landed value, so every change is visible row by row.

with

{% for table in raw_measurement_tables() %}
file_{{ loop.index }} as (
    select
        {{ table.split('_')[0] }} as system_id,
        '{{ table.split('_', 1)[1] }}' as source,
        measured_on,
        column_name,
        raw_value
    from (select * from {{ source('raw', table) }})
    unpivot include nulls (raw_value for column_name in (columns(* exclude (measured_on))))
),
{% endfor %}

unpivoted as (
    {% for table in raw_measurement_tables() %}
    select * from file_{{ loop.index }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

roles as (
    select system_id, metric_id, role, status
    from {{ ref('sensor_roles') }}
    where status <> 'excluded'
),

metrics as (
    select system_id, metric_id, sensor_type, units
    from {{ ref('stg_metadata_metrics') }}
),

file_conventions as (
    select src.system_id, src.source, src.interval_minutes, src.label_convention, sys.timezone
    from {{ ref('sources') }} as src
    join {{ ref('systems') }} as sys using (system_id)
),

-- Convert each distinct timestamp once rather than once per sensor.
timestamps as (
    select
        t.system_id,
        t.source,
        t.measured_on,
        f.interval_minutes,
        f.label_convention,
        {{ local_to_utc('t.measured_on', 'f.timezone') }} as measured_on_utc
    from (select distinct system_id, source, measured_on from unpivoted) as t
    join file_conventions as f using (system_id, source)
),

readings as (
    select
        u.system_id,
        u.source,
        cast(regexp_extract(u.column_name, '_(\d+)$', 1) as integer) as metric_id,
        u.column_name,
        u.measured_on,
        u.raw_value
    from unpivoted as u
),

cleaned as (
    select
        r.system_id,
        r.source,
        r.metric_id,
        r.column_name,
        ro.role,
        ro.status,
        m.sensor_type,
        {{ to_canonical_unit('m.units') }} as unit,
        r.measured_on as measured_on_local,
        case t.label_convention
            when 'end' then t.measured_on_utc - to_minutes(t.interval_minutes)
            else t.measured_on_utc
        end as interval_start_utc,
        t.interval_minutes,
        t.label_convention,
        r.raw_value,
        exists (
            select 1
            from {{ ref('sentinel_values') }} as sv
            where sv.system_id = r.system_id
              and sv.sensor_type = m.sensor_type
              and abs(r.raw_value - sv.value) <= sv.tolerance
        ) as is_sentinel,
        {{ to_canonical_value('r.raw_value', 'm.units') }} as converted_value
    from readings as r
    join roles as ro using (system_id, metric_id)
    join metrics as m using (system_id, metric_id)
    join timestamps as t using (system_id, source, measured_on)
)

select
    system_id,
    source,
    metric_id,
    column_name,
    role,
    status,
    sensor_type,
    unit,
    measured_on_local,
    interval_start_utc,
    interval_minutes,
    label_convention,
    raw_value,
    case
        when is_sentinel then null
        when role = 'poa_irradiance'
             and converted_value < 0
             and converted_value >= {{ var('poa_negative_clip_min') }} then 0
        else converted_value
    end as value,
    case
        when is_sentinel then 'sentinel'
        when role = 'poa_irradiance'
             and converted_value < 0
             and converted_value >= {{ var('poa_negative_clip_min') }} then 'clipped_negative'
    end as qc_flag
from cleaned
-- Readings stamped in an ambiguous or skipped DST hour have no UTC time (decision 9).
where interval_start_utc is not null
