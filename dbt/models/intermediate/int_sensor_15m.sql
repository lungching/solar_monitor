-- Each sensor on the 15-minute grid, one row per sensor per interval. How a value is
-- made depends on the file's label convention (`sources` seed):
--
-- Averaged sensors (label start or end): the mean of the readings in the interval, with
-- valid readings counted against how many the file should deliver; the interval is
-- complete at var min_reading_fraction of them.
--   Night fill: 2107's logger drops many night irradiance rows, often 1 or 2 of an
--   interval's 3. When the sun is below var night_elevation_deg, a POA sensor's missing
--   readings count as 0 (sum over the number expected), and the interval is complete.
--   Only between the sensor's first and last reading: past the end of a file nothing is
--   filled. A missing reading in daylight stays missing.
--
-- Sampled sensors (label sample): instantaneous readings, interpolated in a straight line
-- to the interval midpoint, which is the line's average over the interval. Only rows on
-- the file's real update cadence (update_interval_minutes) count as samples: 2107's
-- weather repeats each hourly value at :15, :30 and :45. The interval is null when the
-- two neighbouring samples are more than var max_interpolation_gap_minutes apart.

-- CTEs used more than once are marked not materialized: DuckDB would otherwise hold
-- each whole in memory, and 9068's trackers alone are 30 million readings.
with measurements as not materialized (
    select m.*, src.update_interval_minutes
    from {{ ref('stg_measurements') }} as m
    join {{ ref('sources') }} as src using (system_id, source)
),

sensors as (
    select
        system_id, metric_id, role, status, source, sensor_type, unit,
        interval_minutes, update_interval_minutes, label_convention,
        time_bucket(interval 15 minute, min(interval_start_utc)) as first_interval,
        time_bucket(interval 15 minute, max(interval_start_utc)) as last_interval
    from measurements
    group by all
),

grid as not materialized (
    select
        s.*,
        spine.interval_start_utc,
        spine.interval_start_utc + interval 450 second as midpoint_utc
    from sensors as s
    join {{ ref('stg_interval_spine_15m') }} as spine using (system_id)
),

-- Averaged sensors ---------------------------------------------------------------------

readings as (
    select
        system_id,
        metric_id,
        time_bucket(interval 15 minute, interval_start_utc) as interval_start_utc,
        avg(value) as mean_value,
        sum(value) as sum_value,
        count(value) as n_valid,
        count(*) as n_rows
    from measurements
    where label_convention <> 'sample'
    group by all
),

averaged as (
    select
        g.*,
        r.mean_value,
        r.sum_value,
        coalesce(r.n_valid, 0) as n_valid,
        coalesce(r.n_rows, 0) as n_rows,
        15 // g.interval_minutes as n_expected,
        g.role = 'poa_irradiance'
            and sun.solar_elevation_deg < {{ var('night_elevation_deg') }}
            and g.interval_start_utc between g.first_interval and g.last_interval as is_night_rule
    from grid as g
    left join readings as r using (system_id, metric_id, interval_start_utc)
    left join {{ source('pvlib', 'solar_position') }} as sun using (system_id, interval_start_utc)
    where g.label_convention <> 'sample'
),

-- Sampled sensors ----------------------------------------------------------------------

samples as (
    select system_id, metric_id, interval_start_utc as sample_utc, value
    from measurements
    where label_convention = 'sample'
      and value is not null
      and (hour(measured_on_local) * 60 + minute(measured_on_local)) % update_interval_minutes = 0
),

sampled_grid as (
    select * from grid where label_convention = 'sample'
),

bracketed as (
    select
        g.*,
        before.sample_utc as before_utc,
        before.value as before_value,
        after.sample_utc as after_utc,
        after.value as after_value
    from sampled_grid as g
    asof left join samples as before
      on g.system_id = before.system_id
     and g.metric_id = before.metric_id
     and g.midpoint_utc >= before.sample_utc
    asof left join samples as after
      on g.system_id = after.system_id
     and g.metric_id = after.metric_id
     and g.midpoint_utc < after.sample_utc
),

interpolated as (
    select
        *,
        case
            when before_utc is null or after_utc is null then null
            when date_diff('second', before_utc, after_utc) > {{ var('max_interpolation_gap_minutes') }} * 60 then null
            else before_value + (after_value - before_value)
                * date_diff('second', before_utc, midpoint_utc)
                / date_diff('second', before_utc, after_utc)
        end as value
    from bracketed
)

select
    system_id,
    interval_start_utc,
    metric_id,
    role,
    status,
    source,
    sensor_type,
    unit,
    case
        when is_night_rule then coalesce(sum_value, 0) / n_expected
        else mean_value
    end as value,
    case
        when is_night_rule and n_valid < n_expected then 'night_fill'
        else 'mean'
    end as method,
    n_valid,
    n_rows,
    n_expected,
    is_night_rule and n_valid < n_expected as is_night_fill,
    is_night_rule or n_valid >= n_expected * {{ var('min_reading_fraction') }} as is_complete
from averaged

union all

select
    system_id,
    interval_start_utc,
    metric_id,
    role,
    status,
    source,
    sensor_type,
    unit,
    value,
    'interpolated' as method,
    (before_utc is not null)::int + (after_utc is not null)::int as n_valid,
    null as n_rows,
    2 as n_expected,
    false as is_night_fill,
    value is not null as is_complete
from interpolated
