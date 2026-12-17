-- One row per inverter per local day: was it off, and how many of its strings worked
-- (decision 24).
--
-- Strings can't be seen in a single reading: an inverter missing one of six strings
-- still reports a normal-looking 25 kW. So each day, on the graded intervals (bright,
-- every inverter reporting, none clipping; see int_inverter_status_15m):
--   1. kw_per_wm2: the inverter's energy per unit of POA, over intervals it produced;
--   2. peer_relative: that against the same day's var health_peer_quantile across
--      inverters, which cancels heat, haze and soiling that hit every inverter alike;
--   3. level: that against the inverter's own healthy value (var health_own_quantile of
--      its peer_relative over all days), which absorbs fixed differences in wiring;
--   4. strings_producing: level x strings_per_inverter, rounded, between 1 and the
--      string count. Losing a string costs one share; the levels cluster at sixths.
-- A day with fewer than var health_min_intervals graded intervals (cloudy, or the
-- inverter off) is not graded, and the last graded count carries forward
-- (strings_source = 'carried'); before the first graded day, all strings count.
-- A system without strings_per_inverter (9068) gets off / partly_off / healthy only:
-- strings_producing is null.

with status as (
    select * from {{ ref('int_inverter_status_15m') }}
),

daily as (
    select
        system_id,
        local_date,
        metric_id,
        inverter,
        count(*) filter (where status in ('off', 'producing')) as expected_intervals,
        count(*) filter (where status = 'off') as off_intervals,
        count(*) filter (where status = 'no_data') as no_data_intervals,
        count(*) filter (where is_graded_interval and status = 'producing') as graded_intervals,
        sum(ac_kw) filter (where is_graded_interval and status = 'producing')
            / sum(poa_wm2) filter (where is_graded_interval and status = 'producing') as kw_per_wm2
    from status
    group by system_id, local_date, metric_id, inverter
),

gradable as (
    select
        *,
        case when graded_intervals >= {{ var('health_min_intervals') }} then kw_per_wm2 end as graded_kw_per_wm2
    from daily
),

peer as (
    select
        *,
        graded_kw_per_wm2 / quantile_cont(graded_kw_per_wm2, {{ var('health_peer_quantile') }})
            over (partition by system_id, local_date) as peer_relative
    from gradable
),

own as (
    select
        *,
        peer_relative / quantile_cont(peer_relative, {{ var('health_own_quantile') }})
            over (partition by system_id, metric_id) as level
    from peer
),

counted as (
    select
        o.*,
        p.strings_per_inverter::int as strings_per_inverter,
        -- DuckDB's greatest() and least() skip nulls, so an ungraded day needs the case.
        case
            when o.level is not null and p.strings_per_inverter is not null
                then least(greatest(round(o.level * p.strings_per_inverter), 1), p.strings_per_inverter)::int
        end as strings_graded
    from own as o
    join {{ ref('int_system_parameters') }} as p using (system_id)
),

carried as (
    select
        *,
        coalesce(
            strings_graded,
            last_value(strings_graded ignore nulls) over (
                partition by system_id, metric_id order by local_date
                rows between unbounded preceding and current row
            ),
            strings_per_inverter
        ) as strings_producing,
        case
            when strings_per_inverter is null then null
            when strings_graded is not null then 'graded'
            else 'carried'
        end as strings_source
    from counted
)

select
    system_id,
    local_date,
    metric_id,
    inverter,
    case
        when expected_intervals = 0 then 'not_expected'
        when off_intervals = expected_intervals then 'off'
        when off_intervals > 0 then 'partly_off'
        when strings_producing < strings_per_inverter then 'strings_down'
        else 'healthy'
    end as day_status,
    strings_producing,
    strings_per_inverter,
    strings_source,
    expected_intervals,
    off_intervals,
    no_data_intervals,
    graded_intervals,
    kw_per_wm2,
    peer_relative,
    level
from carried
