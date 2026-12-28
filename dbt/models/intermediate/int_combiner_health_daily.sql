-- One row per combiner box per local day: how much of its DC was missing (decision 30).
--
-- A combiner joins about a hundred strings into one DC feed to its inverter. All of an
-- inverter's combiners sit on the same DC bus, so their currents share one voltage and
-- the current share is the power share. Each day, on the intervals where the combiner's
-- inverter is graded (producing, bright, unclipped, every inverter reporting; see
-- int_inverter_status_15m) and all of that inverter's combiners report:
--   1. amps_per_wm2: the combiner's current per unit of POA;
--   2. peer_relative: that against the median of all the plant's combiners that day,
--      which cancels heat, haze and soiling;
--   3. reference: the combiner's healthy size, the median peer_relative over its days
--      within var combiner_down_drop of its 90th percentile. A plain median would take a
--      months-long outage for normal (1.07 and 1.10 ran 10% low for ten months);
--   4. raw_level: peer_relative / reference;
--   5. level: raw_level against the median raw_level of the same inverter's live
--      combiners that day (inverter_shift). A shift the whole inverter shares, such as a
--      tracker block feeding it pointing off or inverter 1's unexplained spring dips, is
--      not a combiner fault. Below 1 - combiner_down_drop the combiner is down and has
--      lost 1 - level of its DC; below var combiner_off_level it is off.
-- Days with fewer than var health_min_intervals graded intervals carry the last level
-- forward (level_source = 'carried'); before the first graded day, the combiner counts
-- as healthy.
--
-- A combiner whose reference is below var combiner_off_level never worked in the data
-- (dead; 9068's c2.01). Its own readings can't size it, so its share of the inverter
-- comes from the inverters' output: the inverters have the same number of strings, so
-- an inverter with a dead combiner delivers less AC per W/m2 than one without, after
-- scaling both to full health of their live combiners. The dead share is 1 minus the
-- median of that ratio over the days both are graded. Live combiners split the rest in
-- proportion to their reference.
--
-- size_share is the combiner's share of its inverter's DC; size_share x lost_fraction
-- summed over an inverter's combiners is the inverter's missing DC.

with combiners as (
    select
        s.system_id,
        s.interval_start_utc,
        s.metric_id,
        split_part(m.sensor_name, '_', 2) as combiner,
        -- 9068 names combiners <inverter>.<n>: 1.01 to 1.12 feed inverter_1.
        'inverter_' || split_part(split_part(m.sensor_name, '_', 2), '.', 1) as inverter,
        s.value as current_a,
        s.is_complete
    from {{ ref('int_sensor_15m') }} as s
    join {{ ref('stg_metadata_metrics') }} as m using (system_id, metric_id)
    where s.role = 'combiner_current'
),

intervals as (
    select
        c.*,
        st.local_date,
        st.status as inverter_status,
        st.poa_wm2,
        st.status = 'producing'
            and st.is_graded_interval
            and bool_and(c.is_complete) over (
                partition by c.system_id, c.inverter, c.interval_start_utc
            ) as is_graded
    from combiners as c
    join {{ ref('int_inverter_status_15m') }} as st
        on st.system_id = c.system_id
        and st.inverter = c.inverter
        and st.interval_start_utc = c.interval_start_utc
),

daily as (
    select
        system_id,
        local_date,
        metric_id,
        combiner,
        inverter,
        count(*) filter (where inverter_status in ('off', 'producing')) as expected_intervals,
        count(*) filter (where is_graded) as graded_intervals,
        sum(current_a) filter (where is_graded) / sum(poa_wm2) filter (where is_graded) as amps_per_wm2
    from intervals
    group by all
),

peer as (
    select
        *,
        case when graded_intervals >= {{ var('health_min_intervals') }} then amps_per_wm2 end
            / median(case when graded_intervals >= {{ var('health_min_intervals') }} then amps_per_wm2 end)
                over (partition by system_id, local_date) as peer_relative
    from daily
),

best as (
    select system_id, metric_id, quantile_cont(peer_relative, 0.9) as best_relative
    from peer
    group by all
),

reference as (
    select
        p.system_id,
        p.metric_id,
        median(p.peer_relative) filter (
            where p.peer_relative >= (1 - {{ var('combiner_down_drop') }}) * b.best_relative
        ) as reference
    from peer as p
    join best as b using (system_id, metric_id)
    group by all
),

raw as (
    select
        p.*,
        r.reference,
        coalesce(r.reference < {{ var('combiner_off_level') }}, false) as is_dead,
        p.peer_relative / r.reference as raw_level
    from peer as p
    join reference as r using (system_id, metric_id)
),

graded as (
    select
        *,
        median(case when not is_dead then raw_level end)
            over (partition by system_id, inverter, local_date) as inverter_shift,
        case
            when is_dead then 0
            else raw_level / median(case when not is_dead then raw_level end)
                over (partition by system_id, inverter, local_date)
        end as level_graded
    from raw
),

carried as (
    select
        *,
        coalesce(
            level_graded,
            last_value(level_graded ignore nulls) over (
                partition by system_id, metric_id order by local_date
                rows between unbounded preceding and current row
            ),
            case when is_dead then 0 else 1 end
        ) as level,
        case when level_graded is not null then 'graded' else 'carried' end as level_source
    from graded
),

lost as (
    select
        *,
        case
            when is_dead then 1
            when level < 1 - {{ var('combiner_down_drop') }} then 1 - greatest(level, 0)
            else 0
        end as lost_fraction
    from carried
),

-- Live combiners' availability per inverter-day, by reference size.
live_available as (
    select
        system_id,
        local_date,
        inverter,
        sum(reference * (1 - lost_fraction)) / sum(reference) as live_available_fraction
    from lost
    where not is_dead
    group by all
),

inverter_full as (
    select
        h.system_id,
        h.local_date,
        h.inverter,
        bool_or(l.is_dead) as has_dead,
        any_value(h.kw_per_wm2) / any_value(a.live_available_fraction) as full_kw_per_wm2
    from {{ ref('int_inverter_health_daily') }} as h
    join live_available as a using (system_id, local_date, inverter)
    join lost as l using (system_id, local_date, inverter)
    where h.graded_intervals >= {{ var('health_min_intervals') }}
      and h.day_status <> 'partly_off'
      -- A held inverter's output says nothing about how many panels it has (decision 33).
      and not exists (
          select 1 from {{ ref('int_inverter_limit_15m') }} as lim
          where lim.system_id = h.system_id and lim.local_date = h.local_date and lim.ceiling_kw is not null
      )
    group by all
),

dead_ratio as (
    select
        d.system_id,
        d.inverter,
        median(d.full_kw_per_wm2 / healthy.full_kw_per_wm2) as ratio_to_healthy
    from inverter_full as d
    join (
        select system_id, local_date, median(full_kw_per_wm2) as full_kw_per_wm2
        from inverter_full
        where not has_dead
        group by all
    ) as healthy using (system_id, local_date)
    where d.has_dead
    group by all
),

reference_by_combiner as (
    select distinct system_id, inverter, metric_id, is_dead, reference
    from lost
),

sizes as (
    select
        r.*,
        count(*) filter (where r.is_dead) over (partition by r.system_id, r.inverter) as dead_count,
        sum(r.reference) filter (where not r.is_dead) over (partition by r.system_id, r.inverter) as live_reference,
        dr.ratio_to_healthy
    from reference_by_combiner as r
    left join dead_ratio as dr using (system_id, inverter)
),

size_share as (
    select
        *,
        -- Null when an inverter has a dead combiner but no healthy inverter to compare.
        case when dead_count = 0 then 0 else 1 - ratio_to_healthy end as dead_share_of_inverter,
        case
            when is_dead then (case when dead_count = 0 then 0 else 1 - ratio_to_healthy end) / dead_count
            else reference / live_reference * (1 - case when dead_count = 0 then 0 else 1 - ratio_to_healthy end)
        end as size_share
    from sizes
)

select
    l.system_id,
    l.local_date,
    l.metric_id,
    l.combiner,
    l.inverter,
    case
        when l.expected_intervals = 0 then 'not_expected'
        when l.is_dead then 'dead'
        when l.level < {{ var('combiner_off_level') }} then 'off'
        when l.level < 1 - {{ var('combiner_down_drop') }} then 'down'
        else 'healthy'
    end as day_status,
    l.level,
    l.level_source,
    l.lost_fraction,
    sz.size_share,
    sz.size_share * l.lost_fraction as inverter_missing_fraction,
    sz.dead_share_of_inverter,
    l.reference,
    l.expected_intervals,
    l.graded_intervals,
    l.amps_per_wm2,
    l.peer_relative,
    l.raw_level,
    l.inverter_shift
from lost as l
join size_share as sz using (system_id, metric_id)
