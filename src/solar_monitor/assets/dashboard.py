"""Small Parquet extracts of the marts for the Streamlit dashboard (dashboard/app.py).

The dashboard reads only these files, never the warehouse: DuckDB allows one writing
process, so an open dashboard could otherwise block a pipeline run. Daily grain keeps
them small enough to publish next to the app.
"""

import dagster as dg
import duckdb

from solar_monitor import config

EXTRACTS = {
    "systems": """
        select s.system_id, s.name, s.location, s.mount_type, p.dc_capacity_kw, p.ac_limit_kw
        from seeds.systems as s
        join intermediate.int_system_parameters as p using (system_id)
        order by s.system_id
    """,
    # A failed inverter module is the same kind of fault as an inverter off, one size down.
    "performance_daily": """
        select * replace (inverters_off_kwh + modules_off_kwh as inverters_off_kwh)
        from marts.fct_performance_daily
        order by system_id, local_date
    """,
    # One shape for inverters, their modules and combiners; trackers are separate.
    # fct_inverter_health_daily counts module and combiner losses in the inverter's lost_kwh; here each loss belongs to one unit,
    # so an inverter keeps only what it lost itself.
    "units_daily": """
        with combiners as (
            select system_id, local_date, inverter, sum(lost_kwh) as lost_kwh
            from marts.fct_combiner_health_daily
            group by all
        ),
        modules as (
            select system_id, local_date, inverter, sum(lost_kwh) as lost_kwh
            from marts.fct_module_health_daily
            group by all
        )
        select i.system_id, i.local_date, 'Inverter' as unit_type, i.inverter as unit, i.day_status,
               i.missing_dc_fraction as lost_fraction,
               i.lost_kwh - coalesce(c.lost_kwh, 0) - coalesce(m.lost_kwh, 0) as lost_kwh
        from marts.fct_inverter_health_daily as i
        left join combiners as c using (system_id, local_date, inverter)
        left join modules as m using (system_id, local_date, inverter)
        union all
        select system_id, local_date, 'Module', module, day_status, null, lost_kwh
        from marts.fct_module_health_daily
        union all
        select system_id, local_date, 'Combiner', combiner, day_status, lost_fraction, lost_kwh
        from marts.fct_combiner_health_daily
        order by system_id, unit_type, unit, local_date
    """,
    "trackers_daily": """
        select system_id, local_date, block, tracker, day_status, lost_kwh
        from marts.fct_tracker_health_daily
        order by system_id, tracker, local_date
    """,
    "reconciliation_daily": """
        select system_id, local_date, inverter_kwh, meter_kwh, inverter_to_meter_ratio
        from marts.fct_meter_reconciliation_daily
        where inverter_to_meter_ratio is not null
        order by system_id, local_date
    """,
    "annotations": """
        select system_id, source, start_local, end_local, action, note
        from staging.stg_known_outages
        order by system_id, start_local
    """,
}

MARTS = [
    "fct_performance_daily", "fct_inverter_health_daily", "fct_combiner_health_daily",
    "fct_module_health_daily",
    "fct_tracker_health_daily", "fct_meter_reconciliation_daily",
]


@dg.asset(
    key=dg.AssetKey(["dashboard", "extracts"]),
    deps=[
        *[dg.AssetKey(["marts", m]) for m in MARTS],
        dg.AssetKey(["seeds", "systems"]),
        dg.AssetKey(["intermediate", "int_system_parameters"]),
        dg.AssetKey(["staging", "stg_known_outages"]),
    ],
    group_name="dashboard",
    kinds={"python", "parquet"},
    description="Daily Parquet extracts of the marts, the only files the dashboard reads.",
)
def dashboard_extracts() -> dg.MaterializeResult:
    config.DASHBOARD_DIR.mkdir(parents=True, exist_ok=True)
    rows, size = {}, 0
    with duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True) as con:
        for name, query in EXTRACTS.items():
            path = config.DASHBOARD_DIR / f"{name}.parquet"
            # Write beside, then swap, so an open dashboard never reads half a file.
            partial = path.with_suffix(".partial")
            con.execute(f"copy ({query}) to '{partial}' (format parquet)")
            partial.replace(path)
            rows[name] = con.execute(f"select count(*) from read_parquet('{path}')").fetchone()[0]
            size += path.stat().st_size
    empty = [name for name, n in rows.items() if n == 0]
    if empty:
        raise dg.Failure(f"Empty dashboard extracts: {empty}")
    return dg.MaterializeResult(metadata={"rows": rows, "total_kb": round(size / 1024)})
