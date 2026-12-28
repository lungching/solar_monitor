"""Build docs/pipeline_flow/index.html, the interactive map of the pipeline.

Boxes and descriptions are written in template.html. Everything that could go stale is
read here: arrows from Dagster's asset graph, tests from the dbt manifest, row counts,
example rows and results from the warehouse. Run from the repo root after a pipeline run:

    uv run python docs/pipeline_flow/build.py
"""

import json
import re
from pathlib import Path

import duckdb
import pandas as pd

from solar_monitor import config
from solar_monitor.definitions import defs

HERE = Path(__file__).parent
SEEDS = ["systems", "sources", "system_parameters", "sensor_roles", "known_outages", "sentinel_values"]

con = duckdb.connect(str(config.WAREHOUSE_PATH), read_only=True)
manifest = json.loads((config.DBT_PROJECT_DIR / "target" / "manifest.json").read_text())


# --- arrows -----------------------------------------------------------------

def box(path) -> str:
    """The box an asset is drawn in: files, metadata and seeds share one each."""
    group, name = path[0], path[-1]
    if group == "oedi":
        return "oedi"
    if group == "raw":
        return "raw_metadata" if "metadata" in name else "raw_files"
    if group == "seeds":
        return "seeds"
    return "extracts" if group == "dashboard" else name


graph = defs.resolve_asset_graph()
edges = sorted({
    (box(parent.path), box(key.path))
    for key in graph.get_all_asset_keys()
    for parent in graph.get(key).parent_keys
    if box(parent.path) != box(key.path)
})
# The dashboard app is not a Dagster asset; it reads the extracts.
edges.append(("extracts", "app"))


# --- tests ------------------------------------------------------------------

def tests_for(*names) -> list[str]:
    labels = set()
    for node in manifest["nodes"].values():
        if node["resource_type"] != "test":
            continue
        if not {d.split(".")[-1] for d in node["depends_on"]["nodes"]} & set(names):
            continue
        meta = node.get("test_metadata") or {}
        if not meta:
            labels.add(node["name"].replace("_", " "))
            continue
        kwargs, label = meta.get("kwargs", {}), meta["name"].replace("_", " ")
        if meta["name"] == "unique_combination_of_columns":
            label = "unique: " + ", ".join(kwargs.get("combination_of_columns", []))
        elif kwargs.get("column_name"):
            label = f"{label}: {kwargs['column_name']}"
        labels.add(label)
    return sorted(labels)


# --- row counts and example rows ---------------------------------------------

def fmt(value) -> str:
    if pd.isna(value):
        return ""
    if isinstance(value, float):
        return f"{value:.3f}" if abs(value) < 10 else f"{value:.1f}"
    if isinstance(value, pd.Timestamp):
        return value.strftime("%Y-%m-%d" if value == value.normalize() else "%Y-%m-%d %H:%M")
    return str(value)


def sample(sql: str) -> dict:
    df = con.sql(sql).df()
    if df.empty:
        raise SystemExit(f"No example rows from: {sql}")
    return {"cols": list(df.columns), "rows": [[fmt(v) for v in row] for row in df.itertuples(index=False)]}


def by_system(relation: str) -> list:
    return [[int(s), int(n)] for s, n in con.sql(
        f"select system_id, count(*) from {relation} group by 1 order by 1").fetchall()]


def table(relation: str, sql: str) -> dict:
    counts = by_system(relation)
    return {
        "rows": sum(n for _, n in counts),
        "cols": len(con.sql(f"select * from {relation} limit 0").columns),
        "systems": counts,
        "sample": sample(sql),
        "tests": tests_for(relation.split(".")[-1]),
    }


def parquet(path) -> str:
    return f"read_parquet('{path}')"


data = {"edges": edges}

files = []
for f in config.SOURCE_FILES:
    relation = parquet(f.parquet_path)
    files.append([f"{f.system_id} {f.source}", con.sql(f"select count(*) from {relation}").fetchall()[0][0],
                  len(con.sql(f"select * from {relation} limit 0").columns)])
electrical = parquet(config.RAW_DIR / "2107_electrical.parquet")
data["raw_files"] = {
    "rows": sum(n for _, n, _ in files), "files": files,
    "sample": sample(f"""
        select measured_on, inv_01_ac_power_inv_149583, inv_02_ac_power_inv_149588 from {electrical}
        where measured_on between '2024-06-01 12:00' and '2024-06-01 12:10' order by 1"""),
}
metadata = " union all ".join(
    f"select {s} as system_id, metric_id, metric_key, units, aggregation_type "
    f"from {parquet(config.metadata_metrics_parquet(s))}" for s in config.SYSTEM_IDS)
data["raw_metadata"] = {
    "rows": con.sql(f"select count(*) from ({metadata})").fetchall()[0][0],
    "cols": len(con.sql(f"select * from {parquet(config.metadata_metrics_parquet(2107))} limit 0").columns),
    "sample": sample(f"select * from ({metadata}) where metric_id in (149574, 149583, 149726, 150143) order by metric_id"),
}
data["seeds"] = {
    "counts": {s: con.sql(f"select count(*) from seeds.{s}").fetchall()[0][0] for s in SEEDS},
    "sample": sample("""select system_id, metric_id, role, status, note from seeds.sensor_roles
                        where metric_id in (149574, 149726, 149724, 149730) order by 1, 2"""),
    "tests": tests_for(*SEEDS),
}

HOUR = "interval_start_utc = '2024-06-01 19:00'"
MODELS = {
    "staging.stg_metadata_metrics": "select system_id, metric_id, sensor_type, units, aggregation_type from {t} where metric_id in (149574, 149575, 149726, 150143) order by 2",
    "staging.stg_measurements": """
        (select system_id, metric_id, role, interval_start_utc, raw_value, value, unit, qc_flag from {t}
         where metric_id in (149574, 149575, 149583, 149726) and interval_start_utc = '2024-06-01 19:00' order by 2)
        union all
        (select system_id, metric_id, role, interval_start_utc, raw_value, value, unit, qc_flag from {t}
         where qc_flag = 'sentinel' and role = 'combiner_voltage' and interval_start_utc = '2024-06-01 08:00' order by metric_id limit 1)""",
    "staging.stg_known_outages": "select outage_id, system_id, source, action, start_local, start_utc, end_utc from {t} order by 1",
    "staging.stg_interval_spine_15m": "select * from {t} where interval_start_utc between '2024-06-01 19:00' and '2024-06-01 19:15' order by 1, 2",
    "pvlib.solar_position": f"select system_id, interval_start_utc, position_time_utc, solar_elevation_deg, solar_azimuth_deg from {{t}} where {HOUR} order by 1",
    "intermediate.int_sensor_15m": f"select system_id, metric_id, role, value, method, n_valid, n_expected from {{t}} where metric_id in (149574, 149575, 149726, 150143) and {HOUR} order by 2",
    "intermediate.int_role_15m": f"select system_id, role, value, sensors_used, sensors_expected, source_detail from {{t}} where {HOUR} and role in ('poa_irradiance', 'inverter_ac_power', 'module_temperature', 'tracker_angle') order by 1, 2",
    "intermediate.int_outage_intervals": "select * from {t} order by interval_start_utc limit 3",
    "intermediate.int_system_parameters": "select system_id, dc_capacity_kw, ac_limit_kw, dc_losses_pct, gamma_pdc, surface_tilt, max_angle, gcr from {t} order by 1",
    "intermediate.int_model_inputs_15m": f"select system_id, solar_elevation_deg, poa_wm2, ambient_c, module_temp_c, tracker_angle_deg, inverter_ac_kw from {{t}} where {HOUR} order by 1",
    "intermediate.int_module_status_15m": "select interval_start_utc, module, inverter, ac_kw, status from {t} where interval_start_utc = '2024-04-15 19:00' order by module limit 4",
    "intermediate.int_inverter_limit_15m": "select interval_start_utc, inverter, ac_kw, dc_voltage, voltage_rise, ceiling_kw, limit_cause from {t} where interval_start_utc = '2025-04-20 19:00' order by 2",
    "intermediate.int_inverter_status_15m": "select system_id, inverter, ac_kw, peer_median_kw, status from {t} where interval_start_utc = '2024-09-10 20:00' and inverter in ('inv_01', 'inv_14', 'inverter_1', 'inverter_2') order by 1, 2",
    "intermediate.int_tracker_status_15m": "select tracker, block, angle_deg, plant_angle_deg, deviation_deg, status from {t} where interval_start_utc = '2024-07-15 15:00' and tracker in ('1.1-203', '2.1-117', '2.2-146') order by 1",
    "intermediate.int_combiner_health_daily": "select local_date, combiner, day_status, level, lost_fraction, size_share from {t} where local_date = '2024-10-15' and combiner in ('1.08', '1.09', '2.01', '2.06') order by 2",
    "intermediate.int_inverter_health_daily": "select system_id, inverter, day_status, strings_producing, level from {t} where local_date = '2024-09-10' and inverter in ('inv_01', 'inv_05', 'inv_14', 'inverter_1') order by 1, 2",
    "intermediate.int_inverter_missing_dc_daily": "select system_id, local_date, inverter, missing_dc_fraction, missing_dc_source from {t} where local_date = '2024-09-10' and inverter in ('inv_01', 'inverter_1', 'inverter_2') order by 1, 3",
    "pvlib.modeled_output": f"select system_id, poa_array_wm2, effective_irradiance_wm2, cell_temp_c, modeled_dc_kw, modeled_ac_kw from {{t}} where {HOUR} order by 1",
    "pvlib.tracker_irradiance_15m": "select metric_id, interval_start_utc, angle_deg, plant_angle_deg, irradiance_ratio from {t} where interval_start_utc = '2024-04-20 15:00' order by 1 limit 3",
    "marts.fct_inverter_limits_15m": "select interval_start_utc, inverter, limit_cause, ceiling_kw, voltage_rise, lost_kw from {t} where interval_start_utc = '2025-04-20 19:00' order by 2",
    "marts.fct_performance_15m": f"select system_id, measured_ac_kw, modeled_ac_kw, modeled_available_ac_kw, is_usable from {{t}} where {HOUR} order by 1",
    "marts.fct_performance_daily": "select system_id, measured_kwh, modeled_kwh, performance_index, power_limit_kwh, hardware_adjusted_index from {t} where local_date in ('2024-04-12', '2025-04-10') and (system_id = 9068 or local_date < '2025-01-01') order by 1, local_date",
    "marts.fct_performance_monthly": "select system_id, strftime(month, '%b %Y') as month, performance_index, hardware_adjusted_index, usable_fraction from {t} where month in ('2024-04-01', '2025-04-01') order by system_id, {t}.month",
    "marts.fct_meter_reconciliation_daily": "select system_id, local_date, inverter_kwh, meter_kwh, inverter_to_meter_ratio from {t} where system_id = 2107 and local_date between '2024-06-01' and '2024-06-03' order by 2",
    "marts.fct_module_health_daily": "select local_date, module, inverter, day_status, off_intervals, lost_kwh from {t} where local_date = '2024-04-15' order by module limit 4",
    "marts.fct_inverter_health_daily": "select system_id, local_date, inverter, day_status, ceiling_kw, lost_kwh from {t} where (system_id = 9068 and local_date = '2025-04-20') or (local_date = '2024-09-10' and inverter in ('inv_05', 'inv_14')) order by 1, 3",
    "marts.fct_combiner_health_daily": "select local_date, combiner, day_status, level, lost_kwh from {t} where local_date = '2024-10-15' and combiner in ('1.08', '1.09', '2.01', '2.06') order by 2",
    "marts.fct_tracker_health_daily": "select local_date, tracker, block, day_status, max_deviation_deg, lost_kwh from {t} where local_date = '2024-07-15' and tracker in ('1.1-203', '2.1-117', '2.2-146') order by 2",
}
for relation, sql in MODELS.items():
    data[relation.split(".")[-1]] = table(relation, sql.replace("{t}", relation))

extracts = sorted(config.DASHBOARD_DIR.glob("*.parquet"))
data["extracts"] = {
    "counts": {p.stem: con.sql(f"select count(*) from {parquet(p)}").fetchall()[0][0] for p in extracts},
    "kb": round(sum(p.stat().st_size for p in extracts) / 1024),
    "sample": sample(f"""select local_date, unit_type, unit, day_status, lost_kwh
                         from {parquet(config.DASHBOARD_DIR / 'units_daily.parquet')}
                         where system_id = 9068 and local_date = '2025-04-20' and lost_kwh > 100 order by lost_kwh desc"""),
}

# --- results -----------------------------------------------------------------

data["months"] = [[int(s), m, round(a, 3), round(b, 3)] for s, m, a, b in con.sql("""
    select system_id, strftime(month, '%b %y'), performance_index, hardware_adjusted_index
    from marts.fct_performance_monthly where usable_fraction > 0.5 order by system_id, month""").fetchall()]
names = ["Strings and combiners down", "Inverters off", "Output held down", "All trackers off target",
         "Single trackers off target", "Inverter modules off"]
losses = con.sql("""
    select sum(strings_missing_kwh), sum(inverters_off_kwh), sum(power_limit_kwh), sum(tracker_control_kwh),
           sum(tracker_misalignment_kwh), sum(modules_off_kwh)
    from marts.fct_performance_daily where system_id = 9068""").fetchall()[0]
data["losses"] = sorted(([n, round(v / 1000, 1)] for n, v in zip(names, losses)), key=lambda r: -r[1])
data["totals"] = {
    "dbt_tests": sum(n["resource_type"] == "test" for n in manifest["nodes"].values()),
    "landing_checks": sum(k.asset_key.path[0] == "raw" for k in graph.asset_check_keys),
    "built": f"{pd.Timestamp(config.WAREHOUSE_PATH.stat().st_mtime, unit='s'):%-d %B %Y}",
}

# --- page --------------------------------------------------------------------

template = (HERE / "template.html").read_text()
drawn = set(re.findall(r"^  (\w+): \{lane:", template, re.M))
used = {name for edge in edges for name in edge}
if drawn != used:
    raise SystemExit(f"template.html is out of date. Not drawn: {used - drawn}. Not in the graph: {drawn - used}.")
payload = json.dumps(data, separators=(",", ":"), default=int).replace("<", "\\u003c")
(HERE / "index.html").write_text(template.replace("__DATA__", payload))
print(f"{len(drawn)} boxes, {len(edges)} arrows, {len(payload) // 1024} KB of data; losses {data['losses']}")
