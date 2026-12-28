# Pipeline flow

The whole asset graph from source files to the dashboard, with the data shape at each step. Decisions referenced by number are in [decisions.md](decisions.md). An interactive version, with example rows and tests for every box, is built by [docs/pipeline_flow/build.py](../docs/pipeline_flow/build.py).

## The graph at a glance

Each block is one Dagster step. Steps run one at a time.

```
 OEDI files (external assets: 10 CSVs + 2 metadata JSONs)
   │
   ▼  1. Landing ─ Python ─────────────────────────────────────── shape: WIDE (as the files are)
 raw/<system>_metadata_json ──► raw/<system>_metadata_metrics     raw/<system>_<file>
   │                                                                │
   ▼  2. dbt_staging ─ dbt ─────────────────────────────────────────────────────────────────
 seeds: systems, sources, system_parameters, sensor_roles, known_outages, sentinel_values
 stg_metadata_metrics, stg_known_outages
 stg_measurements                    LONG   one row per reading, cleaned
 stg_interval_spine_15m                     every 15-minute interval
   │
   ▼  3. solar_position ─ Python, pvlib ────────────────────────────────────────────────────
   │
   ▼  4. dbt_intermediate ─ dbt ────────────────────────────────────────────────────────────
 grid        int_sensor_15m          LONG   each sensor on the 15-minute grid
             int_role_15m            LONG   sensors combined per role
             int_model_inputs_15m    WIDE   one row per system per interval
             int_outage_intervals, int_system_parameters
 equipment   int_inverter_status_15m ───► int_inverter_health_daily ──┐
             int_module_status_15m ──┐                                 ├─► int_inverter_missing_dc_daily
             int_inverter_limit_15m ◄┘──► int_combiner_health_daily ──┘
             int_tracker_status_15m
   │
   ▼  5. modeled_output ─ Python, pvlib ────────────────────────────────────────────────────
 modeled_output, tracker_irradiance_15m
   │
   ▼  6. dbt_marts ─ dbt ───────────────────────────────────────────────────────────────────
 fct_inverter_limits_15m ──► fct_performance_15m ──► fct_performance_daily ──► _monthly
 fct_inverter_health_daily, fct_module_health_daily, fct_combiner_health_daily, fct_tracker_health_daily
 fct_meter_reconciliation_daily
   │
   ▼  7. dashboard/extracts ─ Python ───────────────────────────────────────────────────────
 data/dashboard/*.parquet ──► Streamlit app (outside Dagster)
```

Shape changes twice: wide raw files become long in staging, so every cleaning rule is written once, then long becomes wide just before pvlib, because pvlib wants one column per input.

## Step by step

### 1. Landing (Dagster, Python)

| Asset | Reads | Writes | Notes |
|---|---|---|---|
| `raw_metadata_json` | `{id}_OEDI/metadata/*.json` | `data/raw/{id}/metadata.json` | Byte-for-byte copy (decision 14). |
| `metadata_metrics` | the copy | `data/raw/{id}/metadata_metrics.parquet` | One row per metric. Asset checks: row count, all fields present, every CSV column's metric ID found. |
| `raw_{file}` | one CSV | `data/raw/{id}/{file}.parquet` | Values untouched, columns as in the CSV. Metadata: row count, first and last timestamp. 2107 has 4 files; 9068 has 6 (its `acvolt_curr` file isn't used). |

The wide tracker CSV (225 columns) is read in chunks to stay within memory.

### 2. Sources and seeds (dbt)

- **Sources:** the raw Parquet files and `metadata_metrics`, read by dbt-duckdb straight from `data/raw/`.
- **Seeds:** the six from decision 11.

### 3. Staging (dbt): long, cleaned once

**`stg_measurements`**: one row per reading.

| system_id | source | metric_id | role | interval_start_utc | raw_value | value | qc_flag |
|---|---|---|---|---|---|---|---|
| 2107 | electrical | 149583 | inverter_ac_power | 2024-06-01 19:00 | 26.1 | 26.1 | |
| 2107 | irradiance | 149574 | poa | 2024-06-01 04:00 | -1.8 | 0.0 | clipped_negative |
| 9068 | dc_combiner | … | … | 2024-06-01 05:00 | 6553.4 | null | sentinel |

It's built as follows:

1. Unpivot each raw file, parsing the metric ID from each column name (decision 8).
2. Inner join to `sensor_roles`, dropping `excluded` sensors. Unlisted sensors stop here and remain in raw.
3. Null values that match `sentinel_values`.
4. Convert units, using `stg_metadata_metrics` units: °F to °C and mph to m/s.
5. Clip slightly negative POA to 0.
6. Turn the local timestamp into `interval_start_utc`, using `systems.timezone` and `sources.label_convention` (decision 10).

Irradiance frozen on one value for an hour or more is also nulled (decision 25). The night-fill rule for 2107 irradiance needs sun elevation, so it happens in the next layer (decision 17).

### 4. Intermediate (dbt)

- **`int_sensor_15m`** (long). Each sensor's average for each 15-minute interval, with `n_readings` against `n_expected`, so a 5-minute sensor expects 3 readings. It starts from a full time spine, so a missing interval is a row with nulls, not an absent row.
- **`int_role_15m`** (long). Sensors combined within each role, with the method decided by status in `sensor_roles`:
  - inverter AC: sum, complete only if every inverter reported;
  - thermocouples: median of `member` sensors;
  - POA: `primary`, falling back to `backup`;
  - tracker angle: median across the plant.
  
  A `source_detail` column records what was used, such as "backup POA" or "2 of 3 thermocouples".
- **`int_model_inputs_15m`** (wide). One row per system per interval, with columns:
  - `poa_wm2`, `ambient_c`, `wind_ms`, `module_temp_c`, `tracker_angle_deg`, `inverter_ac_kw`, `meter_kw`;
  - a completeness flag per input.

  This is also the table to query when you want to eyeball the data.
- **`int_tracker_status_15m`** (decision 27). Each tracker per interval against the plant's median angle: `tracking`, `misaligned`, `stuck`, `no_data` or `not_expected`, and whether its whole block was off at once.
- **`int_inverter_status_15m`** and **`int_inverter_health_daily`** (decision 24). Each inverter's status per interval (`off`, `producing`, `not_expected`, `no_data`) and its working strings per day, graded against the same day's other inverters. An off inverter's 0 kW stays a valid reading; the status is what marks it.
- **`int_module_status_15m`** and **`int_inverter_limit_15m`** (decision 33). Whether each of 9068's inverter power modules was running, and whether something held an inverter below what its panels could give, found from its DC voltage.
- **`int_combiner_health_daily`** (decision 30). Each of 9068's 24 combiners against its own healthy size.
- **`int_inverter_missing_dc_daily`**. The share of each inverter's DC not producing, from string counts (2107) or combiners (9068), so the marts treat both plants alike.

### 5. Model (Dagster, Python, pvlib)

**`modeled_output`** reads `int_model_inputs_15m`, `int_system_parameters` and `int_tracker_status_15m`. Its steps:

1. Light on the array. For 2107, GTI-DIRINT moves the sensor reading to the array's plane (decision 22). For 9068, every tracker is put at the ideal tracking angle (decision 29) and row-to-row shading is removed (decision 26).
2. Cell temperature: from ambient and wind for 2107, and from back-of-module temperature for 9068 (SAPM).
3. `pvwatts_dc`, then `pvwatts_ac`.

It also models 9068 at the plant's median angle and at each tracker's own angle, so pointing errors have a cost. Rows with incomplete inputs get a null model value, not a guess. The same step writes `tracker_irradiance_15m`, each tracker's light relative to the plant's angle. dbt reads both tables as sources.

### 6. Marts (dbt)

- **`fct_performance_15m`**: measured against modeled for each interval, with ratio and difference. Flags come from `known_outages` (decision 11 actions) and from input completeness.
- **`fct_performance_daily`, `fct_performance_monthly`**: energy (kWh) measured against modeled, and performance ratio. They exclude `exclude_from_performance` windows, night, and incomplete intervals, and report how much was excluded. They also split lost energy by cause (inverters off, strings or combiners down, modules off, power limits, trackers off target) and report `hardware_adjusted_index`, with those losses taken out, beside `performance_index`.
- **`fct_inverter_health_daily`**: each inverter's day status, working strings and modeled energy lost, for monitoring.
- **`fct_tracker_health_daily`**: each tracker's day status and the modeled energy its pointing cost (decision 27).
- **`fct_inverter_limits_15m`**: intervals in which an inverter was held down, why, and the power lost.
- **`fct_module_health_daily`** and **`fct_combiner_health_daily`**: the same daily view for 9068's inverter modules and combiners.
- **`fct_meter_reconciliation_daily`**: inverter sum against meter (2107 only; 9068's meter is unusable), excluding `exclude_from_reconciliation` windows. The test checks that the median ratio stays within a band, with the band set as a dbt var.

### 7. Dashboard (Dagster, Python)

**`dashboard/extracts`** writes six small daily Parquet files to `data/dashboard/`. The Streamlit app reads only those, never the warehouse, because DuckDB allows one writing process (decision 32).

## Where tests and checks sit

| Layer | Tool | Examples |
|---|---|---|
| Landing | Dagster asset checks | Metadata row count and fields; every CSV metric ID known. |
| Seeds | dbt tests | Valid DST timestamps (decision 11); notes required for primary, backup and excluded; one primary per role. |
| Staging | dbt tests | Unique key (system, metric, interval); values in range by sensor type. A new sensor is covered automatically. |
| Intermediate | dbt tests | One row per system per interval on the spine; combiner sizes sum to 1 per inverter; strings within range. |
| Marts | dbt tests | Reconciliation ratio within the band; modeled ≤ AC capacity; a model value wherever inputs are complete. |
| Dashboard | pytest | Status rules: what turns a card green, amber or red. |

dagster-dbt shows every dbt test as an asset check in the UI, alongside the Python ones.

## Running it

The data is static, so there are no schedules yet. A single job materializes everything, and `dagster dev` shows the graph. Partitioning by system is an option later, if per-system reruns prove useful.
