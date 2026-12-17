# Pipeline flow (draft)

The whole asset graph from source files to marts, with the data shape at each step. Decisions referenced by number are in [decisions.md](decisions.md). Items marked **open** are not decided yet.

## The graph at a glance

```
 OEDI files (external assets: CSVs + metadata JSON)
   │
   ▼  Dagster, Python ─────────────────────────────────────────── shape: WIDE (as the files are)
 raw_metadata_json ──► metadata_metrics            raw_<file>  (one Parquet per CSV)
                        + asset checks              + row counts, date ranges
   │                                                  │
   ▼  dbt ────────────────────────────────────────────────────────────────────────────────
 seeds: systems, sources, system_parameters, sensor_roles, known_outages, sentinel_values
   │                                                  │
   ▼                                                  ▼
 stg_metadata_metrics ─────────────────────► stg_measurements          shape: LONG
                                               (unpivot + clean, one row per reading)
                                                      │
                          solar_position (Py)  ──┐   ▼
                                                  ├► int_sensor_15m      LONG  (each sensor on the 15-min grid)
                                                  │   │
                                                  │   ▼
                                                  ├► int_role_15m        LONG  (sensors combined per role)
                                                  │
                                                  ├► int_inverter_status_15m ──► int_inverter_health_daily
                                                  │                       (off / producing; strings working per day)
                                                  └► int_tracker_status_15m   (each tracker against the plant's median angle)
                                                      │
                                                      ▼
                                               int_model_inputs_15m     WIDE  (pivot: one row per system per interval)
   │                                                  │
   ▼  Dagster, Python (pvlib) ─────────────────────────────────────────────────────────────
                                               modeled_output           WIDE
   │                                                  │
   ▼  dbt ────────────────────────────────────────────────────────────────────────────────
                                               fct_performance_15m  ──► fct_performance_daily / _monthly
                                               fct_inverter_health_daily, fct_tracker_health_daily
                                               fct_meter_reconciliation
                                               fct_data_quality (from stg_measurements)
```

Shape changes twice: wide raw files become long in staging, so every cleaning rule is written once, then long becomes wide just before pvlib, because pvlib wants one column per input.

## Step by step

### 1. Landing (Dagster, Python)

| Asset | Reads | Writes | Notes |
|---|---|---|---|
| `raw_metadata_json` | `{id}_OEDI/metadata/*.json` | `data/raw/{id}/metadata.json` | Byte-for-byte copy (decision 14). |
| `metadata_metrics` | the copy | `data/raw/{id}/metadata_metrics.parquet` | One row per metric. Asset checks: row count, all fields present, every CSV column's metric ID found. |
| `raw_{file}` | one CSV | `data/raw/{id}/{file}.parquet` | Values untouched, columns as in the CSV. Metadata: row count, first and last timestamp. 2107 has 4 files; 9068 has 7. |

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

The night-fill rule for 2107 irradiance needs sun elevation; see question 1 below.

### 4. Intermediate (dbt)

- **`int_sensor_15m`** (long). Each sensor's average for each 15-minute interval, with `n_readings` against `n_expected`, so a 5-minute sensor expects 3 readings. It starts from a full time spine, so a missing interval is a row with nulls, not an absent row.
- **`int_role_15m`** (long). Sensors combined within each role, with the method decided by status in `sensor_roles`:
  - inverter AC: sum, complete only if every inverter reported;
  - thermocouples: median of `member` sensors;
  - POA: `primary`, falling back to `backup`.
  
  A `source_detail` column records what was used, such as "backup POA" or "2 of 3 thermocouples".
- **`int_model_inputs_15m`** (wide). One row per system per interval, with columns:
  - `poa_wm2`, `ambient_c`, `wind_ms`, `module_temp_c`, `inverter_ac_kw`, `meter_kw`;
  - a completeness flag per input.

  This is also the table to query when you want to eyeball the data.
- **`int_tracker_status_15m`** (decision 27). Each tracker per interval against the plant's median angle: `tracking`, `misaligned`, `stuck`, `no_data` or `not_expected`, and whether its whole block was off at once.
- **`int_inverter_status_15m`** and **`int_inverter_health_daily`** (decision 24). Each inverter's status per interval (`off`, `producing`, `not_expected`, `no_data`) and its working strings per day, graded against the same day's other inverters. An off inverter's 0 kW stays a valid reading; the status is what marks it.

### 5. Model (Dagster, Python, pvlib)

**`modeled_output`** reads `int_model_inputs_15m` and `system_parameters`. Its steps:

1. Cell temperature: from ambient and wind for 2107, and from back-of-module temperature through SAPM for 9068.
2. `pvwatts_dc`.
3. `pvwatts_ac`.

It writes `system_id`, `interval_start_utc`, `cell_temp_c`, `modeled_dc_kw` and `modeled_ac_kw` to DuckDB, and dbt reads that table as a source. Rows with incomplete inputs get a null model value, not a guess.

### 6. Marts (dbt)

- **`fct_performance_15m`**: measured against modeled for each interval, with ratio and difference. Flags come from `known_outages` (decision 11 actions) and from input completeness.
- **`fct_performance_daily`, `fct_performance_monthly`**: energy (kWh) measured against modeled, and performance ratio. They exclude `exclude_from_performance` windows, night, and incomplete intervals, and report how much was excluded. They also split out energy lost to inverters off and strings down, and report `hardware_adjusted_index` (measured against the model scaled to working strings) beside `performance_index`.
- **`fct_inverter_health_daily`**: each inverter's day status, working strings and modeled energy lost, for monitoring.
- **`fct_tracker_health_daily`**: each tracker's day status and the modeled energy its pointing cost (decision 27).
- **`fct_meter_reconciliation`**: inverter sum against meter, excluding `exclude_from_reconciliation` windows. The test checks that the median ratio stays within a band, with the band set as a dbt var.
- **`fct_data_quality`**: coverage per metric per month, built directly from `stg_measurements`. It counts sentinels nulled, values clipped and intervals missing. This is the long shape paying off: one `group by`.

## Where tests and checks sit

| Layer | Tool | Examples |
|---|---|---|
| Landing | Dagster asset checks | Metadata row count and fields; every CSV metric ID known. |
| Seeds | dbt tests | Valid DST timestamps (decision 11); notes required for primary, backup and excluded; one primary per role. |
| Staging | dbt tests | Unique key (system, metric, interval); values in range by sensor type. A new sensor is covered automatically. |
| Intermediate | dbt tests | One row per system per interval on the spine; completeness in [0, 1]. |
| Marts | dbt tests | Reconciliation ratio within the band; modeled ≤ AC capacity. |

dagster-dbt shows every dbt test as an asset check in the UI, alongside the Python ones.

## Running it

The data is static, so there are no schedules yet. A single job materializes everything, and `dagster dev` shows the graph. Partitioning by system is an option later, if per-system reruns prove useful.

## Open questions

1. ~~Sun position for night handling~~: decided, a stored `solar_position` asset (decision 17).
2. **Staging materialization.** `stg_measurements` would be a table, about 4M rows, which takes seconds in DuckDB; the intermediates would be tables too. Views would avoid storage but recompute on every read. This is minor, so the default is tables unless you prefer otherwise.
