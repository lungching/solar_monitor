# Decisions log

One entry per architecture or modeling decision: what was decided, why, and what else was considered. Newest entries go at the bottom. If a decision is reversed, add a new entry that points to the old one instead of editing it.

Entries 1 to 8 were made in an earlier claude.ai conversation and recorded here on 2026-12-08.

## 1. Use Solar Data Prize systems 2107 and 9068

- **Decision:** model systems 2107 (fixed tilt, Arbuckle, CA) and 9068 (single-axis tracker, Kersey, CO).
- **Why:** both have on-site irradiance and temperature sensors, so expected output can be modeled from measured conditions. The PVOutput-sourced systems in the PVDAQ catalog (such as 10010) have only AC power. A fixed system and a tracker also show the pipeline handles different system types.
- **Considered:** PVOutput-sourced catalog systems; rejected for lack of sensor data.

## 2. DuckDB with dbt-duckdb, orchestrated by Dagster

- **Decision:** DuckDB as the warehouse, dbt-duckdb for transformations, Dagster for orchestration.
- **Why:** free with no expiring trial, reads Parquet and CSV directly, and handles time-series work well. Saves the Snowflake trial for certification study. The dbt models can be ported to Snowflake later as part of that study. Dagster's asset model fits a pipeline where pvlib sits between dbt layers.
- **Considered:** Snowflake (trial time limit), Airflow (Mike already knows it; Dagster adds a new skill and suits asset-based pipelines).

## 3. pandas, not polars

- **Decision:** use pandas for Python data work.
- **Why:** pvlib takes and returns pandas objects, so polars would mean converting back and forth.

## 4. Layered pipeline with pvlib outside dbt

- **Decision:** raw Parquet landing with values untouched, then dbt staging, then a pvlib Dagster asset, then dbt marts. The pvlib asset reads staged data from DuckDB and writes modeled output to a table that dbt treats as a source.
- **Why:** keeps raw data reproducible and auditable, keeps SQL transformations in dbt, and keeps Python modeling in Python. dbt Python models on DuckDB would be awkward for pvlib.
- **Considered:** pvlib inside dbt as Python models.

## 5. Model from measured POA with PVWatts

- **Decision:** feed measured plane-of-array irradiance to pvlib `pvwatts_dc` and `pvwatts_ac`.
- **Why:** measured POA skips transposition and weather-data lookups, which removes two sources of model error and keeps the pvlib step simple while learning it.
- **Considered:** modeling from GHI or NSRDB weather data with transposition.

## 6. Inverter AC sum as the modeling target

- **Decision:** the target is the sum of inverter AC power. The revenue meter is used only for a reconciliation test.
- **Why:** the 9068 meter has a 39-day outage (2024-02-28 to 2024-04-08) while the inverters ran normally, and its night readings and phase voltages need special handling.
- **Considered:** the revenue meter as the target.

## 7. 15-minute grid, keep all raw data

- **Decision:** model on a 15-minute grid. Land all 16 months of 9068 raw and filter in dbt with an `analysis_year` variable.
- **Why:** 15 minutes matches the coarsest source (2107 meter). Keeping raw data whole means the analysis window can change without re-ingesting.

## 8. Join metadata to columns on metric ID

- **Decision:** match metadata to CSV columns on the numeric metric ID at the end of each column name, not the full name.
- **Why:** metadata keys and CSV headers sometimes differ in spelling (`inv_15_ac_power_iinv_149653` vs `inv_15_ac_power_inv_149653`). The ID is stable.

## 9. Local time with DST for both systems (2026-12-08)

- **Decision:** 2107 timestamps are America/Los_Angeles and 9068 timestamps are America/Denver, both with daylight saving. Localize with `ambiguous="NaT"`.
- **Why:** both skip the spring-forward hour on 2024-03-10, and the implied UTC offset from irradiance against solar transit shifts by an hour between winter and summer. Neither file repeats the fall-back hour, so ambiguous times can't be assigned reliably.
- **Considered:** fixed UTC offsets; ruled out by the spring-forward gaps.

## 10. Timestamps mark interval starts, decided per system (2026-12-09)

- **Decision:** treat both systems' timestamps as interval-start ("left-aligned"): a reading stamped 12:05 covers 12:05 to 12:10, and the 15-minute period 12:00 to 12:15 holds the readings stamped 12:00, 12:05 and 12:10. Record the convention per system in the `systems` seed, so either system can change on its own if new evidence appears.
- **Why, 2107:** confirmed by data. A model-free comparison of the 15-minute revenue meter with the 5-minute inverter sum (`bin/meter_alignment_test.py`) shows the meter value stamped T covers T to T+15 (best offset 14.3 minutes, 14 to 16 in every month). The 5-minute file fits start-labeled averages or single readings, not interval ends. The metadata says `time_interval: L`.
- **Why, 9068:** provisional, from its metadata alone (`time_interval: L`). It has no 15-minute file, so the meter test can't be run. The two systems were collected at different sites by different people, so 2107's result is not treated as evidence for 9068.
- **Considered:** interval-end labels, suggested by the 5-minute files starting at 00:05; ruled out for 2107 by the meter test, which also shows the 00:05 start only reflects where the export window began. A clear-sky shift test (`bin/interval_label_test.py`) was inconclusive: the model's geometry error at 2107 is larger than the effect being measured.

## 11. Six dbt seeds for hand-maintained facts and choices (2026-12-09)

- **Decision:** seeds hold facts and choices; logic lives in models; tunable thresholds (such as the reconciliation tolerance or how many readings make a complete 15-minute period) are dbt vars. Six seeds:
  - `systems`: one row per site, identity only (location, elevation, timezone, mount type).
  - `sources`: one row per data file: interval length, label convention, and the evidence for the convention.
  - `system_parameters`: model inputs in long format (`system_id, parameter, value, unit, provenance, note`), with provenance `metadata`, `inferred` or `assumed`. A model pivots it to one row per system for the pvlib asset.
  - `sensor_roles`: which metric IDs fill each role (`poa_irradiance`, `module_temp`, `inverter_ac_power` and so on) with a status (`primary`, `backup`, `member`, `reference`, `excluded`) and a note, required for primary, backup and excluded. Sensors not listed are ignored.
  - `known_outages`: annotated outages only, each with a scope and one action per row (`annotate`, `exclude_from_reconciliation`, `exclude_from_performance`, `exclude_all`).
  - `sentinel_values`: placeholder codes to null in staging, matched by sensor type and value within a tolerance. Raw data keeps the original values.
- **Why:**
  - `sources` is separate from `systems` because interval length and label convention vary by file (2107's meter is 15-minute; the evidence for decision 10 differs by file).
  - Long format for parameters means every model input states where it came from, so assumptions such as 2107's temperature coefficient are visible.
  - `sensor_roles` records only choices on top of the landed metadata, instead of copying the metadata into a hand-maintained list.
  - `known_outages` holds only outages that change behavior or need explaining; ordinary gaps are found by a coverage model rather than listed by hand.
  - A dead sensor is excluded in `sensor_roles`, not handled value by value in `sentinel_values` (9068 thermocouple 149730 reads 3276.7 in all but 14 of its rows).
- **Timestamps in seeds:** local clock time, matching the raw files and how people read them, converted to UTC in staging with `systems.timezone`. An optional `utc_offset` column disambiguates the repeated fall-back hour, and a dbt test fails on any seed timestamp in an ambiguous hour without an offset or in a skipped spring-forward hour.
- **Considered:** interval and label columns on `systems`; extra columns on `systems` for model parameters; a hand-built list of every sensor; listing every gap in `known_outages`; UTC timestamps in seeds.

## 12. dbt project and Dagster code side by side in the repo (2026-12-10)

- **Decision:** the dbt project lives in a top-level `dbt/` folder; the Dagster code lives in the Python package under `src/solar_monitor/`. Dagster finds the dbt project through one path setting.
- **Why:** this is a portfolio project, so a reviewer should see the tools and find the SQL at a glance. A standalone dbt project also runs without Dagster (`cd dbt && dbt build`) and moves as-is for the planned Snowflake port; dbt-aware editors and linters find it without configuration.
- **Considered:** the dbt project inside the Python package (`src/solar_monitor/dbt_project/`). It ships as one unit and resolves paths more robustly, which helps managed multi-location Dagster deployments, but it buries the SQL inside Python source and couples dbt to the package.

## 13. Local storage under a git-ignored data/ folder (2026-12-10)

- **Decision:** landed Parquet goes in `data/raw/`, the DuckDB database file in `data/warehouse/`, and the source downloads stay in `data/solar_prize_winners/`. All of `data/` is git-ignored. A download asset that fetches the source files from OEDI comes after the skeleton works, so anyone can rebuild the project from a clone.
- **Why:** the source CSVs are about 430 MB and are public and re-downloadable; they should never enter git history. Keeping every data file under one ignored folder makes that a single rule.

## 14. Metadata lands as an untouched JSON copy plus a flattened, checked table (2026-12-10)

- **Decision:** two landing assets per system. `raw_metadata_json` copies the metadata JSON byte for byte into the raw layer. `metadata_metrics` flattens that copy in Python into Parquet, one row per metric. Dagster asset checks run on the flattened table: its row count equals the number of metrics in the JSON, every field of every metric is present, and every CSV column's metric ID is found in it.
- **Why:** the JSON is nested dictionaries keyed by name, easy to flatten in Python and awkward in SQL. Keeping the untouched copy means a flattening bug loses nothing: fix it and re-run from the copy. The checks catch such bugs at landing, before dbt reads anything; the metric-ID check also catches mismatches like the metadata key `inv_15_ac_power_iinv_149653` versus the CSV header `inv_15_ac_power_inv_149653`.
- **Considered:** landing only the raw JSON and flattening it in dbt (fully raw, but fiddly SQL); flattening during landing with no untouched copy (a flattening bug would leave no faithful raw record to compare against).

## 15. Dagster assets written as plain Python (2026-12-10)

- **Decision:** define assets as decorated Python functions (`@asset`, `@multi_asset`, asset checks) and connect dbt with `@dbt_assets` from `dagster-dbt`, all listed in one `Definitions` object. Assets write their own Parquet files and tables (no IO managers), returning metadata such as row counts and date ranges.
- **Why:** plain Python is explicit and easy to follow in review: where each asset's data goes and how the pieces connect is visible in the code. It also suits learning Dagster from an Airflow background. Writing data explicitly fits dbt, which reads from known paths and tables.
- **Considered:** Dagster's YAML-driven components (less code to scaffold the dbt connection, but generated behavior is less visible); IO managers for storage (convenient in pure-Python pipelines, but they hide where data lives).

## 16. Long staging, pivoted to wide before pvlib (2026-12-10)

- **Decision:** dbt staging unpivots every raw measurement file into one long model, `stg_measurements`: one row per system, metric ID and interval, keeping `raw_value` beside the cleaned `value`. Only sensors listed in `sensor_roles` and not excluded are kept. Seed-driven rules (sentinels, exclusions, unit conversion, label-to-UTC interval) are applied there once, joined on metric ID. Intermediate models aggregate to the 15-minute grid, combine sensors within each role (sum, median, or primary with backup fallback, decided by status), and pivot to one wide row per system per interval for the pvlib asset.
- **Why:** each cleaning rule is written once for every file and system, so adding a system or sensor is mostly seed rows rather than SQL. Generic tests by sensor type cover every sensor automatically, and coverage and data-quality summaries are simple group-bys. Unlisted sensors stay in the raw Parquet if they are needed later.
- **Considered:** wide staging models per file (closer to the raw files and easier to read one file at a time, but every rule repeats per column, or is generated by Jinja into SQL that is hard to review). Costs accepted: long rows are harder to eyeball (the wide intermediate model serves that), about 4M staging rows across both systems, numeric values only, and one extra pivot step.

## 17. Sun position as its own stored Python asset (2026-12-10)

- **Decision:** a Python asset, `solar_position`, computes sun position with pvlib for each system and 15-minute interval and writes it to a DuckDB table that dbt reads as a source. Columns: `system_id`, `interval_start_utc`, `position_time_utc` (the interval midpoint under the system's label convention), and apparent `solar_elevation_deg`, `solar_zenith_deg` and `solar_azimuth_deg`. It holds only the physics: night and low-sun rules are comparisons in dbt models against dbt vars.
- **Why:** two data-quality rules need sun position before the model runs (filling 2107's missing night irradiance with 0, and leaving night out of performance marts). dbt can't run pvlib, and dbt reads only tables. A separate asset keeps those rules in dbt, visible, instead of hiding them inside the pvlib step. The table is small (about 80k rows for both systems) and fully derived, so it can be rebuilt at any time.
- **Considered:** filling night zeros inside the pvlib asset (simpler, but hides a data-quality rule inside modeling); an `is_night` column (would put a threshold in Python instead of a dbt var).

## 18. Sampled weather is interpolated to interval midpoints (2026-12-15)

- **Decision:** files whose readings are instantaneous get the label convention `sample` in the `sources` seed (2107's environment file: the metadata gives `aggregation_type: sample`). Their sensors are not averaged into 15-minute intervals. Instead, `int_sensor_15m` draws a straight line between consecutive samples and takes its value at each interval's midpoint, which equals the line's average over the interval. Only rows on the file's real update cadence count as samples (`update_interval_minutes` in `sources`; 60 for 2107's weather, whose 15-minute rows repeat each hourly value). An interval is null when its neighbouring samples are more than var `max_interpolation_gap_minutes` (120) apart. Staging still holds the rows exactly as logged.
- **Why:** 2107's ambient temperature and wind change only on the hour. Holding each value for an hour leaves it up to 52 minutes stale, and the error has a sign that follows the time of day (cold in the morning, warm in the evening), so it would bias the model differently in mornings and afternoons. Daytime temperature changes a median of 1.2 °C an hour, up to 7 °C, and cell temperature follows ambient roughly one for one. The midpoint matches the 15-minute averages it is compared with and the `solar_position` convention (decision 17).
- **Assumption:** each :00 value is a reading taken at :00, as the metadata says. If it were an average of the hour before, the right placement would be 30 minutes earlier; the data cannot tell the two apart.
- **Considered:** holding each hourly value for its four intervals (the data as logged); interpolating to interval starts (keeps logged values on their own rows, but every row would describe a moment 7.5 minutes before the middle of the window its power covers).

## 19. Night fill within a sensor's span, and dbt split around Python assets (2026-12-15)

- **Night fill:** when the sun is below var `night_elevation_deg` at an interval's midpoint, a POA sensor's missing readings count as 0: the interval value is the sum of its readings over the number expected, and the interval is complete. This applies only between the sensor's first and last reading. A missing reading in daylight stays missing.
  - **Why:** 2107's logger drops night irradiance rows, but usually only 1 or 2 of an interval's 3, so filling only intervals with no readings left most nights incomplete (POA was 84% complete; now 99.5% before Nov 1). Limiting the fill to the sensor's own span stops it inventing zeros after a file ends: the 15-minute grid runs to Nov 30 because the environment and meter files do, while the irradiance file ends Nov 1.
  - **Considered:** filling only intervals with no readings at all (the first version).
- **dbt split around Python assets:** the dbt project is loaded into Dagster as more than one asset definition, cut at each Python asset: `dbt_staging` (seeds and staging), then `solar_position`, then `dbt_downstream` (intermediate and marts). The pvlib model asset will add one more cut, between intermediate and marts. Steps run one at a time (multiprocess executor, `max_concurrent: 1`).
  - **Why:** Dagster runs each asset definition as one step, so one dbt definition can't run both before and after a Python asset in the same run. DuckDB allows one writing process at a time, and dbt and the Python assets share one database file, so parallel steps would fail on the lock. Each step still gets its own process, so a crash stays contained.
  - **Considered:** the in-process executor (also serial, but one crash ends the whole run); a database per layer (allows parallel writes, but splits the warehouse for little gain at this size).

## 20. 2107 model settings: SAPM cell temperature, PVWatts DC and AC (2026-12-16)

- **Decision:** `modeled_output` runs three pvlib steps per 15-minute interval, with parameters from `system_parameters`:
  - cell temperature: `temperature.sapm_cell` with the open rack, glass/polymer coefficients (a = -3.56, b = -0.075, deltaT = 3; assumed);
  - DC: `pvsystem.pvwatts_dc` at 893 kW and gamma_pdc -0.004/°C (assumed), scaled by DC losses (`dc_losses_pct`, assumed; see the open item below);
  - AC: `inverter.pvwatts` with nominal efficiency 0.96 (PVWatts default, assumed), clipping at 720 kW (inferred from data: each of the 24 inverters flattens at 30.0 kW, the datasheet maximum, instead of the 27.6 kW nominal).
  An interval is modeled only when POA, ambient and wind are all complete; otherwise its outputs are null. A missing parameter stops the asset.
- **Why:** SAPM is the conventional companion to PVWatts and has published coefficients for this mounting. On 2107's inputs, PVsyst, Faiman and SAPM agree within about ±1% of DC energy (Ross, which ignores wind, is 1.6% lower), which is small against the other uncertainties. 2107 has no module temperature sensor, so no model can be validated there. Using 720 kW rather than 662 kW matches the clipping visible in the data.
- **Considered:** PVsyst (the yield-report standard; -0.6% energy vs SAPM), Faiman (IEC 61853; +0.8%), Ross/NOCT (no wind; -1.6%), Fuentes (needs mounting geometry not available), Prilliman thermal lag (built for 1-5 minute data; small at 15 minutes).
- **Open:** DC losses are currently the PVWatts default 14.08%, which includes 3% for availability; 11.42% (the same default without availability) is proposed, because outage intervals are already excluded.

## 21. 2107 DC losses: PVWatts defaults without availability, 11.42% (2026-12-16)

- **Decision:** `dc_losses_pct` for 2107 is 11.42%, from `pvlib.pvsystem.pvwatts_losses(availability=0)`: the PVWatts default categories (soiling 2, shading 3, mismatch 2, wiring 2, connections 0.5, light-induced degradation 1.5, nameplate 1, combined multiplicatively) without the 3% availability term. Marked assumed. Settles the open item in decision 20.
- **Why:** availability stands for downtime. The performance marts already exclude outage and incomplete intervals, so keeping it would count downtime twice. This is a principled removal, not tuning the losses until the performance index reaches 1.0.
- **Considered:** the full PVWatts default of 14.08%; fitting losses to the data (would make the performance index 1.0 by construction and hide what it should measure).
- **Later:** run the model across a range of losses, and estimate site-specific losses (shading from terrain and imagery) where possible.

## 22. 2107 model uses array-plane irradiance from the sensor via GTI-DIRINT (2026-12-16)

- **Decision:** `modeled_output` no longer feeds the POA sensor reading straight into PVWatts. It (1) undoes the sensor's glass reflection loss, (2) splits the corrected reading into direct and diffuse components with `irradiance.gti_dirint`, (3) transposes them onto the array's plane (Perez), and (4) applies the array's own reflection loss (pvlib's physical IAM; `marion_diffuse` for diffuse) to get effective irradiance for `pvwatts_dc`. Orientations go in `system_parameters`: array azimuth 175.5 and sensor azimuth 189.5 (both inferred: fitted to clear-day curve shapes at tilt 25 with reflection, `bin/geometry_test.py`), sensor tilt 25 (assumed equal to the array's), albedo 0.25 (assumed). The direct-from-sensor result stays as `modeled_ac_kw_sensor_plane` for comparison.
- **Why:** on 63 clear days, the sensor fits about 14 degrees west of the array in every month, so it is an orientation difference, not seasonal shading. Light lost at low morning sun follows the angle of incidence on each plane, not sun position (`bin/morning_excess_test.py`), which is glass reflection. Measured/modeled power from 8:00 to 18:00 moved from 0.79-1.28 to 0.97-1.08, and RMSE from 44.9 to 38.9 kW. Tilt stays at the metadata's 25 because the data constrain it poorly (fitted tilts 35-47.5 trade off against azimuth).
- **Considered:** keeping the raw sensor reading (biased by time of day); fitting tilt as well as azimuth (unreliable); correcting with the azimuth difference only, without reflection (leaves most of the low-sun error).

## 23. Low-sun intervals left out of performance metrics (2026-12-17)

- **Decision:** `fct_performance_15m` marks daytime intervals with the sun below var `min_performance_elevation_deg` (10 degrees) as `exclusion_reason = 'low_sun'`, so they are left out of the performance index and daily and monthly energy. They stay in the table, flagged, and `fct_performance_daily` counts them.
- **Why:** at grazing sun angles the POA sensor, GTI-DIRINT and the reflection models are all least reliable, and measured/modeled there swings far from 1 (decision 22). Leaving out low-sun intervals is common practice in performance analysis. At 2107 they hold 0.8% of measured energy (10.3 of 1,252 MWh), and the overall index stays 1.007.
- **Considered:** an irradiance threshold instead (such as POA below 200 W/m2; that would also drop cloudy midday intervals, which are valid); no exclusion. Some 7:00 intervals above 10 degrees still run high (1.50); the threshold doesn't hide that.

## 24. Inverter health: off inverters flagged, strings counted, hardware split out of the index (2026-12-17)

- **Decision:** the pipeline tracks inverter health separately from data quality.
  - `int_inverter_status_15m` gives each inverter a status per interval: `off` (reads at most 0.1 kW while POA is at least 100 W/m2 and its peers produce), `producing`, `not_expected` (sun low or peers idle) or `no_data`. An off inverter's 0 kW stays a complete, valid reading: the meter confirms the energy was never produced, and excluding it would drop the whole plant interval and hide the loss.
  - `int_inverter_health_daily` counts each inverter's working strings per day. On bright, unclipped intervals, its output per POA is compared with the same day's 80th percentile across inverters (cancels heat, haze and soiling), then with its own healthy level (90th percentile over the year), and rounded to sixths. `strings_per_inverter = 6` is a new parameter, marked inferred. Days with under an hour of graded intervals carry the last count forward (`strings_source = 'carried'`).
  - `fct_performance_15m` gains `inverters_off_fraction`, `strings_missing_fraction`, `available_fraction` and `modeled_available_ac_kw`. Daily and monthly marts add `inverters_off_kwh`, `strings_missing_kwh`, `available_fraction` and `hardware_adjusted_index` (measured over the model scaled to working strings). `performance_index` is unchanged. `fct_inverter_health_daily` lists each inverter's day status and modeled energy lost.
  - Thresholds are dbt vars (`inverter_off_max_kw`, `inverter_expected_min_poa_wm2`, `health_*`).
- **Why:** 2107's monthly index fell from 1.07 in May to 0.91 in September because inverters were switched off (`inv_14` most of June to September) and strings dropped out (`bin/seasonal_dip_test.py`). Daily levels cluster at sixths: 5,120 graded inverter-days at 6/6, 911 at 5/6, 194 at 4/6. Over the year that cost 50.7 MWh to inverters off and 42.0 MWh to strings down. With hardware split out, each month matches its sun-path twin (Sep 1.080, Mar 1.077), so `hardware_adjusted_index` tests the model and `performance_index` tests the plant.
- **Considered:** marking 0 kW readings incomplete (drops whole plant intervals and hides downtime); excluding only off inverters (misses strings, the larger loss in Sep and Oct); a seasonal healthy level instead of same-day peers (mistook summer heat for missing strings); modeling each inverter separately (more exact under clipping, but it needs per-inverter DC capacity the metadata doesn't give).
- **Limits:** the same-day reference assumes most inverters are healthy on any day. Scaling plant-level modeled AC by available strings is approximate when the model clips. Hardware-adjusted, the index sits at 1.07-1.11, so the model underpredicts by about 9% (losses or the sensor): still open.

## 25. 9068 sensors: pad 2 POA, three thermocouples, a stuck-value rule, no meter (2026-12-17)

- **Decision:**
  - POA comes from pad 2's temperature-compensated reading (149726), with pad 1's (149724) as backup. The raw readings are excluded: compensation changes values by under 1%.
  - A new staging rule nulls stuck values (`qc_flag = 'stuck'`): for roles in var `stuck_value_roles` (POA), a reading that repeats unchanged for at least var `stuck_min_minutes` (60) while above var `stuck_min_value` (50 W/m2).
  - Tracker angles of exactly 0.0 are a sentinel (no reading).
  - Module temperature is the median of the three working thermocouples. Pad 2 sensor 1 (3276.7 on every row) is excluded.
  - The revenue meter is excluded, so 9068 has no meter reconciliation.
- **Why:**
  - Pad 1 freezes: it holds one value for an hour or more on 129 days from May 2024 (7,832 readings; for example, 853.5 W/m2 all afternoon on 2024-09-25). Pad 2 never does, and it tracks inverter output slightly more steadily (`bin/explore_9068.py`).
  - When a whole tracker block reads exactly 0.0 while the plant sits past 20 degrees, its inverter's output doesn't change, so 0.0 isn't a position (`bin/tracker_blocks_test.py`).
  - The meter matches inverter 1 alone from February to July 2024, reads up to 14,000 kW in August, 0 in October and negative at midday in November and December.
- **Considered:**
  - Averaging the pads: it blends in pad 1's frozen values and hides their disagreement. Pad 2/pad 1 runs from 1.05 in January to 0.98 in September.
  - Reconciling the meter against inverter 1 for February to July only: too little trust in a meter that misbehaves the rest of the year.

## 26. 9068 row-to-row shading modeled, ground coverage ratio fitted at 0.37 (2026-12-17)

- **Decision:**
  - For a single-axis plant, `modeled_output` removes the shaded share of each tracker's direct light. The share comes from `pvlib.shading.shaded_fraction1d`, using the tracker's angle and `gcr = 0.37` (inferred).
  - DC losses for 9068 drop PVWatts' generic 3% shading term: 8.68%, also without availability.
  - `modeled_ac_kw_no_row_shading` and the marts' `row_shading_kwh` report what shading costs.
- **Why:**
  - 9068's trackers don't backtrack: they sit at -60 or +59.6 degrees from sunrise to about 9 am and from about 3:30 pm to sunset, so rows shade each other at low sun. The POA sensors ride above the shade and can't see it.
  - Without shading, the model's error at sun elevations of 3-30 degrees is 403 kW RMSE. With linear shading at GCR 0.37 it is 246 kW (`bin/row_shading_fit.py`, fitted interval by interval). Measured/modeled is now 0.90-0.95 at every hour from 6 am to 7 pm, where it was 0.65 at 6 am before.
  - Row shading costs 1.3-2.6% of monthly energy.
- **Considered:**
  - A stepped loss, where any shade removes all direct light (CdTe modules have no bypass diodes). A first fit on hourly medians favoured it, but medians hid partly shaded intervals. Fitted interval by interval it is far worse; the best stepped variant, 4 steps, ties linear.
  - Excluding the shaded hours: that drops the hours where 9068 loses the most and leaves the loss unmeasured.
  - The GCR is not in the metadata; site imagery could confirm it later.

## 27. Tracker angles from the data, and tracker health (2026-12-17)

- **Decision:**
  - The model uses measured tracker angles, not pvlib's tracking model. The plant's angle is the median across its 224 trackers each interval (`int_model_inputs_15m.tracker_angle_deg`).
  - `int_tracker_status_15m` classifies each tracker per interval against that median:
    - `tracking`: within var `tracker_misaligned_deg` (10).
    - `misaligned`: farther off.
    - `stuck`: farther off and not moving while the plant moves.
    - `no_data` and `not_expected` (night).
    - `is_block_event`: at least var `tracker_block_event_share` (half) of its block is off at once.
  - `modeled_output` models every tracker at its own angle. `modeled_ac_kw` keeps every tracker at the median (the expected plant), while `modeled_ac_kw_measured_angles` uses each one's own angle. It also writes `pvlib.tracker_irradiance_15m`: each tracker's effective irradiance relative to the median, wherever it differs by more than 0.1%.
  - The marts report:
    - `tracker_misalignment_kwh`.
    - `fct_tracker_health_daily`, with a day status per tracker (`stuck` and `misaligned` count only outside block events) and the modeled energy lost.
    - `hardware_adjusted_index`, which now starts from the measured angles.
- **Why:**
  - Measured angles capture this plant's real control (no backtracking, ±60 degree limits) without extra parameters, and they make tracker faults visible.
  - Blocks behave as units. Block 1.1 ran about 14 degrees ahead of the plant from 2024-03-21 to 2024-06-10 (its controller clock was still an hour ahead after the others were corrected; decision 29), and inverter 1 fell 1.3% against inverter 2 (`bin/tracker_blocks_test.py`), which also shows that blocks 1.x feed inverter 1.
  - A few trackers fail on their own: 2.2-246 and 2.1-227 were stuck on 70-100 days each.
  - Over 16 months, pointing cost about 33 MWh (0.3%): block events 24 MWh, individual trackers 8 MWh.
- **Considered:**
  - pvlib's `singleaxis` angles: they need settings tuned to this plant, and they can't show faults.
  - Grading trackers by block only: that would miss single stuck trackers.
- **Limits:**
  - Shading is computed from each tracker's own angle, as if its neighbours matched.
  - Inverter health for 9068 has no string count (`strings_per_inverter` unset), so it reports only off and partly off. That still finds inverter 2 off for 10 days and partly off on 23, which cost 147 MWh.

## 28. 9068 model path: sensor plane on the trackers, cell temperature from thermocouples (2026-12-17)

- **Decision:**
  - A `systems` seed column picks each system's path: `mount_type` (`fixed` or `single_axis`) and `cell_temperature_method` (`ambient_wind` or `module`). The model asset checks the parameters each path needs.
  - For 9068:
    - The sensor plane is the median tracker plane.
    - The sensor's own reflection isn't undone (`sensor_iam_correction = 0`). Its Class A thermopile pyranometers respond almost ideally at any angle; 2107 keeps the correction (1).
    - Cell temperature is `sapm_cell_from_module` (deltaT 3, glass/glass).
    - The AC limit is 3,808 kW (inferred: each inverter tops out at about 1,904 kW).
    - The temperature coefficient is -0.28 %/C (metadata).
- **Why:** both pads read 700-900 W/m2 at 8 am with the sun 11-17 degrees up, so they are on the trackers. 9068 has measured back-of-module temperatures and no wind data.
- **Result:** performance index 0.927 and hardware-adjusted 0.945 over 16 months, flat across the day. The model runs about 5% high for 9068, where it runs about 9% low for 2107. Not yet explained; the 2025 months run lower than the same months in 2024.

## 29. A tracking plant's expected output assumes ideal tracking (2026-12-21)

- **Decision:**
  - For a single-axis plant, `modeled_ac_kw` (the expected plant, behind `performance_index`) puts every tracker at the angle the plant's control strategy should give: `pvlib.tracking.singleaxis` with `max_angle` and `backtrack` from `system_parameters`. For 9068 that is ±60 degrees without backtracking, both inferred from the data.
  - The gap to what the equipment actually did is reported in two parts:
    - `tracker_control_kwh`: the plant's median angle against ideal, a plant-wide pointing error;
    - `tracker_misalignment_kwh`: each tracker against the median, as in decision 27.
  - `modeled_ac_kw_plant_angle` keeps the median-angle result. `hardware_adjusted_index` still starts from each tracker's measured angle.
- **Why:**
  - The tracker controllers ran about an hour ahead from January 2024 until a correction by hand, controller by controller: blocks 2.1 and 2.2 on 2024-03-20, block 1.2 on 03-21, block 1.1 on 06-11 (`bin/label_test_9068.py`).
  - Against an ideal tracker this cost 4.6% (January), 3.5% (February) and 1.9% (March) of energy.
  - With the median angle as the expected plant, nothing saw it: the POA sensors ride on the same trackers, and tracker health compares against the median.
  - This matches the dashboard's split:
    - hardware health shows every equipment loss (inverters, strings, combiners, plant-wide pointing, single trackers) against one expected output;
    - panel health is `hardware_adjusted_index`, read as a trend.
- **Considered:** keeping the median angle as the expected plant. It is simpler and needs no inferred control settings, but it hides plant-wide pointing errors.
- **Not settled:** the cause of the hour. It isn't a daylight-saving rule: nothing changed on 2024-03-10, the fixes came on different days, and the next winter is on time. Missing the November 2023 fall-back would fit, but the files start on 2024-01-01.

## 30. 9068 combiner health: missing DC graded per combiner, fed into the hardware-adjusted index (2026-12-21)

- **Decision:**
  - Land `9068_dc_combiner`. Its 24 currents become sensors with role `combiner_current` (combiner `1.xx` feeds inverter 1, `2.xx` inverter 2). The voltages aren't used: within an inverter all combiners share one DC bus, so the current share is the power share. Voltages read about 6553.4 at night (a sentinel), which is moot while they stay unlanded in staging.
  - `int_combiner_health_daily` grades each combiner each day, on the bright intervals where its inverter is graded (decision 24):
    1. amps per W/m2 of POA;
    2. `peer_relative`: that against the median of all the plant's combiners that day;
    3. `reference`: the median `peer_relative` over the days within var `combiner_down_drop` of the combiner's 90th percentile. That is its healthy size; combiners differ from 0.79 to 1.22 of the median. A plain median would take a long outage for normal (1.07 and 1.10 ran about 10% low for ten months);
    4. `raw_level` = `peer_relative / reference`, then `level` = `raw_level` against the median `raw_level` of the same inverter's live combiners that day. A shift the whole inverter shares (a tracker block that feeds it pointing off; inverter 1's unexplained spring dips) is not a combiner fault. Below `1 - combiner_down_drop` (0.95) the combiner is `down` and has lost `1 - level` of its DC; below `combiner_off_level` (0.1) it is `off`. Ungraded days carry the last level forward.
  - A combiner whose reference is below `combiner_off_level` never worked in the data (`dead`; c2.01). Its size can't come from its own readings. The inverters have the same number of strings (1,344 each, metadata), so its share of its inverter is 1 minus the median, over graded days, of that inverter's AC per W/m2 with its live combiners scaled to full health, against the same for inverters with no dead combiner.
  - Each inverter's missing DC is the size-weighted sum of its combiners' losses. For 9068 it fills `strings_missing_fraction` (a combiner loss is strings lost: a 10% step is about 11 of a combiner's 112 strings), which feeds `available_fraction` and `hardware_adjusted_index`. 2107 keeps its string counts.
- **Why:**
  - Steps are clear against noise: a healthy combiner's level moves about 1% from day to day; outages step 10-18% (1.09, 2.06, 2.08, 2.10, 2.12 for months) or to 0 (1.11 in November 2024).
  - The pipeline saw none of this: 9068 has no string counts, so hardware-adjusted index treated every combiner as healthy.
  - Single strings can't be counted, unlike 2107: one string is under 1% of a combiner.
- **Inferred:** c2.01 carries about 6.2% of inverter 2 (3.1% of the plant). The monthly estimate ranges from 3% to 8.5% because inverter 1 runs lower against inverter 2 each spring (2024 and 2025) for a reason not yet found. Sizing it like the median combiner would give 8%.
- **Result:** the combiner levels read as a maintenance log. On 2024-10-31, 1.03, 1.07, 1.08 and 1.10 were restored and 1.11 went off until 11-22; 1.02, 1.04, 1.05 and 1.12 were restored in January 2025. Missing DC costs 3.2-8.3% of modeled energy per month (481 MWh over 16 months, most of it c2.01). The hardware-adjusted index rises from 0.945 to 0.991, so with the equipment state accounted for the model is close for 9068; months range from 0.917 (April 2025) to 1.035.
- **Considered:**
  - Peers only within the inverter: a combiner's reference then follows its inverter's other faults and misses 1.07 and 1.10's ten-month step.
  - Peers across the plant without the inverter shift: counts inverter-wide effects as combiner loss.
  - Counting strings per combiner (too small to see); using the voltages (unnecessary within an inverter).

## 31. 2107 keeps the PVWatts default losses; their effect is reported, not tuned (2026-12-21)

- **Decision:** 2107 keeps `dc_losses_pct` 11.42 (PVWatts defaults without availability), `eta_inv_nom` 0.96 and `gamma_pdc` -0.40 %/C, all marked assumed. `bin/loss_sensitivity_2107.py` reports how the indexes move with them:

  | Assumption | Performance index | Hardware-adjusted |
  |---|---|---|
  | As built (11.42%, 0.96, -0.40 %/C) | 1.007 | 1.089 |
  | No shading term (8.42%) | 0.975 | 1.054 |
  | No shading or soiling term (6.42%) | 0.955 | 1.033 |
  | Full PVWatts default with availability (14.08%) | 1.038 | 1.122 |
  | Inverter efficiency 0.98 (TRIO-27.6 class) | 0.987 | 1.067 |
  | No shading term and efficiency 0.98 | 0.956 | 1.034 |
  | Temperature coefficient -0.35 %/C | 0.996 | 1.077 |
  | Temperature coefficient -0.45 %/C | 1.018 | 1.101 |

- **Why:** the 2107 model runs about 9% low with healthy hardware. Plausible site-specific values (no shading found, a modern inverter) close most of that gap, but nothing measured pins them down, and fitting losses to make the index 1 would hide whatever else is wrong (sensor calibration is unknown). Defaults keep the model reproducible and the gap visible.
- **Later:** the losses-range idea (site-specific shading from terrain and imagery, a loss slider) replaces this with estimates.

## 32. Dashboard: Streamlit, an overview plus detail tabs, status first (2026-12-28)

- **Decision:**
  - The dashboard is a Streamlit app (`dashboard/app.py`) with an overview and a detail tab each for hardware, panels and data.
  - It is built to be read by exception. The overview shows a status for each part of the plant, green when it is within tolerance and amber or red when it isn't, and each status leads to its details.
- **Why:** Mike wants an interactive dashboard that lets people drill down. In the long run a solar system mostly operates within tolerance, so someone checking on it needs to see that it is green and move on. They want details only when something shows red.
- **Considered:**
  - A static HTML page written by Dagster and hosted on GitHub Pages: nothing to run, but less suited to drilling down.
  - Evidence (SQL and Markdown pages over DuckDB): adds Node.js and gives less control over custom views.
  - One long page with a hardware section and a panel section: shows every detail all the time, whether or not anything is wrong.
- **How it gets data:** the Dagster asset `dashboard/extracts` writes daily Parquet extracts of the marts to `data/dashboard/`, and the app reads only those. DuckDB allows one writing process, so an app holding the warehouse open could block a pipeline run.
- **Tolerances** (in `dashboard/metrics.py`, agreed 2026-12-28). They began as judgment calls and were then checked against both plants' history:
  - Panels: the last 30 days' hardware-adjusted index against the plant's own typical day, amber from 5% below and red from 10%.
    - Against its own level, because each plant's model has its own offset (2107's index is 1.09).
    - Over 30 days, because a single day is too noisy: one day in ten falls outside about -5% to +4% (2107) or -13% to +7% (9068, before decision 33).
    - The 30-day line is more than 5% low on about 6% of days for each plant and more than 10% low on about 1%, nearly all in winter, when snow and low sun make the index less reliable. Panels wear about 0.5% a year, so this catches dirt or a fault, not aging.
  - Data: usable share of daylight over the last 30 days, amber under 70% and red under 50%. Low sun alone excludes up to 24% of daylight in December, so a healthy winter month reads about 76%. 50% is a round number.
  - Units: red when one is off, dead or stuck on its last graded day; amber when one is reduced. "Reduced" comes from the health checks: a combiner 5% or more below its own level, where healthy ones move about 1% from day to day.
  - Silent units: amber after one day without data while others of their type report (Mike's choice; the first value was 14 days). A gap that hits the whole plant isn't counted here: it shows under data.
  - Output limits: amber, never red, however much they cost. A limit is probably set for a reason, so it is a prompt to check whether it is set wrong or inefficiently, not an emergency (Mike's reasoning). Turning a unit red above 10% of its expected output was considered and dropped.
  - Trackers count only if they lost at least 1 kWh that day, about 1% of what a tracker's panels make.
- **Not settled:** where the app is hosted. Hosting needs the extracts published somewhere, since `data/` stays out of the repo.

## 33. Detect output limits and inverter module outages (2026-12-28)

- **Decision:**
  - `int_inverter_limit_15m` finds when something holds an inverter below what its panels could give, from its DC voltage. An inverter makes less than it could by moving its panels to a higher voltage. Clouds, dirt and snow cut the output without raising the voltage much.
    - Normal voltage is a straight line in module temperature, fitted per inverter.
    - An interval is held when the voltage is at least 5% above normal, plus 0.15% for each 1% of output missing.
    - A day has a limit when at least 5 intervals are held at a steady level (vars `limit_*`).
  - `int_module_status_15m` tracks 9068's eight inverter power modules. A limit with a module off is put down to the module; otherwise it is a `power_limit`.
  - The loss is the modeled output above the ceiling (`fct_inverter_limits_15m`), reported as `power_limit_kwh` and `modules_off_kwh` and taken out of `modeled_available_ac_kw`.
  - A power limit lasts until the inverter goes 5% above its last ceiling. A dim day that never reaches the ceiling doesn't end it.
  - c2.01's size (decision 30) now ignores days with a limit.
- **Why:**
  - Mike wants anything that shortens the time to find and fix a fault. A limit, a failed module and dirty panels all look like "low output" but need different people.
  - Inverters are otherwise graded against each other, which can't see a limit that hits both.
- **Found:**
  - 2024-09-12 to 09-23: output held to about half of rating (41 MWh).
  - From late February 2025 on inverter 1 and April 5 on inverter 2, to the end of the data: held to about 1,610 kW of 1,904 (62 MWh).
  - Module 1.3 off 2024-04-13 to 04-23 and modules 2.2 to 2.4 off on 2024-10-15 (15 MWh). Module 2.3 off 2024-01-05 to 01-12 cost nothing: in January the other three could carry the load.
- **Corrects earlier readings:**
  - Most of 9068's 2025 decline was this limit, not dirt, wear or sensor drift. April 2025's hardware-adjusted index goes from 0.917 to 0.982, against 1.003 in April 2024. About 2% remains in February to April.
  - Inverter 1's dip against inverter 2 in spring 2025 was the limit reaching inverter 1 first. In spring 2024, module 1.3 explains part of April.
  - The voltages were called unnecessary in decision 30. That holds for comparing combiners within an inverter, not for this.
  - c2.01 is now sized at 6.9% of inverter 2 (was 6.2%). 9068's hardware-adjusted index over 16 months is 1.006 (was 0.991).
- **Not known:** who or what set the limits. The data can't tell a grid operator's instruction from an inverter protecting itself.
- **Limitation:** while a limit is in force, output says little about the panels, so panel health rests on the hours below the ceiling.
