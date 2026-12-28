# solar_monitor

Compares what two solar plants should have produced with what they did produce, and finds the cause of the difference: a dead combiner, a stuck tracker, an inverter held below its rating, or the panels themselves.

It is a data pipeline over 42 million public sensor readings. Dagster orchestrates it, dbt and DuckDB clean and compare, pvlib models the expected output, and a Streamlit dashboard shows the result.

![Dashboard overview for the Colorado plant](docs/images/dashboard_overview.png)

| | System 2107 | System 9068 |
|---|---|---|
| Site | Arbuckle, California | Kersey, Colorado |
| Size (DC) | 893 kW | 4.7 MW |
| Mount | Fixed tilt | 224 single-axis trackers |
| Inverters | 24 string inverters | 2 central inverters, 24 combiners |
| Data used | January to November 2024 | January 2024 to April 2025 |

## The finding: it looked like worn panels, and it was a power limit

In April 2025 the Colorado plant's output, compared with what the model expected from that month's sunlight, was about 9% lower than a year earlier. That was after taking out every equipment fault the pipeline could see. It looked like dirt or aging panels, which would mean sending someone to wash or test them.

The DC voltage said otherwise. An inverter makes less power than it could by pushing its panels to a higher voltage. Dirt, cloud and wear lower the output without raising the voltage much. On these two clear days with similar sunlight, the later one has a flat top and a raised voltage:

![Two clear April days a year apart: similar sunlight, but in 2025 the output is cut off at about 3,250 kW while DC voltage is higher](docs/images/power_limit.png)

Something was holding the inverters to about 1,610 of their 1,904 kW: the first from late February 2025, the second from 5 April. The pipeline now detects this on its own. With the limit accounted for, the April gap shrinks from about 9% to 2%, and the limit's cost is known: 62 MWh by the end of the data. The same check found an earlier limit in September 2024 that cost 41 MWh.

The data can't say who set the limit or why. It may be deliberate, so the dashboard shows it as something to check, not as a fault.

### Where the Colorado plant's energy went

Losses over 16 months, against 9,869 MWh produced:

| Cause | MWh lost |
|---|---|
| Strings and combiners down (one combiner produced nothing in all 16 months) | 515 |
| Inverters off | 183 |
| Output held down | 104 |
| All trackers pointing off target (their clock ran about an hour ahead until March 2024) | 57 |
| Single trackers or blocks pointing off target | 28 |
| Inverter power modules off | 15 |

With these taken out, measured output is within 1% of the model over the whole period, and every month falls between 0.96 and 1.04 of it.

## How it works

```mermaid
flowchart TD
    files["OEDI files<br/>10 CSVs + metadata"] --> landing
    landing["<b>1. Landing</b> · Python<br/>CSV to Parquet, values untouched"] --> staging
    seeds["Seeds<br/>sensor choices, parameters, outages"] --> staging
    staging["<b>2. Staging</b> · dbt<br/>one row per reading, cleaned once"] --> sun
    sun["<b>3. Sun position</b> · pvlib"] --> inter
    inter["<b>4. Intermediate</b> · dbt<br/>15-minute grid, status of every<br/>inverter, module, combiner and tracker"] --> model
    model["<b>5. Expected output</b> · pvlib<br/>light on the array, cell temperature, DC, AC"] --> marts
    marts["<b>6. Marts</b> · dbt<br/>measured vs modeled, losses by cause"] --> extracts
    extracts["<b>7. Extracts</b> · Python<br/>small Parquet files"] --> app["Streamlit dashboard"]
```

The full asset graph, layer by layer, is in [notes/pipeline_flow.md](notes/pipeline_flow.md).

Some of the design choices, with the reasoning for all 33 in the [decisions log](notes/decisions.md):

- **Long staging.** The raw files have one column per sensor, up to 225 in one file. Staging turns them into one row per reading, so each cleaning rule is written once and covers every sensor, including ones added later.
- **pvlib stays outside dbt.** It runs as its own Dagster steps, which read from and write to DuckDB. That keeps SQL in dbt and physics in Python, and Dagster tracks lineage across both.
- **Facts live in seeds, logic in models.** Which sensor to trust, the plant's parameters and known outages are small CSV files with notes. Every model parameter records whether it came from metadata, was inferred from data, or is an assumption.
- **It fits on a laptop.** 42 million rows build in under 10 minutes within a 3 GB memory cap.

### Data quality

The source data has the problems real plant data has. The pipeline handles each one explicitly and keeps the raw value beside the cleaned one:

- Placeholder values that look like readings: 6,553.4 volts at night, trackers at exactly 0.0 degrees. 1.5 million readings nulled.
- An irradiance sensor that froze on one value for an hour or more on 129 days. It is now the backup, and a rule nulls any reading stuck that way.
- A thermocouple that read 3,276.7 degrees for 16 months, excluded with a note saying why.
- Local timestamps with daylight saving. Readings in the repeated hour are dropped, and a test rejects any hand-entered time that is ambiguous.
- Missing rows. Every 15-minute interval exists as a row, so a gap shows up as missing instead of disappearing from an average.

### Testing

- 16 Dagster checks on landing: metadata parsed in full, every column matched to a known metric.
- 68 dbt tests: unique keys, value ranges by sensor type, accepted statuses, and physical limits such as modeled output never exceeding the inverters' rating.
- A reconciliation test at 2107: the inverters' total must stay within 0 to 3% above the revenue meter. It runs 1.6% above, which fits cable and transformer losses.
- 24 pytest tests on the dashboard's rules for when something turns amber or red.

## The dashboard

It is built to be read by exception. Each part of the plant has a status, green when within tolerance, and each status leads to its details. Hardware problems and panel problems are kept apart, because they need different people.

![Hardware tab for the Colorado plant](docs/images/dashboard_hardware.png)

## How far to trust the model

The Colorado plant matches its model closely once equipment is accounted for. The California plant runs 9% above its model, and I have not tuned that away. The model uses the standard PVWatts loss assumptions, and the result depends on them:

| Assumption for 2107 | Hardware-adjusted index |
|---|---|
| As built: PVWatts defaults | 1.089 |
| No shading loss (none was found) | 1.054 |
| No shading loss, and 98% inverter efficiency instead of 96% | 1.034 |
| Temperature coefficient -0.35 %/°C instead of -0.40 | 1.077 |

Nothing in the data settles which values are right, so the defaults stay and changes over time matter more than the level. The month-to-month swing at 2107, for example, is mostly inverters and strings dropping out, not dirt.

Other limits:

- 9068's row spacing and tracking limits are inferred from its data, not documented.
- Its revenue meter readings are unusable, so its inverter totals have no independent check.
- About 2% of 9068's drop between spring 2024 and spring 2025 is still unexplained.

## Run it

You need [uv](https://docs.astral.sh/uv/), about 400 MB of downloads and 5 GB of disk space. The commands are for Linux or macOS.

```bash
git clone https://github.com/lungching/solar_monitor.git
cd solar_monitor
uv sync

# Download the source files from the OEDI data lake
base=https://oedi-data-lake.s3.amazonaws.com/pvdaq/2023-solar-data-prize
mkdir -p data/solar_prize_winners && cd data/solar_prize_winners
for f in electrical environment irradiance meter_15m; do
  curl -fO "$base/2107_OEDI/data/2107_${f}_data_2024.csv"
done
for f in ac_power dc_combiner environment irradiance meter tracker; do
  curl -fO "$base/9068_OEDI/data/9068_${f}_data_20240101_20250430.csv"
done
for id in 2107 9068; do curl -fO "$base/${id}_OEDI/metadata/${id}_system_metadata.json"; done
cd ../..

# Build everything, then open the dashboard
mkdir -p .dagster_home
(cd dbt && uv run dbt parse)
DAGSTER_HOME=$PWD/.dagster_home uv run dagster job execute -m solar_monitor.definitions -j build_everything
uv run streamlit run dashboard/app.py
```

`uv run dagster dev` shows the asset graph and test results in a browser. `uv run pytest` runs the dashboard tests.

## Repository layout

| Path | Contents |
|---|---|
| `src/solar_monitor/` | Dagster assets: landing, pvlib steps, dbt wiring, dashboard extracts |
| `dbt/` | Seeds, staging, intermediate and mart models, tests |
| `dashboard/` | Streamlit app |
| `bin/` | The analyses behind the modeling decisions |
| `notes/` | Decisions log and pipeline flow |
| `docs/` | Images, and an interactive pipeline map ([build script](docs/pipeline_flow/build.py)) |

## Data

Solar Data Prize systems 2107 and 9068, from the [Photovoltaic Data Acquisition (PVDAQ) Public Datasets](https://data.openei.org/submissions/4568), NREL, 2021, [doi:10.25984/1846021](https://doi.org/10.25984/1846021), listed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The data itself is not in this repository.

## License

The code is under the [MIT license](LICENSE). The source data has its own license, listed above.
