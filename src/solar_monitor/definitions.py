"""Everything Dagster loads: `dagster dev` (from the repo root) finds this module
through [tool.dagster] in pyproject.toml."""

import dagster as dg

from solar_monitor.assets import landing
from solar_monitor.assets.dashboard import dashboard_extracts
from solar_monitor.assets.dbt import dbt_intermediate, dbt_marts, dbt_resource, dbt_staging
from solar_monitor.assets.modeled_output import modeled_output
from solar_monitor.assets.solar_position import solar_position

metadata_assets = [d for d in landing.metadata_defs if isinstance(d, dg.AssetsDefinition)
                   and not isinstance(d, dg.AssetChecksDefinition)]
metadata_checks = [d for d in landing.metadata_defs if isinstance(d, dg.AssetChecksDefinition)]

build_everything = dg.define_asset_job(
    "build_everything",
    selection=dg.AssetSelection.all(),
    description="Land the source files, build all dbt models and tests, and run the Python assets.",
)

defs = dg.Definitions(
    assets=[
        *landing.oedi_file_specs,
        *landing.raw_csv_assets,
        *metadata_assets,
        dbt_staging,
        solar_position,
        dbt_intermediate,
        modeled_output,
        dbt_marts,
        dashboard_extracts,
    ],
    asset_checks=[*landing.raw_csv_checks, *metadata_checks],
    jobs=[build_everything],
    resources={"dbt": dbt_resource},
    # DuckDB allows one writing process at a time, and dbt and the Python assets share
    # one database file, so steps run one at a time (each still in its own process).
    executor=dg.multiprocess_executor.configured({"max_concurrent": 1}),
)
