"""dbt models, seeds and tests as Dagster assets and asset checks.

The dbt project is split around the Python assets. Dagster runs each asset definition
as one step, so dbt work that comes before solar_position and dbt work that needs it
must be separate definitions:

  dbt_staging (seeds, staging)
    -> solar_position (Python)
    -> dbt_intermediate (intermediate)
    -> modeled_output (Python, pvlib)
    -> dbt_marts (marts)
"""

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from solar_monitor import config

dbt_project = DbtProject(project_dir=config.DBT_PROJECT_DIR, profiles_dir=config.DBT_PROJECT_DIR)
# Under `dagster dev`, re-parse the dbt project on load so model edits show up.
dbt_project.prepare_if_dev()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select="resource_type:seed path:models/staging",
    name="dbt_staging",
)
def dbt_staging(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    # First step to open the warehouse; DuckDB creates the file but not its folder.
    config.WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select="path:models/intermediate",
    name="dbt_intermediate",
)
def dbt_intermediate(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    select="path:models/marts",
    name="dbt_marts",
)
def dbt_marts(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=dbt_project)
