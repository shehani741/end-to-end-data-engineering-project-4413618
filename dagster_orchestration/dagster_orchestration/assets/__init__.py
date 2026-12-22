import os

from dagster import AssetExecutionContext, EnvVar
from dagster_airbyte import (
    AirbyteWorkspace,
    DagsterAirbyteTranslator,
    build_airbyte_assets_definitions,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

# dbt
dbt_project = DbtProject(
    project_dir=os.environ["DBT_PROJECT_DIR"],
    profiles_dir=os.environ["DBT_PROFILES_DIR"],
)
dbt_project.prepare_if_dev()


@dbt_assets(manifest=dbt_project.manifest_path)
def big_star_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


# Airbyte
airbyte_workspace = AirbyteWorkspace(
    rest_api_base_url="http://localhost:8000/api/public/v1",
    configuration_api_base_url="http://localhost:8000/api/v1",
    workspace_id=EnvVar("AIRBYTE_WORKSPACE_ID"),
    client_id=EnvVar("AIRBYTE_CLIENT_ID"),
    client_secret=EnvVar("AIRBYTE_CLIENT_SECRET"),
)


class RawDataTranslator(DagsterAirbyteTranslator):
    # Names each table raw_data/<table>, so it links up with the dbt sources
    def get_asset_spec(self, props):
        spec = super().get_asset_spec(props)
        return spec.replace_attributes(key=["raw_data", props.table_name])


airbyte_assets = build_airbyte_assets_definitions(
    workspace=airbyte_workspace,
    dagster_airbyte_translator=RawDataTranslator(),
)

resources = {
    "dbt": DbtCliResource(project_dir=dbt_project),
    "airbyte": airbyte_workspace,
}