from pathlib import Path
from dagster_dbt import DbtCliResource
from dagster import ConfigurableResource
from google.cloud import bigquery


class OpenMeteoAPIConfig(ConfigurableResource):
    """Configuration for OpenAQ API settings"""
    api_url: str = ""
    latitude: str
    longitude: str


class GCSConfig(ConfigurableResource):
    """Configuration for GCS settings"""
    bucket_name: str
    project_id: str


class BigQueryConfig(ConfigurableResource):
    """Configuration for BigQuery settings"""
    project_id: str
    dataset_id: str = "landing"
    landing_meteo_table: str = "hourly_meteo_data"
    landing_forecast_table: str = "hourly_forecast_data"
    feature_meteo_table: str = "hourly_meteo_features"
    feature_forecast_table: str = "forecast_meteo_features"
    prediction_table: str = "predictions"


class BigQueryClientResource(ConfigurableResource):
    """BigQuery client resource"""
    project_id: str
    
    def get_client(self) -> bigquery.Client:
        """Returns a BigQuery client"""
        return bigquery.Client(project=self.project_id)


# dbt resources
PROJECT_ROOT = Path(__file__).parent.parent

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"
DBT_PROFILES_DIR = PROJECT_ROOT / "dbt_project"


def get_dbt_resource() -> DbtCliResource:
    """
    Configure and return the dbt CLI resource.
    """
    return DbtCliResource(
        project_dir=DBT_PROJECT_DIR,
        profiles_dir=DBT_PROFILES_DIR,
    )