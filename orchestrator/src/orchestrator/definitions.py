import os
from dagster import Definitions
from google.cloud import storage

from .defs.assets import fetch_hourly_meteo_data, load_to_bigquery_from_gcs, meteo_dbt_models
from .defs.schedules import hourly_api_schedule
from .defs.resources import OpenMeteoAPIConfig, GCSConfig, BigQueryConfig, BigQueryClientResource, get_dbt_resource
from .defs.io_managers import gcs_parquet_io_manager
from .defs.sensors import gcs_new_file_sensor, meteo_data_sensor
from .defs.jobs import meteo_dbt_job


# Initialize GCS client
gcs_client = storage.Client(project=os.getenv("GCP_PROJECT", ""))

defs = Definitions(
    assets=[
        fetch_hourly_meteo_data,
        load_to_bigquery_from_gcs,
        meteo_dbt_models
    ],
    schedules=[hourly_api_schedule],
    sensors=[
        gcs_new_file_sensor,
        meteo_data_sensor
    ],
    jobs=[
        meteo_dbt_job
    ],
    resources={
        "openmeteo_api_config": OpenMeteoAPIConfig(
            api_url=os.getenv("OPENMETEO_API_URL", ""),
            latitude=os.getenv("LATITUDE", ""),
            longitude=os.getenv("LONGITUDE", ""),
        ),
        "gcs_config": GCSConfig(
            bucket_name=os.getenv("GCS_BUCKET", ""),
            project_id=os.getenv("GCP_PROJECT", ""),
        ),
        "gcs_parquet_io_manager": gcs_parquet_io_manager.configured({
            "bucket_name": os.getenv("GCS_BUCKET", ""),
            "project_id": os.getenv("GCP_PROJECT", ""),
        }),
        "bigquery_config": BigQueryConfig(
            project_id=os.getenv("GCP_PROJECT", ""),
            dataset_id=os.getenv("BQ_LANDING_DATASET", "landing"),
            landing_meteo_table=os.getenv("BQ_LANDING_HOURLY_TABLE", "hourly_meteo_data"),
            landing_forecast_table=os.getenv("BQ_LANDING_FORECAST_TABLE", "forecast_meteo_data"),
        ),
        "bigquery_client_resource": BigQueryClientResource(
            project_id=os.getenv("GCP_PROJECT", ""),
        ),
        "dbt": get_dbt_resource()
    },
)