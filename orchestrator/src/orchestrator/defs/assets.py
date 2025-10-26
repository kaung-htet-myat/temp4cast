from pathlib import Path
from datetime import datetime
import pytz
from typing import Tuple
from dagster import (
    multi_asset,
    AssetExecutionContext, 
    Output,
    AssetOut,
    MetadataValue
)
import pandas as pd
import requests
from typing import Dict, Any
from google.cloud import bigquery

from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, dbt_assets, DbtProject, DagsterDbtTranslator

from .resources import OpenMeteoAPIConfig, GCSConfig, BigQueryConfig, BigQueryClientResource


VARIABLES = [
    'temperature_2m',
    'relative_humidity_2m',
    'dew_point_2m',
    'precipitation',
    'wind_speed_10m',
    'wind_direction_10m'
]
TIMEZONE = "Asia/Bangkok"


@multi_asset(
    outs={
        "hourly_meteo_data": AssetOut(
            io_manager_key="gcs_parquet_io_manager",
            description="Fetches hourly weather data from openmeteo",
        ),
        "forecast_meteo_data": AssetOut(
            io_manager_key="gcs_parquet_io_manager",
            description="Fetches next 24h weather data from openmeteo",
        ),
    },
    group_name="ingestion",
)
def fetch_hourly_meteo_data(context: AssetExecutionContext, openmeteo_api_config: OpenMeteoAPIConfig) -> Tuple[Output[pd.DataFrame], Output[pd.DataFrame]]:
    # Request hourly data from openmeteo
    openmeteo_api_url = openmeteo_api_config.api_url
    latitude = openmeteo_api_config.latitude
    longitude = openmeteo_api_config.latitude

    now = pd.Timestamp.now(tz='Asia/Bangkok')

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "timezone": TIMEZONE,
        "current": VARIABLES,
        "hourly": VARIABLES,
    }
    response = requests.get(openmeteo_api_url, params=params)

    if response.status_code == 200:
        data = response.json()
        current_data = data['current']
        cur_datetime = pd.to_datetime(current_data['time'])

        if not cur_datetime.hour == now.hour:
            context.log.error("current hr data is missing.")
            raise
        
        cur_df = pd.DataFrame({
            'data_date': [cur_datetime,],
            'temperature_2m': [current_data['temperature_2m'],],
            'relative_humidity_2m': [current_data['relative_humidity_2m'],],
            'dew_point_2m': [current_data['dew_point_2m'],],
            'precipitation': [current_data['precipitation'],],
            'wind_speed_10m': [current_data['wind_speed_10m'],],
            'wind_direction_10m': [current_data['wind_direction_10m'],],
        })
        cur_df['data_date'] = cur_df['data_date'].dt.tz_localize(TIMEZONE)
        cur_df['data_date'] = cur_df['data_date'].astype(f'datetime64[us, {TIMEZONE}]')
        # cur_df = cur_df.set_index('data_date')

        cur_df = cur_df.astype({
            "temperature_2m": "float32",
            "relative_humidity_2m": "float32",
            "dew_point_2m": "float32",
            "precipitation": "float32",
            "wind_speed_10m": "float32",
            "wind_direction_10m": "int32",
        })

        forecast_data = data['hourly']
        forecast_datetime = [pd.to_datetime(t) for t in forecast_data['time']]

        forecast_df = pd.DataFrame({
            'data_date': [cur_datetime]*len(forecast_datetime),
            'forecast_date': forecast_datetime,
            'temperature_2m': forecast_data['temperature_2m'],
            'relative_humidity_2m': forecast_data['relative_humidity_2m'],
            'dew_point_2m': forecast_data['dew_point_2m'],
            'precipitation': forecast_data['precipitation'],
            'wind_speed_10m': forecast_data['wind_speed_10m'],
            'wind_direction_10m': forecast_data['wind_direction_10m'],
        })
        forecast_df['forecast_date'] = forecast_df['forecast_date'].dt.tz_localize(TIMEZONE).dt.floor('us')
        forecast_df = forecast_df.set_index('forecast_date')
        forecast_df = forecast_df.loc[now:now+pd.Timedelta(hours=24), :]
        forecast_df = forecast_df.reset_index()
        forecast_df['forecast_date'] = forecast_df['forecast_date'].astype(f'datetime64[us, {TIMEZONE}]')

        forecast_df['data_date'] = forecast_df['data_date'].dt.tz_localize(TIMEZONE).dt.floor('us')
        forecast_df['data_date'] = forecast_df['data_date'].astype(f'datetime64[us, {TIMEZONE}]')

        forecast_df = forecast_df.astype({
            "temperature_2m": "float32",
            "relative_humidity_2m": "float32",
            "dew_point_2m": "float32",
            "precipitation": "float32",
            "wind_speed_10m": "float32",
            "wind_direction_10m": "int32",
        })

        return (
            Output(
                cur_df,
                output_name="hourly_meteo_data",
                metadata={
                    "rows": len(cur_df),
                    "columns": len(cur_df.columns),
                    "preview": MetadataValue.md(cur_df.head().to_markdown()),
                }
            ),
            Output(
                forecast_df,
                output_name="forecast_meteo_data",
                metadata={
                    "rows": len(forecast_df),
                    "columns": len(forecast_df.columns),
                    "preview": MetadataValue.md(forecast_df.head().to_markdown()),
                }
            )
        )
    else:
        context.log.error("Error invoking open-meteo endpoint.")
        raise


# Load data from GCS to BigQuery
@multi_asset(
    outs={
        "bq_landing_hourly_meteo_data_from_gcs": AssetOut(
            description="BigQuery landing table for hourly meteo data (loaded from GCS)",
        ),
        "bq_landing_forecast_meteo_data_from_gcs": AssetOut(
            description="BigQuery landing table for forecast meteo data (loaded from GCS)",
        ),
    },
    group_name="warehouse",
    deps=["hourly_meteo_data", "forecast_meteo_data"],  # Wait for GCS files to be created
)
def load_to_bigquery_from_gcs(
    context: AssetExecutionContext,
    gcs_config: GCSConfig,
    bigquery_config: BigQueryConfig,
    bigquery_client_resource: BigQueryClientResource,
) -> Tuple[Output[Dict[str, Any]], Output[Dict[str, Any]]]:
    """
    Alternative approach: Load data directly from GCS to BigQuery
    without loading into memory. More efficient and avoids IO Manager issues.
    """
    bq_config = bigquery_config
    bq_client: bigquery.Client = bigquery_client_resource.get_client()
    
    tz = pytz.timezone('Asia/Bangkok')
    now = datetime.now(tz)
    gcs_bucket = gcs_config.bucket_name
    
    # Hourly data GCS URI pattern
    hourly_gcs_uri = (
        f"gs://{gcs_bucket}/hourly_meteo_data/"
        f"{now.year}/{now.month:02d}/{now.day:02d}/*.parquet"
    )
    
    # Forecast data GCS URI pattern
    forecast_gcs_uri = (
        f"gs://{gcs_bucket}/forecast_meteo_data/"
        f"{now.year}/{now.month:02d}/{now.day:02d}/*.parquet"
    )
    
    hourly_table_id = f"{bq_config.project_id}.{bq_config.dataset_id}.{bq_config.landing_meteo_table}"
    forecast_table_id = f"{bq_config.project_id}.{bq_config.dataset_id}.{bq_config.landing_forecast_table}"
    
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        autodetect=True,
    )
    
    try:
        # Load hourly data from GCS
        context.log.info(f"Loading main data from GCS: {hourly_gcs_uri} to {hourly_table_id}")
        hourly_job = bq_client.load_table_from_uri(
            hourly_gcs_uri,
            hourly_table_id,
            job_config=job_config,
        )
        hourly_job.result()
        hourly_table = bq_client.get_table(hourly_table_id)
        
        context.log.info(
            f"Loaded {hourly_job.output_rows} rows from GCS."
            f"Main table now has {hourly_table.num_rows} total rows."
        )
        
        # Load forecast data from GCS
        context.log.info(f"Loading forecast data from GCS: {forecast_gcs_uri} to {forecast_table_id}")
        forecast_job = bq_client.load_table_from_uri(
            forecast_gcs_uri,
            forecast_table_id,
            job_config=job_config,
        )
        forecast_job.result()
        forecast_table = bq_client.get_table(forecast_table_id)
        
        context.log.info(
            f"Loaded {forecast_job.output_rows} rows from GCS. "
            f"forecast data table now has {forecast_table.num_rows} total rows."
        )
        
        hourly_output = Output(
            value={
                "table_id": hourly_table_id,
                "gcs_source": hourly_gcs_uri,
                "rows_loaded": hourly_job.output_rows,
                "total_rows": hourly_table.num_rows,
            },
            output_name="bq_landing_hourly_meteo_data_from_gcs",
            metadata={
                "table_id": hourly_table_id,
                "rows_loaded": hourly_job.output_rows,
                "gcs_source": hourly_gcs_uri,
            }
        )
        
        forecast_output = Output(
            value={
                "table_id": forecast_table_id,
                "gcs_source": forecast_gcs_uri,
                "rows_loaded": forecast_job.output_rows,
                "total_rows": forecast_table.num_rows,
            },
            output_name="bq_landing_forecast_meteo_data_from_gcs",
            metadata={
                "table_id": forecast_table_id,
                "rows_loaded": forecast_job.output_rows,
                "gcs_source": forecast_gcs_uri,
            }
        )
        
        return (hourly_output, forecast_output)
        
    except Exception as e:
        context.log.error(f"Failed to load from GCS to BigQuery: {e}")
        raise


# dbt assets
PROJECT_ROOT = Path(__file__).parent.parent

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"
DBT_PROFILES_DIR = PROJECT_ROOT / "dbt_project"

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROFILES_DIR,
)

class MeteoDbtTranslator(DagsterDbtTranslator):
    def get_group_name(self, dbt_resource_props):
        return "weather_transformations"

@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=MeteoDbtTranslator(),
    name="temp4cast_dbt_models"
)
def meteo_dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()