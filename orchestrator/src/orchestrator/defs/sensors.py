import json
import pytz
from dagster import (
    sensor,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    SensorResult,
    DefaultSensorStatus,
    AssetSelection,
)
from google.cloud import storage, bigquery
from datetime import datetime, timedelta

from .resources import GCSConfig
from .jobs import meteo_dbt_job


@sensor(
    name="gcs_file_sensor",
    asset_selection=AssetSelection.assets("bq_landing_hourly_meteo_data_from_gcs", "bq_landing_forecast_meteo_data_from_gcs"),
    default_status=DefaultSensorStatus.STOPPED,  # Enable manually
    minimum_interval_seconds=60,  # Check every minute
)
def gcs_new_file_sensor(context: SensorEvaluationContext, gcs_config: GCSConfig):
    """
    Sensor that triggers BigQuery load when new files appear in GCS.
    """

    # Get GCS client
    project_id = gcs_config.project_id
    bucket_name = gcs_config.bucket_name
    
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    context.log.info(f"bucket: {bucket}")
    
    # Get cursor
    tz = pytz.timezone("Asia/Bangkok")
    cursor_data = json.loads(context.cursor) if context.cursor else {}
    last_check = cursor_data.get("last_check", (datetime.now(tz) - timedelta(hours=24)).isoformat())
    last_check_dt = datetime.fromisoformat(last_check)
    
    # Check both folders
    hourly_prefix = "hourly_meteo_data"
    forecast_prefix = "forecast_meteo_data"
    
    # Check hourly data files
    hourly_blobs = bucket.list_blobs(prefix=hourly_prefix)
    context.log.info(f"hourly blobs: {hourly_blobs}")
    new_hourly_files = []
    for blob in hourly_blobs:
        if blob.name.endswith('.parquet') and blob.time_created > last_check_dt:
            new_hourly_files.append(blob.name)
    context.log.info(f"hourly files: {new_hourly_files}")
    
    # Check forecast files
    forecast_blobs = bucket.list_blobs(prefix=forecast_prefix)
    context.log.info(f"forecast blobs: {forecast_blobs}")
    new_forecast_files = []
    for blob in forecast_blobs:
        if blob.name.endswith('.parquet') and blob.time_created > last_check_dt:
            new_forecast_files.append(blob.name)
    context.log.info(f"forecast files: {new_forecast_files}")
    
    # Only trigger if BOTH have new files
    if new_hourly_files and new_forecast_files:
        context.log.info(
            f"Found new files in both folders - "
            f"Hourly: {len(new_hourly_files)}, Forecast: {len(new_forecast_files)}"
        )
        
        # Update cursor
        new_cursor = json.dumps({
            "last_check": datetime.now(tz).isoformat(),
            "hourly_files": len(new_hourly_files),
            "forecast_files": len(new_forecast_files),
        })
        
        # Trigger multi-asset run
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"landing_data_{datetime.now(tz).strftime('%Y%m%d_%H%M%S')}",
                    tags={
                        "sensor": "gcs_file_sensor",
                        "main_files": str(len(new_hourly_files)),
                        "metadata_files": str(len(new_forecast_files)),
                    },
                )
            ],
            cursor=new_cursor,
        )
    elif new_hourly_files or new_forecast_files:
        return SensorResult(
            skip_reason=f"Waiting for both folders to have new files. "
                       f"Hourly: {len(new_hourly_files)}, Forecast: {len(new_forecast_files)}"
        )
    
    return SensorResult(skip_reason="No new files found in either folder")


# dbt sensor
@sensor(
    job=meteo_dbt_job,
    minimum_interval_seconds=60,
    name="meteo_data_sensor",
    description="Trigger dbt transformations with cursor-based tracking",
)
def meteo_data_sensor(context: SensorEvaluationContext):
    """
    Sensor with cursor-based tracking to avoid duplicate runs.
    
    Uses the cursor to track the last processed timestamp and only triggers
    when new data arrives after that timestamp.
    """
    client = bigquery.Client()
    
    # Get cursor
    tz = pytz.timezone("Asia/Bangkok")
    cursor_data = json.loads(context.cursor) if context.cursor else {}
    last_check = cursor_data.get("last_check", (datetime.now(tz) - timedelta(hours=24)).isoformat())
    last_check_dt = datetime.fromisoformat(last_check)

    hourly_query = f"""
    SELECT 
      COALESCE(MAX(data_date), TIMESTAMP('1970-01-01')) as latest_timestamp,
      COUNT(*) as row_count
    FROM `aq4cast.landing.hourly_meteo_data`
    WHERE data_date > TIMESTAMP('{last_check_dt}')
    """
    
    forecast_query = f"""
    SELECT 
      COALESCE(MAX(data_date), TIMESTAMP('1970-01-01')) as latest_timestamp,
      COUNT(*) as row_count
    FROM `aq4cast.landing.forecast_meteo_data`
    WHERE data_date > TIMESTAMP('{last_check_dt}')
    """
    
    try:
        hourly_result = list(client.query(hourly_query).result())[0]
        forecast_result = list(client.query(forecast_query).result())[0]

        latest_timestamp = hourly_result.latest_timestamp
        hourly_rows = hourly_result.row_count
        forecast_rows = forecast_result.row_count
        
        # No new data since last check
        if hourly_rows == 0 and forecast_rows == 0:
            return SkipReason(f"No new data since {last_check_dt}")
        
        context.log.info(
            f"New data since {last_check_dt}: {hourly_rows} hourly, {forecast_rows} forecast"
        )
        
        # Update cursor
        new_cursor = json.dumps({
            "last_check": datetime.now(tz).isoformat(),
            "hourly_rows": hourly_rows,
            "forecast_rows": forecast_rows,
        })
        
        return SensorResult(
            run_requests=[
                RunRequest(
                    run_key=f"meteo_{latest_timestamp.strftime('%Y%m%d_%H%M%S')}",
                    tags={
                        "hourly_rows": str(hourly_rows),
                        "forecast_rows": str(forecast_rows),
                        "triggered_by": "sensor",
                    }
                )
            ],
            cursor=new_cursor,
        )
        
    except Exception as e:
        context.log.error(f"Sensor error: {str(e)}")
        return SkipReason(f"Error checking for data: {str(e)}")