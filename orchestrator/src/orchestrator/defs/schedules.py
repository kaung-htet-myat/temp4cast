from dagster import ScheduleDefinition, DefaultScheduleStatus

hourly_api_schedule = ScheduleDefinition(
    name="hourly_meteo_ingestion",
    target=["hourly_meteo_data", "forecast_meteo_data"],
    cron_schedule="* * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
    description="Runs hourly to fetch meteo data from openmeteo and store in GCS",
)