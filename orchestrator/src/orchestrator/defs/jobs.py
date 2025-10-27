import numpy as np
import pandas as pd
from google.cloud import bigquery
from dagster import job, op, In, Out, Config
from dagster import define_asset_job, AssetSelection

from .resources import BigQueryConfig, BigQueryClientResource


# Job that runs all dbt models
meteo_dbt_job = define_asset_job(
    name="meteo_dbt_job",
    selection=AssetSelection.groups("meteo_transformations"),
    description="Run dbt transformations on meteo data",
    tags={
        "pipeline": "meteo",
        "type": "transformation",
    }
)


class LoadFeaturesConfig(Config):
    cutoff_timestamp: str


# op to load temp and meteo features
@op(out=Out(dict))
def load_features(
        context,
        config: LoadFeaturesConfig,
        bigquery_config: BigQueryConfig,
        bigquery_client_resource: BigQueryClientResource):
    """Load temperature and meteo features from BigQuery"""
    bq_config = bigquery_config
    bq_client: bigquery.Client = bigquery_client_resource.get_client()
    
    # Load historical temperature data
    hourly_query = f"""
    SELECT *
    FROM `{bq_config.project_id}.{bq_config.dataset_id}.{bq_config.feature_meteo_table}`
    WHERE data_date <= TIMESTAMP('{config.cutoff_timestamp}')
    ORDER BY data_date DESC
    LIMIT 24
    """
    hourly_df = bq_client.query(hourly_query).to_dataframe()
    
    # Load meteo forecast data (historical + 24h forecast)
    forecast_query = f"""
    SELECT *
    FROM `{bq_config.project_id}.{bq_config.dataset_id}.{bq_config.feature_forecast_table}`
    WHERE forecast_date <= TIMESTAMP_ADD(TIMESTAMP('{config.cutoff_timestamp}'), INTERVAL 24 HOUR)
    ORDER BY forecast_date
    LIMIT 48
    """
    forecast_df = bq_client.query(forecast_query).to_dataframe()
    
    context.log.info(f"Loaded {len(hourly_df)} temperature records")
    context.log.info(f"Loaded {len(forecast_df)} weather forecast records")
    
    return {
        "hourly": hourly_df,
        "forecast": forecast_df,
        "cutoff_timestamp": config.cutoff_timestamp
    }


def _build_infer_row(history_df, forecast_df, t, exog_cols, time_cols, lags, target_col='temp'):
    row = {}

    for ex in exog_cols:
        row[ex] = forecast_df.loc[t, ex]
            
    for tc in time_cols:
        hour = t.hour
        row['hour_sin'] = np.sin(2*np.pi*hour/24)
        row['hour_cos'] = np.cos(2*np.pi*hour/24)

        dow = t.dayofweek
        row['dow_sin'] = np.sin(2*np.pi*dow/7)
        row['dow_cos'] = np.cos(2*np.pi*dow/7)

        doy = t.dayofyear
        row['doy_sin'] = np.sin(2*np.pi*doy/365)
        row['doy_cos'] = np.cos(2*np.pi*doy/365)
        
    for L in lags:
        ts = t - pd.Timedelta(hours=L)
        row[f'{target_col}_{L}'] = history_df.loc[ts, target_col]
        
    for ex in exog_cols:
        for L in lags:
            ts = t - pd.Timedelta(hours=L)
            row[f'{ex}_{L}'] = history_df.loc[ts, ex]

    return pd.DataFrame([row], index=[t])
    
    
# op to run temperature forecast
@op(ins={"features": In(dict)}, out=Out(pd.DataFrame))
def run_temperature_forecast(context, features):
    """Run timeseries forecasting model"""
    endog_cols = ['temperature_2m']
    exog_cols = [
        'relative_humidity_2m',
        'dew_point_2m',
        'precipitation',
        'wind_speed_10m',
        'wind_direction_10m',
        'temp_2m_3h',
        'temp_2m_6h',
        'temp_2m_12h'
    ]
    time_cols = [
        'hour_of_day',
        'day_of_week',
        'day_of_year'
    ]
    lags = [1,3,6,12]
    
    hourly_df = features["hourly"]
    forecast_df = features["forecast"]
    cutoff_timestamp = features["cutoff_timestamp"]
    
    # Run forecast
    context.log.info("Preparing features for forecasting...")
    
    cutoff = pd.to_datetime(cutoff_timestamp)
    start = cutoff + pd.Timedelta(hours=1)
    end   = start + pd.Timedelta(hours=24)

    horizon = pd.date_range(start, end, freq='h')
    
    # need to load model
    model = model.append(endog=hourly_df.loc[cutoff, endog_cols].values, exog=hourly_df.loc[cutoff, exog_cols].values)
    
    # store model predictions
    predictions = pd.Series()
    
    for i, t in enumerate(horizon):
        infer_row = _build_infer_row(hourly_df, forecast_df, t, exog_cols, time_cols, lags, endog_cols)
        
        # forecast 1 day
        pred = model.get_forecast(steps=1, exog=infer_row, index=infer_row.index)
        pred_val = pred.predicted_mean.iloc[0]
        
        # append prediction after historical data
        infer_row[endog_cols] = pred_val
        hourly_df.loc[t] = infer_row.loc[t]
        predictions.loc[t] = pred_val
    
    # Replace this with your actual model predictions
    forecast_df = pd.DataFrame({
        'forecast_timestamp': predictions.index,
        'predicted_temperature': predictions.values,
        'model_run_timestamp': pd.Timestamp.now()
    })
    
    context.log.info(f"Generated {len(forecast_df)} hourly forecasts")
    return forecast_df


@op(ins={"forecasts": In(pd.DataFrame)})
def store_forecasts_to_bigquery(
        context,
        forecasts: pd.DataFrame,
        bigquery_config: BigQueryConfig,
        bigquery_client_resource: BigQueryClientResource
    ):
    """Store forecasts back to BigQuery"""
    bq_config = bigquery_config
    bq_client: bigquery.Client = bigquery_client_resource.get_client()
    table_id = bq_config.prediction_table
    
    # Define schema if needed
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema=[
            bigquery.SchemaField("forecast_timestamp", "TIMESTAMP"),
            bigquery.SchemaField("predicted_temperature", "FLOAT64"),
            bigquery.SchemaField("model_run_timestamp", "TIMESTAMP"),
        ]
    )
    
    job = bq_client.load_table_from_dataframe(
        forecasts,
        table_id,
        job_config=job_config
    )
    job.result()  # Wait for job to complete
    
    context.log.info(f"Successfully stored {len(forecasts)} forecasts to {table_id}")


# Job that forecast next 24h temperature
@job
def temperature_forecast_job():
    """Job that loads features, runs forecast, and stores results"""
    features = load_features()
    forecasts = run_temperature_forecast(features)
    store_forecasts_to_bigquery(forecasts)