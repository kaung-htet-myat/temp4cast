{{
    config(
        materialized='incremental',
        unique_key=['forecast_date'],
        partition_by={
            'field': 'data_date',
            'data_type': 'timestamp',
            'granularity': 'day'
        }
    )
}}

with forecasts as (
    select * from {{ ref('stg_forecast_meteo_data') }}
    {% if is_incremental() %}
    where _metadata_inserted_at > (select max(data_date) from {{ this }})
    {% endif %}
),

-- Calculate lags and features
features as (
    select
        temperature_2m,
        relative_humidity_2m,
        dew_point_2m,
        precipitation,
        wind_speed_10m,
        wind_direction_10m,
        
        lag(temperature_2m, 3) over (
            order by data_date
        ) as temp_2m_3h,

        lag(temperature_2m, 6) over (
            order by data_date
        ) as temp_2m_6h,

        lag(temperature_2m, 12) over (
            order by data_date
        ) as temp_2m_12h,
        
        -- Time features
        extract(hour from data_date) as hour_of_day,
        extract(dayofweek from data_date) as day_of_week,
        extract(month from data_date) as month,
        
        data_date,
        forecast_date,
        _metadata_inserted_at,
        current_timestamp() as dbt_updated_at
        
    from forecasts
)

select * from features