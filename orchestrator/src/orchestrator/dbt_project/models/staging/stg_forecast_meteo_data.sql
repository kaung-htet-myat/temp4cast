{{
    config(
        materialized='view'
    )
}}

with source_data as (
    select
        *
    from {{ source('landing', 'forecast_meteo_data') }}
    {% if is_incremental() %}
    where _metadata_inserted_at > (select max(data_date) from {{ this }})
    {% endif %}
),

cleaned as (
    select
        temperature_2m,
        relative_humidity_2m,
        dew_point_2m,
        precipitation,
        wind_speed_10m,
        wind_direction_10m,
        data_date,
        forecast_date,
        _metadata_inserted_at
    from source_data
)

select * from cleaned