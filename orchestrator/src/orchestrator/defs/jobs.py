from dagster import define_asset_job, AssetSelection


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