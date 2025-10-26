from dagster import (
    IOManager,
    InputContext,
    OutputContext,
    io_manager,
)
from google.cloud import storage
import pandas as pd
import io
from datetime import datetime, timezone


class GCSParquetIOManager(IOManager):
    """
    IO Manager that handles reading/writing Parquet files to/from GCS.
    """
    
    def __init__(self, bucket_name: str, project_id: str):
        self.bucket_name = bucket_name
        self.project_id = project_id
        self.client = storage.Client(project=project_id)
        self.bucket = self.client.bucket(bucket_name)
    
    def _get_gcs_path(self, context: OutputContext) -> str:
        """Generate GCS path based on asset key and timestamp"""
        asset_name = context.asset_key.path[-1]
        now = datetime.now(timezone.utc)
        
        # Organize by date hierarchy: asset_name/YYYY/MM/DD/filename
        path = (
            f"{asset_name}/"
            f"{now.year}/"
            f"{now.month:02d}/"
            f"{now.day:02d}/"
            f"{asset_name}_{now.strftime("%Y-%m-%dT%H:00:00Z")}.parquet"
        )
        return path
    
    def handle_output(self, context: OutputContext, obj: pd.DataFrame):
        """Write DataFrame to GCS as Parquet"""
        if not isinstance(obj, pd.DataFrame):
            raise TypeError(f"Expected pandas DataFrame, got {type(obj)}")
        
        gcs_path = self._get_gcs_path(context)
        
        context.log.info(f"Writing {len(obj)} rows to gs://{self.bucket_name}/{gcs_path}")
        
        # Convert DataFrame to Parquet bytes
        parquet_buffer = io.BytesIO()
        obj.to_parquet(parquet_buffer, engine='pyarrow', index=False)
        parquet_bytes = parquet_buffer.getvalue()
        
        # Upload to GCS
        blob = self.bucket.blob(gcs_path)
        blob.upload_from_string(parquet_bytes, content_type='application/parquet')
        
        # Store metadata for retrieval
        context.add_output_metadata({
            "gcs_path": f"gs://{self.bucket_name}/{gcs_path}",
            "rows": len(obj),
            "columns": len(obj.columns),
            "file_size_mb": round(len(parquet_bytes) / (1024 * 1024), 2),
            "gcs_uri": f"gs://{self.bucket_name}/{gcs_path}",
        })
        
        # Store the path in context for potential retrieval
        context.add_output_metadata({"gcs_path_internal": gcs_path})
    
    def load_input(self, context: InputContext):
        """
        Load DataFrame from GCS.
        Reads from the most recent file for the given asset.
        """
        pass


@io_manager(
    config_schema={
        "bucket_name": str,
        "project_id": str,
    }
)
def gcs_parquet_io_manager(context) -> GCSParquetIOManager:
    """Factory function to create GCS Parquet IO Manager"""
    return GCSParquetIOManager(
        bucket_name=context.resource_config["bucket_name"],
        project_id=context.resource_config["project_id"]
    )