import os
from functools import lru_cache

from governa.openmetadata_client import OpenMetadataClient
from governa import s3_client


@lru_cache(maxsize=1)
def get_om_client() -> OpenMetadataClient:
    return OpenMetadataClient(
        host=os.getenv("OPENMETADATA_HOST", "http://localhost:8585"),
        token=os.getenv("OPENMETADATA_TOKEN", ""),
    )


def get_schema_bucket() -> str:
    return s3_client.SCHEMA_BUCKET


def get_samples_bucket() -> str:
    return s3_client.SAMPLES_BUCKET
