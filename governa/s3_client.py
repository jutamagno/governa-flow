import os
import boto3
from botocore.config import Config


LOCALSTACK_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

SCHEMA_BUCKET = os.getenv("GOVERNA_SCHEMA_BUCKET", "governa-schemas")
SAMPLES_BUCKET = os.getenv("GOVERNA_SAMPLES_BUCKET", "governa-samples")


def _client():
    return boto3.client(
        "s3",
        endpoint_url=LOCALSTACK_ENDPOINT,
        region_name=AWS_REGION,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        config=Config(signature_version="s3v4"),
    )


def upload_json(bucket: str, key: str, data: dict) -> None:
    import json
    _client().put_object(Bucket=bucket, Key=key, Body=json.dumps(data), ContentType="application/json")


def download_json(bucket: str, key: str) -> dict:
    import json
    response = _client().get_object(Bucket=bucket, Key=key)
    return json.loads(response["Body"].read())


def list_keys(bucket: str, prefix: str = "") -> list[str]:
    paginator = _client().get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def ensure_buckets() -> None:
    client = _client()
    for bucket in (SCHEMA_BUCKET, SAMPLES_BUCKET):
        try:
            client.head_bucket(Bucket=bucket)
        except client.exceptions.ClientError:
            client.create_bucket(Bucket=bucket)
