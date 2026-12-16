"""Access to RustFS (S3)."""
import boto3
from botocore.exceptions import ClientError

from lakehouse.config import settings


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name="us-east-1",
    )


def ensure_bucket(name: str = settings.bucket) -> bool:
    """Create the bucket if it does not exist. Returns True if it was created."""
    s3 = s3_client()
    try:
        s3.head_bucket(Bucket=name)
        return False
    except ClientError:
        s3.create_bucket(Bucket=name)
        return True


def put_bytes(key: str, data: bytes, bucket: str = settings.bucket) -> None:
    s3_client().put_object(Bucket=bucket, Key=key, Body=data)
