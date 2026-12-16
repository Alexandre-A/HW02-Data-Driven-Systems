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


def list_objects(prefix: str, bucket: str = settings.bucket):
    """Yield every object under a prefix (dicts with Key, Size, ETag, LastModified)."""
    pages = s3_client().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        yield from page.get("Contents", [])


# The webhook target named "primary" in docker-compose.yml (RUSTFS_NOTIFY_WEBHOOK_*_PRIMARY).
WEBHOOK_ARN = "arn:rustfs:sqs:us-east-1:primary:webhook"


def notify_on_raw(bucket: str = settings.bucket) -> None:
    """Ask RustFS to call the webhook for every object created under raw/."""
    s3_client().put_bucket_notification_configuration(
        Bucket=bucket,
        NotificationConfiguration={"QueueConfigurations": [{
            "Id": "raw-arrivals",
            "QueueArn": WEBHOOK_ARN,
            "Events": ["s3:ObjectCreated:*"],
            "Filter": {"Key": {"FilterRules": [{"Name": "prefix", "Value": "raw/"}]}},
        }]},
    )
