"""Access to RustFS (S3). boto3 is imported on first use: it is slow to import and most commands never need it."""
from lakehouse.config import settings


def s3_client():
    """S3 client with the key in .env."""
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name="us-east-1",
    )


def delta_options() -> dict:
    """Storage options for deltalake (delta-rs) on RustFS, with the key in .env.
    Unsafe rename is fine: the middleware is the only writer of the Delta tables."""
    return {
        "AWS_ENDPOINT_URL": settings.s3_endpoint,
        "AWS_ACCESS_KEY_ID": settings.s3_access_key,
        "AWS_SECRET_ACCESS_KEY": settings.s3_secret_key,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def ensure_bucket(name: str = settings.bucket) -> bool:
    """Create the bucket if it does not exist. Returns True if it was created."""
    from botocore.exceptions import ClientError

    s3 = s3_client()
    try:
        s3.head_bucket(Bucket=name)
        return False
    except ClientError:
        s3.create_bucket(Bucket=name)
        return True


def put_bytes(key: str, data: bytes, bucket: str = settings.bucket) -> None:
    s3_client().put_object(Bucket=bucket, Key=key, Body=data)


def exists(key: str, bucket: str = settings.bucket) -> bool:
    """Whether an object is there (a HEAD request)."""
    from botocore.exceptions import ClientError

    try:
        s3_client().head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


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
