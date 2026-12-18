"""Uploads from the app into the lake's raw/ zone.

- Where: always the user's own zone (a tenant: raw/private/tenant_id=<t>/, the admin: raw/public/),
  written with the user's own storage key, so RustFS enforces it too.
- Never over an existing file: the stored name gets the upload time and a random tag
  (report.xlsx -> report_20261218T101530123456_3f9a.xlsx). Sending the same file again is a new
  delivery, and silver decides which one counts (the latest report wins, duplicates are dropped).
  Overwriting a key would change a registered file behind the registry's back.
- Names follow the arrival rules (watcher.SOURCE, watcher.FILE_NAME), and only formats bronze can read
  are accepted. The file is registered at once, so it does not wait for the watcher.
"""
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath

import boto3
from botocore.exceptions import ClientError

from lakehouse import bronze, drift, ops, storage
from lakehouse.access import User
from lakehouse.arrival import watcher
from lakehouse.bronze import READERS
from lakehouse.config import settings


class UploadRefused(Exception):
    pass


def key_for(user: User, source: str, filename: str, now: datetime | None = None) -> str:
    """The raw/ key a new upload is stored under. Raises UploadRefused for names the lake refuses."""
    now = now or datetime.now(timezone.utc)
    if not watcher.SOURCE.match(source or ""):
        raise UploadRefused("Source names are lowercase letters, digits and _, starting with a letter.")
    name = PurePosixPath(filename or "")
    ext = name.suffix.lstrip(".").lower()
    if not watcher.FILE_NAME.match(filename or "") or name.name != filename or not name.stem:
        raise UploadRefused("File names are letters, digits, spaces, '.', '_' and '-', starting with a letter or digit.")
    if ext not in READERS:
        raise UploadRefused(f"Accepted formats: {', '.join(sorted(READERS))}.")
    zone = "public" if user.tenant is None else f"private/tenant_id={user.tenant}"
    stored = f"{name.stem}_{now:%Y%m%dT%H%M%S%f}_{secrets.token_hex(2)}.{ext}"
    return f"raw/{zone}/{source}/arrival_date={now:%Y-%m-%d}/{stored}"


def _client(credentials: tuple[str, str] | None):
    if credentials is None:
        return storage.s3_client()          # the admin: the platform key in .env
    return boto3.client("s3", endpoint_url=settings.s3_endpoint, aws_access_key_id=credentials[0],
                        aws_secret_access_key=credentials[1], region_name="us-east-1")


@dataclass
class Uploaded:
    path: str
    source: str
    changes: list = field(default_factory=list)     # drift.diff rows: (change, column, old type, new type)
    rescued: list = field(default_factory=list)     # drift.type_changes rows: (column, type, values, fit, recovered)


def upload(user: User, credentials: tuple[str, str] | None, source: str, filename: str, data: bytes) -> Uploaded:
    """Store a file in the user's zone, register it and run the drift check (as `lake watch` does for
    files that arrive by themselves)."""
    key = key_for(user, source, filename)
    s3 = _client(credentials)
    try:
        s3.head_object(Bucket=settings.bucket, Key=key)
        raise UploadRefused("A file with that name already exists; try again.")     # never overwrite
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
            raise UploadRefused("The storage refused the upload.") from e
    try:
        put = s3.put_object(Bucket=settings.bucket, Key=key, Body=data)
    except ClientError as e:
        raise UploadRefused("The storage refused the upload.") from e
    with ops.connect() as pg:
        f = watcher.register(pg, key, len(data), put.get("ETag", ""))
    changes, rescued = [], []
    if f is not None:                   # registered now by us (not already by the watcher)
        with ops.connect() as pg:       # the platform reads the file's columns, like the watcher
            try:
                changes = drift.check_or_quarantine(pg, bronze.duck(), f"s3://{settings.bucket}", f)
            except drift.Unreadable as e:
                raise UploadRefused("The file could not be read, so it was quarantined: it is kept but never "
                                    "queried. Check the file and upload it again.") from e
            rescued = drift.type_changes(pg, key)
    return Uploaded(key, source, changes, rescued)
