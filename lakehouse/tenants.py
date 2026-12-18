"""Tenants (management). Using them to restrict queries is the access layer (Person 2).

A tenant (a brand) gets its own RustFS user whose policy only reaches public data and the tenant's
own zone (raw/private/tenant_id=<t>/ and optimized/private/tenant_id=<t>/). So even a query that
names another tenant's file by hand is refused by the storage itself.
The secret key is never stored by the platform: it is generated, set in RustFS and handed over once
(rotate_key makes a new one). ops.tenants only maps access keys to tenants, so whoever holds a key
is identified by it (whoami): there are no separate users or passwords.
"""
import json
import re
import secrets
import urllib.error
import urllib.request
from urllib.parse import urlencode

from lakehouse import ops
from lakehouse.config import settings

NAME = re.compile(r"^[a-z][a-z0-9]{1,12}$")     # RustFS access keys are 5-20 chars: "tenant-" + up to 13


# --- RustFS admin API (users and policies), signed like S3 requests: https://docs.rustfs.com/administration/iam/policies

def _call(method: str, path: str, params: dict, body: dict | None = None) -> bytes:
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    url = f"{settings.s3_endpoint}/rustfs/admin/v3/{path}" + (f"?{urlencode(params)}" if params else "")
    data = json.dumps(body).encode() if body is not None else b""
    req = AWSRequest(method=method, url=url, data=data)
    S3SigV4Auth(Credentials(settings.s3_access_key, settings.s3_secret_key), "s3", "us-east-1").add_auth(req)
    http = urllib.request.Request(url, data=data or None, method=method, headers=dict(req.headers.items()))
    try:
        with urllib.request.urlopen(http) as resp:
            return resp.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"RustFS admin {method} {path}: {e.code} {e.read().decode(errors='replace')}") from None


def _put_policy(name: str, document: dict) -> None:
    _call("PUT", "add-canned-policy", {"name": name}, document)


def _put_user(access_key: str, secret_key: str) -> None:
    _call("PUT", "add-user", {"accessKey": access_key}, {"secretKey": secret_key, "status": "enabled"})


def _set_user_policy(access_key: str, policy: str) -> None:
    _call("PUT", "set-user-or-group-policy", {"policyName": policy, "userOrGroup": access_key, "isGroup": "false"})


def is_admin() -> bool:
    """Whether the key in .env can use the admin API (only the admin key can list users)."""
    try:
        _call("GET", "list-users", {})
        return True
    except RuntimeError:
        return False


# --- tenants

def access_key(tenant: str) -> str:
    return f"tenant-{tenant}"


def policy(tenant: str) -> dict:
    """Read public data and the tenant's own data; upload only into the tenant's raw zone."""
    b = settings.bucket
    own = [f"raw/private/tenant_id={tenant}/", f"optimized/private/tenant_id={tenant}/"]
    public = ["raw/public/", "optimized/public/"]
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"],
             "Resource": [f"arn:aws:s3:::{b}/{p}*" for p in public + own]},
            {"Effect": "Allow", "Action": ["s3:PutObject"],
             "Resource": [f"arn:aws:s3:::{b}/raw/private/tenant_id={tenant}/*"]},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [f"arn:aws:s3:::{b}"],
             "Condition": {"StringLike": {"s3:prefix": [f"{p}*" for p in public + own]}}},
        ],
    }


def _new_key(tenant: str) -> tuple[str, str]:
    """Set a fresh secret for the tenant's RustFS user (creating it if needed) and return the key."""
    secret = secrets.token_urlsafe(24)
    _put_user(access_key(tenant), secret)
    _set_user_policy(access_key(tenant), access_key(tenant))
    return access_key(tenant), secret


def add_tenant(tenant: str) -> tuple[str, str] | None:
    """Create a tenant (RustFS policy + user + row in ops.tenants), or re-apply its policy if it exists.
    Returns the new (access key, secret key) for a new tenant, None for an existing one."""
    if not NAME.match(tenant):
        raise ValueError(f"tenant names are 2-13 lowercase letters or digits, starting with a letter: {tenant!r}")
    _put_policy(access_key(tenant), policy(tenant))
    with ops.connect() as pg:
        if pg.execute("SELECT 1 FROM ops.tenants WHERE tenant_id = %s", (tenant,)).fetchone():
            _set_user_policy(access_key(tenant), access_key(tenant))
            return None
        key = _new_key(tenant)
        pg.execute("INSERT INTO ops.tenants (tenant_id, storage_access_key) VALUES (%s, %s)", (tenant, key[0]))
        return key


def rotate_key(tenant: str) -> tuple[str, str]:
    """Give the tenant a new secret. The old one stops working at once."""
    with ops.connect() as pg:
        if not pg.execute("SELECT 1 FROM ops.tenants WHERE tenant_id = %s", (tenant,)).fetchone():
            raise KeyError(f"no tenant {tenant!r}")
        key = _new_key(tenant)
        pg.execute("UPDATE ops.tenants SET rotated_at = now() WHERE tenant_id = %s", (tenant,))
        return key


def tenant_of(access: str) -> str | None:
    """Which tenant a storage access key belongs to (None: not a tenant's key)."""
    with ops.connect() as pg:
        row = pg.execute("SELECT tenant_id FROM ops.tenants WHERE storage_access_key = %s", (access,)).fetchone()
    return row[0] if row else None


def list_tenants() -> list[str]:
    with ops.connect() as pg:
        return [r[0] for r in pg.execute("SELECT tenant_id FROM ops.tenants ORDER BY tenant_id").fetchall()]


def whoami() -> tuple[str, str | None]:
    """Who the key in .env is: ("admin", None), ("tenant", "<t>"), or ("invalid", None) when RustFS
    rejects the key or it belongs to no tenant. RustFS checks the secret, not us: we store none."""
    from lakehouse import storage

    if is_admin():
        return "admin", None
    try:
        storage.s3_client().list_objects_v2(Bucket=settings.bucket, Prefix="raw/public/", MaxKeys=1)
    except Exception:
        return "invalid", None
    tenant = tenant_of(settings.s3_access_key)
    return ("tenant", tenant) if tenant else ("invalid", None)
