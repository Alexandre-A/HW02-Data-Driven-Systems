"""Who a person is, from the storage key they sign in with; and what the app needs at start.

A person signs in with a username (for the query log) and a storage key, as with the `lake` CLI:
- the RustFS root key -> admin (every zone);
- a tenant's key (`lake tenants add`) -> analyst of that tenant (public + own zone).
RustFS checks the secret: the platform stores none (ops.tenants keeps only the access key).
"""
import hmac
import os
import re

import boto3

from lakehouse import access, crm, ops, tenants
from lakehouse.access import Session, User
from lakehouse.config import settings


class LoginFailed(Exception):
    pass


USERNAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")    # shown in the app and the query log
REFUSED = "Unknown user or key."      # one message for every reason, so a guess learns nothing


def setup() -> None:
    """What the app needs before anyone signs in: ops tables, the CRM, a CRM role per tenant.
    Safe to run at every start."""
    ops.apply_schema()
    crm.apply_schema()
    for tenant in tenants.list_tenants():
        crm.ensure_role(tenant)
    crm.seed()


def _is_root(access_key: str, secret_key: str) -> bool:
    root = (os.getenv("RUSTFS_ROOT_USER", ""), os.getenv("RUSTFS_ROOT_PASSWORD", ""))
    return bool(root[0]) and hmac.compare_digest(access_key, root[0]) and hmac.compare_digest(secret_key, root[1])


def _key_works(access_key: str, secret_key: str, tenant: str) -> bool:
    """Ask RustFS: can this key list the tenant's own zone?"""
    s3 = boto3.client("s3", endpoint_url=settings.s3_endpoint, aws_access_key_id=access_key,
                      aws_secret_access_key=secret_key, region_name="us-east-1")
    try:
        s3.list_objects_v2(Bucket=settings.bucket, Prefix=f"raw/private/tenant_id={tenant}/", MaxKeys=1)
        return True
    except Exception:
        return False


def identify(username: str, access_key: str, secret_key: str) -> User:
    """The user a username and key stand for. Raises LoginFailed."""
    if not USERNAME.match(username or ""):
        raise LoginFailed(REFUSED)
    try:
        if _is_root(access_key, secret_key):
            return User(username, None, "admin")
        tenant = tenants.tenant_of(access_key)
        if tenant and _key_works(access_key, secret_key, tenant):
            return User(username, tenant, "analyst")
    except ValueError:          # a tenant name User does not accept
        pass
    raise LoginFailed(REFUSED)


def login(username: str, access_key: str, secret_key: str) -> Session:
    """Sign in: a locked DuckDB session for that user (access.connect)."""
    user = identify(username, access_key, secret_key)
    return access.connect(user, None if user.tenant is None else (access_key, secret_key))
