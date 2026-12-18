"""API sources: fetch a URL and drop the response into raw/, exactly as it came.

The response is stored like any other arriving file (raw/<zone>/<source>/arrival_date=.../), so
the watcher registers it, the drift check runs and the bronze view reads it in its own format. The
format comes from the response's Content-Type; a type bronze cannot read is refused. Each fetch
is a new file (the name has the fetch time), never an overwrite.

Two ways in: `lake api` (the admin, any URL, can poll) and the app's Upload page (any user, into
their own zone with their own key, like a file upload; public internet URLs only, no redirects).
"""
import ipaddress
import socket
import time
import urllib.request
from datetime import datetime, timezone
from urllib.parse import urlparse

from lakehouse import storage
from lakehouse.arrival import watcher

FORMATS = {"application/json": "json", "application/x-ndjson": "jsonl", "text/csv": "csv",
           "application/xml": "xml", "text/xml": "xml"}


class ApiRefused(Exception):
    pass


def key_for(source: str, fmt: str, now: datetime, tenant: str | None = None) -> str:
    zone = f"private/tenant_id={tenant}" if tenant else "public"
    key = f"raw/{zone}/{source}/arrival_date={now:%Y-%m-%d}/{source}_{now:%Y%m%dT%H%M%S%f}.{fmt}"
    if watcher.parse_key(key) is None:
        raise ApiRefused("Source names are lowercase letters, digits and _; tenants as in `lake tenants list`.")
    return key


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ApiRefused("The URL redirects; give the final URL.")


def _public(url: str) -> None:
    """Refuse URLs whose host is not on the public internet (the platform's own services: RustFS,
    Postgres, localhost, the private network). The app fetches for tenants, on the platform's network."""
    host = urlparse(url).hostname or ""
    try:
        addresses = {info[4][0] for info in socket.getaddrinfo(host, None)}
    except socket.gaierror as e:
        raise ApiRefused(f"Unknown host {host!r}.") from e
    if not all(ipaddress.ip_address(a.split("%")[0]).is_global for a in addresses):
        raise ApiRefused("Only public internet addresses.")


def get(url: str, public_only: bool = False, timeout: float = 30) -> tuple[str, bytes]:
    """Fetch `url` once: (format, response body). `public_only`: for URLs a tenant gives (the app)."""
    if not url.startswith(("http://", "https://")):
        raise ApiRefused("Only http(s) URLs.")
    if public_only:
        _public(url)
    opener = urllib.request.build_opener(_NoRedirects) if public_only else urllib.request.build_opener()
    request = urllib.request.Request(url, headers={"User-Agent": "hw02-lakehouse/0.1 (university project)"})
    try:
        with opener.open(request, timeout=timeout) as response:
            content_type, data = response.headers.get_content_type(), response.read()
    except OSError as e:            # URLError, HTTPError, timeouts
        raise ApiRefused(f"The API did not answer: {e}") from e
    fmt = FORMATS.get(content_type)
    if fmt is None:
        raise ApiRefused(f"Content-Type {content_type} is not one bronze reads ({', '.join(sorted(FORMATS))}).")
    return fmt, data


def fetch(url: str, source: str, tenant: str | None = None, timeout: float = 30,
          put=storage.put_bytes, now: datetime | None = None) -> str:
    """Fetch `url` once and store the response (with the platform key; the admin's CLI). Returns its raw/ key."""
    fmt, data = get(url, timeout=timeout)
    key = key_for(source, fmt, now or datetime.now(timezone.utc), tenant)
    put(key, data)
    return key


def poll(url: str, source: str, every: float, tenant: str | None = None, log=print) -> None:
    """fetch() every `every` seconds, until stopped. A failed fetch is logged and retried next time."""
    while True:
        try:
            log(fetch(url, source, tenant))
        except Exception as e:          # the API being down must not stop the loop
            log(f"FETCH FAILED {url}: {e}")
        time.sleep(every)
