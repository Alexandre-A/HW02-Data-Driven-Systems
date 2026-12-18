"""Arrival watcher: registers files that land in raw/ in ops.file_registry.

RustFS calls our webhook for every object created under raw/ (configured by `lake up`).
On start, the watcher also does one full scan, to catch files that arrived while it was down.
Nothing is converted or moved: a registered file stays exactly where it landed.
"""
import json
import re
from dataclasses import dataclass
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import PurePosixPath
from urllib.parse import unquote_plus

from lakehouse import ops, storage

# The source and the file name are written into the SQL of the bronze views (bronze_<source>, the
# path in a string), and a tenant chooses both when it uploads into its own zone: names that could
# break out of that SQL are not registered. The zone is checked by the tenant policy and TENANT.
SOURCE = re.compile(r"^[a-z][a-z0-9_]{0,30}$")
FILE_NAME = re.compile(r"^\w[\w. -]*$")         # \w: any letter or digit (relatório.xlsx too) and _
TENANT = re.compile(r"^[a-z][a-z0-9]{1,12}$")      # as lakehouse.tenants.NAME


@dataclass(frozen=True)
class RawFile:
    path: str
    zone: str          # "public" or the tenant id
    source: str
    arrival_date: date
    format: str


def parse_key(key: str) -> RawFile | None:
    """Read zone, source and arrival date from a raw/ key. Returns None for keys outside the layout.

    raw/public/<source>/arrival_date=YYYY-MM-DD/<file>
    raw/private/tenant_id=<tenant>/<source>/arrival_date=YYYY-MM-DD/<file>
    """
    parts = key.split("/")
    if len(parts) == 5 and parts[:2] == ["raw", "public"]:
        zone, source, part, name = "public", parts[2], parts[3], parts[4]
    elif len(parts) == 6 and parts[:2] == ["raw", "private"] and parts[2].startswith("tenant_id="):
        zone, source, part, name = parts[2].removeprefix("tenant_id="), parts[3], parts[4], parts[5]
    else:
        return None
    if not part.startswith("arrival_date=") or not name:
        return None
    if not SOURCE.match(source) or not FILE_NAME.match(name) or not (zone == "public" or TENANT.match(zone)):
        return None
    try:
        day = date.fromisoformat(part.removeprefix("arrival_date="))
    except ValueError:
        return None
    fmt = PurePosixPath(name).suffix.lstrip(".").lower() or "unknown"
    return RawFile(key, zone, source, day, fmt)


def register(con, key: str, size: int, etag: str) -> RawFile | None:
    """Insert one file in ops.file_registry. Returns it if it was new, None otherwise."""
    f = parse_key(key)
    if f is None:
        return None
    cur = con.execute(
        "INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (path) DO NOTHING",
        (f.path, f.zone, f.source, f.arrival_date, size, etag.strip('"'), f.format),
    )
    return f if cur.rowcount == 1 else None


def scan_once() -> list[RawFile]:
    """Register every raw/ file not yet in ops.file_registry. Returns the new ones."""
    with ops.connect() as con:
        known = {row[0] for row in con.execute("SELECT path FROM ops.file_registry")}
        new = []
        for obj in storage.list_objects("raw/"):
            if obj["Key"] not in known:
                f = register(con, obj["Key"], obj["Size"], obj.get("ETag", ""))
                if f:
                    new.append(f)
    return new


def keys_from_event(body: dict) -> list[tuple[str, int, str]]:
    """(key, size, etag) for each object in an S3 event notification (only ObjectCreated is subscribed)."""
    out = []
    for rec in body.get("Records", []):
        obj = rec.get("s3", {}).get("object", {})
        if "key" in obj:
            out.append((unquote_plus(obj["key"]), int(obj.get("size", 0)), obj.get("eTag", "")))
    return out


def from_event(con, body: dict, exists=storage.exists) -> list[RawFile]:
    """Register the files of one webhook event that are still there. RustFS reports a creation with a
    delay, so a file created and deleted at once (a test, a mistake) may be gone already: registering it
    would leave the registry pointing at nothing, and every view of its source would fail."""
    return [f for key, size, etag in keys_from_event(body) if exists(key) and (f := register(con, key, size, etag))]


def serve(port: int, on_new) -> None:
    """Catch up with one scan, then register files as RustFS reports them on POST /webhook."""
    for f in scan_once():
        on_new(f)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length) or b"{}")
            with ops.connect() as con:
                new = from_event(con, body)
            for f in new:              # after the commit: on_new may look the files up in the registry
                on_new(f)
            self.send_response(200)
            self.end_headers()

        def do_HEAD(self):
            # RustFS checks the target is alive with HEAD / before sending events.
            self.send_response(200)
            self.end_headers()

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()

