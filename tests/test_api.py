import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from lakehouse.arrival import api, watcher

NOW = datetime(2026, 12, 18, 10, 30, tzinfo=timezone.utc)
BODIES = {"/views": ("application/json; charset=utf-8", b'{"items": [{"article": "A", "views": 3}]}'),
          "/feed": ("text/xml", b"<rows><row><a>1</a></row></rows>"),
          "/page": ("text/html", b"<html></html>")}


@pytest.fixture(scope="module")
def server():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            ctype, body = BODIES[self.path]
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def test_the_response_lands_in_raw_as_it_came(server):
    stored = {}
    key = api.fetch(f"{server}/views", "wiki_views", put=stored.__setitem__, now=NOW)
    assert key == "raw/public/wiki_views/arrival_date=2026-12-18/wiki_views_20261218T103000000000.json"
    assert stored[key] == BODIES["/views"][1]
    assert watcher.parse_key(key).format == "json"          # the watcher will register it


def test_format_from_content_type_and_tenant_zone(server):
    stored = {}
    key = api.fetch(f"{server}/feed", "feed", tenant="nike", put=stored.__setitem__, now=NOW)
    assert key.startswith("raw/private/tenant_id=nike/feed/") and key.endswith(".xml")


def test_unreadable_types_and_bad_names_are_refused(server):
    with pytest.raises(api.ApiRefused):
        api.fetch(f"{server}/page", "page", put=lambda k, d: None)
    with pytest.raises(api.ApiRefused):
        api.fetch(f"{server}/views", "Bad-Name", put=lambda k, d: None)
    with pytest.raises(api.ApiRefused):
        api.fetch("file:///etc/passwd", "x", put=lambda k, d: None)


def test_the_app_only_fetches_public_internet_addresses(server):
    """A tenant's URL must not reach the platform's own services (RustFS, Postgres, localhost)."""
    assert api.get(f"{server}/views")[0] == "json"                  # the admin's CLI may
    for url in (f"{server}/views", "http://10.0.2.2:9000/lake", "http://169.254.169.254/latest/meta-data"):
        with pytest.raises(api.ApiRefused):
            api.get(url, public_only=True)
