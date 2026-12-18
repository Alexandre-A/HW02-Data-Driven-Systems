import pytest
from datetime import date

from lakehouse.arrival.watcher import parse_key


def test_public_key():
    f = parse_key("raw/public/news/arrival_date=2026-12-16/news_1.jsonl")
    assert (f.zone, f.source, f.arrival_date, f.format) == ("public", "news", date(2026, 12, 16), "jsonl")


def test_private_key():
    f = parse_key("raw/private/tenant_id=nike/kpis/arrival_date=2026-12-16/kpis.xlsx")
    assert (f.zone, f.source, f.format) == ("nike", "kpis", "xlsx")


def test_keys_outside_the_layout_are_ignored():
    assert parse_key("raw/public/news/news_1.jsonl") is None            # no arrival_date
    assert parse_key("raw/public/news/arrival_date=bad/x.jsonl") is None
    assert parse_key("raw/_quarantine/public/news/arrival_date=2026-12-16/x.jsonl") is None
    assert parse_key("raw/public/news/arrival_date=2026-12-16/") is None  # folder marker


def test_keys_from_event_decodes_keys():
    from lakehouse.arrival.watcher import keys_from_event

    body = {"Records": [
        {"eventName": "s3:ObjectCreated:Put",
         "s3": {"object": {"key": "raw/public/news/arrival_date%3D2026-12-16/news+1.jsonl", "size": 10, "eTag": "abc"}}},
    ]}
    assert keys_from_event(body) == [("raw/public/news/arrival_date=2026-12-16/news 1.jsonl", 10, "abc")]


# ---------- names that end up inside SQL ----------
# The file name and the source folder are written into the SQL of the bronze views, and a tenant
# chooses both when it uploads into its own zone. Names that could break out of that SQL are not
# registered at all. Examples: explanation/security_filename_injection.md

def test_plain_names_are_registered():
    assert parse_key("raw/public/news/arrival_date=2026-12-16/news 1.jsonl") is not None
    assert parse_key("raw/private/tenant_id=nike/kpis/arrival_date=2026-12-16/Q4_report-v2.xlsx") is not None
    assert parse_key("raw/private/tenant_id=nike/kpis/arrival_date=2026-12-16/relatório_Q4.xlsx") is not None


@pytest.mark.parametrize("name", [
    "it's.csv",                                    # a quote: ends the SQL string the path sits in
    "x.csv'];CREATE TABLE pwned AS SELECT 1;--.csv",  # a quote, then a statement of its own
    'a"b.csv',
    "a;b.csv",
    "a\\b.csv",
])
def test_file_names_that_could_break_sql_are_ignored(name):
    assert parse_key(f"raw/private/tenant_id=nike/kpis/arrival_date=2026-12-16/{name}") is None


@pytest.mark.parametrize("source", ["kpis AS SELECT 1;--", "Kpis", "kpis-v2", "9kpis", ""])
def test_source_names_that_could_break_sql_are_ignored(source):
    """The source becomes part of a view name: bronze_<source>."""
    assert parse_key(f"raw/private/tenant_id=nike/{source}/arrival_date=2026-12-16/k.csv") is None


def test_tenant_names_that_could_break_sql_are_ignored():
    assert parse_key("raw/private/tenant_id=nike'x/kpis/arrival_date=2026-12-16/k.csv") is None


# ---------- late events ----------

class FakeCon:
    """Records the registry inserts (rowcount 1: always new)."""
    def __init__(self):
        self.paths = []

    def execute(self, sql, params):
        self.paths.append(params[0])
        return type("Cur", (), {"rowcount": 1})()


def test_an_event_for_a_file_already_deleted_is_ignored():
    """RustFS sends events with a delay: a file created and deleted at once (a test, a mistake) must not be
    registered, or the registry points at nothing and every view of its source fails."""
    from lakehouse.arrival.watcher import from_event

    body = {"Records": [{"s3": {"object": {"key": k, "size": 1, "eTag": "e"}}}
                        for k in ("raw/public/news/arrival_date%3D2026-12-18/here.csv",
                                  "raw/public/news/arrival_date%3D2026-12-18/gone.csv")]}
    con = FakeCon()
    got = from_event(con, body, exists=lambda key: not key.endswith("gone.csv"))
    assert [f.path for f in got] == ["raw/public/news/arrival_date=2026-12-18/here.csv"]
    assert con.paths == ["raw/public/news/arrival_date=2026-12-18/here.csv"]
