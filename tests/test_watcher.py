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
