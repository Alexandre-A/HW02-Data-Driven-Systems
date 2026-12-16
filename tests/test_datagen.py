import csv
import io
import json
import random
from datetime import date, datetime, timezone

from datagen.generate import FIGURES, news_jsonl, pageviews_csv, raw_key


def test_news_is_valid_jsonl():
    data = news_jsonl(random.Random(1), 20, datetime(2026, 12, 16, 12, tzinfo=timezone.utc))
    rows = [json.loads(line) for line in data.decode().splitlines()]
    assert len(rows) >= 20  # syndicated copies add rows
    assert {"id", "title", "outlet", "published", "persons", "tone"} <= rows[0].keys()


def test_pageviews_has_one_row_per_figure():
    rows = list(csv.DictReader(io.StringIO(pageviews_csv(random.Random(1), date(2026, 12, 16)).decode())))
    assert len(rows) == len(FIGURES)
    assert rows[0]["date"] == "20261216"


def test_raw_key_layout():
    key = raw_key("news", datetime(2026, 12, 16, 9, 30, tzinfo=timezone.utc), "jsonl", random.Random(1))
    assert key.startswith("raw/public/news/arrival_date=2026-12-16/news_093000_")
    assert key.endswith(".jsonl")
