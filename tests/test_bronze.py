import random
from datetime import date, datetime, timezone

import duckdb

from datagen.generate import news_jsonl, pageviews_csv
from lakehouse.bronze import register_bronze_views


def test_views_read_raw_files_in_place(tmp_path):
    rng = random.Random(1)
    news = tmp_path / "raw/public/news/arrival_date=2026-12-16"
    views = tmp_path / "raw/public/pageviews/arrival_date=2026-12-16"
    news.mkdir(parents=True)
    views.mkdir(parents=True)
    (news / "a.jsonl").write_bytes(news_jsonl(rng, 5, datetime(2026, 12, 16, tzinfo=timezone.utc)))
    (views / "b.csv").write_bytes(pageviews_csv(rng, date(2026, 12, 16)))

    con = duckdb.connect()
    register_bronze_views(con, str(tmp_path))

    n, day, vis, src = con.execute(
        "SELECT count(*), any_value(arrival_date), any_value(visibility), any_value(_source_file) FROM bronze_news"
    ).fetchone()
    assert n >= 5
    assert str(day) == "2026-12-16"
    assert vis == "public"
    assert src.endswith("a.jsonl")
    assert con.execute("SELECT count(*) FROM bronze_pageviews").fetchone()[0] == 6
