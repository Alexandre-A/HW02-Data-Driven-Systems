"""Synthetic public data: news articles (JSON lines) and Wikipedia-style pageviews (CSV).

All athletes are fictional. Each figure has aliases, so news mentions them in
inconsistent ways, as real sources do.
"""
import csv
import io
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone

FIGURES = [
    {"id": "fig-01", "name": "Rui Costa Silva", "aliases": ["Rui Costa Silva", "R. Silva", "RCS"]},
    {"id": "fig-02", "name": "Marta Albuquerque", "aliases": ["Marta Albuquerque", "M. Albuquerque"]},
    {"id": "fig-03", "name": "Tiago Ferraz", "aliases": ["Tiago Ferraz", "T. Ferraz", "Ferraz"]},
    {"id": "fig-04", "name": "Inês Valadares", "aliases": ["Inês Valadares", "Ines Valadares", "I. Valadares"]},
    {"id": "fig-05", "name": "Duarte Lemos", "aliases": ["Duarte Lemos", "D. Lemos"]},
    {"id": "fig-06", "name": "Sofia Bragança", "aliases": ["Sofia Bragança", "S. Bragança"]},
]

OUTLETS = ["Daily Sport", "Pitchside", "The Arena Post", "Goal Line", "Sports Wire"]
EVENTS = ["scores twice in derby win", "signs new sponsorship deal", "named player of the month",
          "returns from injury", "breaks club record", "misses final through suspension"]


def news_jsonl(rng: random.Random, n_articles: int, when: datetime) -> bytes:
    """One file of news articles, one JSON object per line.

    About 1 in 5 articles is a syndicated copy (same title, another outlet),
    so later layers have duplicates to remove.
    """
    lines = []
    for _ in range(n_articles):
        fig = rng.choice(FIGURES)
        alias = rng.choice(fig["aliases"])
        title = f"{alias} {rng.choice(EVENTS)}"
        copies = 2 if rng.random() < 0.2 else 1
        for outlet in rng.sample(OUTLETS, copies):
            published = when - timedelta(minutes=rng.randint(0, 600))
            lines.append(json.dumps({
                "id": uuid.UUID(int=rng.getrandbits(128)).hex[:12],
                "title": title,
                "url": f"https://example.com/{outlet.lower().replace(' ', '-')}/{rng.getrandbits(32):x}",
                "outlet": outlet,
                "published": published.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "persons": [alias],
                "tone": round(rng.uniform(-5, 5), 2),
            }, ensure_ascii=False))
    return ("\n".join(lines) + "\n").encode()


def pageviews_csv(rng: random.Random, day: date) -> bytes:
    """Daily pageviews per figure: article,date,views (date as YYYYMMDD, like the Wikipedia API)."""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["article", "date", "views"])
    for fig in FIGURES:
        w.writerow([fig["name"].replace(" ", "_"), day.strftime("%Y%m%d"), rng.randint(200, 20000)])
    return buf.getvalue().encode()


def raw_key(source: str, arrival: datetime, ext: str, rng: random.Random) -> str:
    """Where a new public file lands: raw/public/<source>/arrival_date=YYYY-MM-DD/<name>."""
    name = f"{source}_{arrival:%H%M%S}_{rng.getrandbits(32):08x}.{ext}"
    return f"raw/public/{source}/arrival_date={arrival:%Y-%m-%d}/{name}"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
