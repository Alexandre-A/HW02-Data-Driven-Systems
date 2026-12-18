"""Synthetic data. What a source contains (rows) is separate from how it is delivered (format):
any source can be written in any format.

All athletes and brands are fictional. Each athlete has aliases, so sources name them
in inconsistent ways, as real sources do.
"""
import csv
import io
import json
import random
import tempfile
import uuid
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import openpyxl
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas

FIGURES = [
    {"id": "fig-01", "name": "Rui Costa Silva", "aliases": ["Rui Costa Silva", "R. Silva", "RCS"]},
    {"id": "fig-02", "name": "Marta Albuquerque", "aliases": ["Marta Albuquerque", "M. Albuquerque"]},
    {"id": "fig-03", "name": "Tiago Ferraz", "aliases": ["Tiago Ferraz", "T. Ferraz", "Ferraz"]},
    {"id": "fig-04", "name": "Inês Valadares", "aliases": ["Inês Valadares", "Ines Valadares", "I. Valadares"]},
    {"id": "fig-05", "name": "Duarte Lemos", "aliases": ["Duarte Lemos", "D. Lemos"]},
    {"id": "fig-06", "name": "Sofia Bragança", "aliases": ["Sofia Bragança", "S. Bragança"]},
]

# Which athletes each brand (tenant) sponsors.
SPONSORS = {"nike": ["fig-01", "fig-02", "fig-03"], "adidas": ["fig-04", "fig-05", "fig-06"]}

OUTLETS = ["Daily Sport", "Pitchside", "The Arena Post", "Goal Line", "Sports Wire"]
EVENTS = ["scores twice in derby win", "signs new sponsorship deal", "named player of the month",
          "returns from injury", "breaks club record", "misses final through suspension"]


def _figure(fid: str) -> dict:
    return next(f for f in FIGURES if f["id"] == fid)


def _sponsored(tenant: str | None) -> list[dict]:
    if tenant is None:
        raise ValueError("this source is private: give a tenant")
    return [_figure(fid) for fid in SPONSORS[tenant]]


# ---------- sources: what the rows contain ----------

def news_rows(rng: random.Random, n: int, now: datetime, tenant: str | None = None) -> list[dict]:
    """News articles. About 1 in 5 is syndicated (same title, another outlet): duplicates for later layers."""
    rows = []
    for _ in range(n):
        alias = rng.choice(rng.choice(FIGURES)["aliases"])
        title = f"{alias} {rng.choice(EVENTS)}"
        for outlet in rng.sample(OUTLETS, 2 if rng.random() < 0.2 else 1):
            rows.append({
                "id": uuid.UUID(int=rng.getrandbits(128)).hex[:12],
                "title": title,
                "url": f"https://example.com/{outlet.lower().replace(' ', '-')}/{rng.getrandbits(32):x}",
                "outlet": outlet,
                "published": (now - timedelta(minutes=rng.randint(0, 600))).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "persons": [alias],
                "tone": round(rng.uniform(-5, 5), 2),
            })
    return rows


def pageviews_rows(rng: random.Random, n: int, now: datetime, tenant: str | None = None) -> list[dict]:
    """Daily pageviews per athlete, like the Wikipedia API (article with underscores, date as YYYYMMDD)."""
    return [{"article": FIGURES[i % len(FIGURES)]["name"].replace(" ", "_"),
             "date": (now.date() - timedelta(days=i // len(FIGURES))).strftime("%Y%m%d"),
             "views": rng.randint(200, 20000)} for i in range(n)]


def kpis_rows(rng: random.Random, n: int, now: datetime, tenant: str | None = None) -> list[dict]:
    """A brand's monthly campaign results for the athletes it sponsors."""
    figs = _sponsored(tenant)
    return [{"Athlete": rng.choice(figs[i % len(figs)]["aliases"]),
             "Month": now.strftime("%Y-%m"),
             "Impressions": rng.randint(2_000_000, 15_000_000),
             "Engagements": rng.randint(50_000, 900_000),
             "Campaign": f"{tenant.title()} {rng.choice(['Run', 'Play', 'Move', 'Rise'])} {now:%Y}"} for i in range(n)]


def contracts_rows(rng: random.Random, n: int, now: datetime, tenant: str | None = None) -> list[dict]:
    """Sponsorship contracts between a brand and its athletes."""
    figs = _sponsored(tenant)
    return [{"sponsor": f"{tenant.title()} (fictional)",
             "athlete": figs[i % len(figs)]["name"],
             "signed": now.date().isoformat(),
             "start_date": f"{now.year}-01-01",
             "end_date": f"{now.year + rng.randint(1, 3)}-12-31",
             "annual_fee": f"EUR {rng.randint(3, 40) * 100_000:,}",
             "exclusivity": rng.choice(["Yes", "No"]),
             "impressions_target": f"{rng.randint(5, 15) * 1_000_000:,} per month"} for i in range(n)]


SOURCES = {"news": news_rows, "pageviews": pageviews_rows, "kpis": kpis_rows, "contracts": contracts_rows}
PRIVATE_SOURCES = {"kpis", "contracts"}


# ---------- formats: how the rows are delivered ----------

def _flat(value):
    """Lists and dicts become JSON text in flat formats (CSV, Excel, PDF)."""
    return json.dumps(value, ensure_ascii=False) if isinstance(value, (list, dict)) else value


def _columns(rows: list[dict]) -> list[str]:
    return list(dict.fromkeys(k for r in rows for k in r))


def to_jsonl(rows: list[dict]) -> bytes:
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode()


def to_csv(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=_columns(rows))
    w.writeheader()
    w.writerows({k: _flat(v) for k, v in r.items()} for r in rows)
    return buf.getvalue().encode()


def _copy(rows: list[dict], fmt: str) -> bytes:
    """Rows written by DuckDB's COPY in `fmt` (parquet, avro)."""
    with tempfile.TemporaryDirectory() as tmp:
        src, out = Path(tmp) / "rows.json", Path(tmp) / f"out.{fmt}"
        src.write_text(json.dumps(rows))
        duckdb.sql(f"INSTALL avro; LOAD avro; COPY (SELECT * FROM read_json('{src}')) TO '{out}' (FORMAT {fmt})")
        return out.read_bytes()


def to_parquet(rows: list[dict]) -> bytes:
    return _copy(rows, "parquet")


def to_avro(rows: list[dict]) -> bytes:
    return _copy(rows, "avro")


def to_orc(rows: list[dict]) -> bytes:
    import pyarrow.orc

    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "rows.json"
        src.write_text(json.dumps(rows))
        table = duckdb.sql(f"SELECT * FROM read_json('{src}')").to_arrow_table()
    buf = io.BytesIO()
    pyarrow.orc.write_table(table, buf)
    return buf.getvalue()


def to_xml(rows: list[dict]) -> bytes:
    """<rows><row><column>value</column>...</row>...</rows>; lists and dicts as JSON text."""
    root = ET.Element("rows")
    for r in rows:
        row = ET.SubElement(root, "row")
        for k, v in r.items():
            if v is not None:
                ET.SubElement(row, k).text = str(_flat(v))
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def to_xlsx(rows: list[dict]) -> bytes:
    cols = _columns(rows)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(cols)
    for r in rows:
        ws.append([_flat(r.get(c)) for c in cols])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def to_pdf(rows: list[dict]) -> bytes:
    """One page per row, one "Field: value" line per column (how a contract or report reads)."""
    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=A4)
    for r in rows:
        for i, (k, v) in enumerate(r.items()):
            c.drawString(72, 800 - 22 * i, f"{k.replace('_', ' ').capitalize()}: {_flat(v)}")
        c.showPage()
    c.save()
    return buf.getvalue()


FORMATS = {"jsonl": to_jsonl, "csv": to_csv, "parquet": to_parquet, "avro": to_avro, "orc": to_orc,
           "xml": to_xml, "xlsx": to_xlsx, "pdf": to_pdf}


# ---------- drift: a source changing what it sends ----------

def drift(rows: list[dict], kind: str) -> list[dict]:
    """The same rows as a source that changed: 'add' a column, 'drop' the last one,
    or send the first numeric column as text ('type', e.g. 12000 -> "12,000")."""
    if kind == "add":
        return [{**r, "channel": "web"} for r in rows]
    if kind == "drop":
        last = list(rows[0])[-1]
        return [{k: v for k, v in r.items() if k != last} for r in rows]
    if kind == "type":
        col = next((k for k, v in rows[0].items() if isinstance(v, (int, float))), None)
        if col is None:
            raise ValueError("this source has no numeric column to send as text")
        return [{**r, col: f"{r[col]:,}"} for r in rows]
    raise ValueError(f"drift is add, drop or type: {kind!r}")


def make_file(source: str, fmt: str, rng: random.Random, n_rows: int, now: datetime,
              tenant: str | None = None, drift_kind: str | None = None) -> bytes:
    """Rows of `source`, written in format `fmt` (optionally with a schema drift)."""
    rows = SOURCES[source](rng, n_rows, now, tenant)
    return FORMATS[fmt](drift(rows, drift_kind) if drift_kind else rows)


def raw_key(source: str, arrival: datetime, ext: str, rng: random.Random, tenant: str | None = None) -> str:
    """Where a new file lands: raw/public/<source>/... or raw/private/tenant_id=<tenant>/<source>/..."""
    zone = f"private/tenant_id={tenant}" if tenant else "public"
    name = f"{source}_{arrival:%H%M%S}_{rng.getrandbits(32):08x}.{ext}"
    return f"raw/{zone}/{source}/arrival_date={arrival:%Y-%m-%d}/{name}"


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
