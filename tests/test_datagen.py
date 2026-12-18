import io
import json
import random
from datetime import datetime, timezone

import duckdb
import openpyxl
import pytest
from pypdf import PdfReader

from datagen.generate import FORMATS, SOURCES, make_file, raw_key

NOW = datetime(2026, 12, 16, 12, tzinfo=timezone.utc)


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("fmt", FORMATS)
def test_every_source_in_every_format(source, fmt, tmp_path):
    data = make_file(source, fmt, random.Random(1), 3, NOW, tenant="nike")
    path = tmp_path / f"f.{fmt}"
    path.write_bytes(data)
    if fmt == "jsonl":
        n = len([json.loads(line) for line in data.decode().splitlines()])
    elif fmt in ("csv", "parquet"):
        n = duckdb.sql(f"SELECT count(*) FROM '{path}'").fetchall()[0][0]
    elif fmt == "avro":
        n = duckdb.sql(f"INSTALL avro; LOAD avro; SELECT count(*) FROM read_avro('{path}')").fetchall()[0][0]
    elif fmt == "orc":
        import pyarrow.orc
        n = pyarrow.orc.ORCFile(str(path)).nrows
    elif fmt == "xml":
        import xml.etree.ElementTree as ET
        n = len(ET.fromstring(data))
    elif fmt == "xlsx":
        n = openpyxl.load_workbook(path).active.max_row - 1
    else:
        n = len(PdfReader(path).pages)
    assert n >= 3  # news may add syndicated copies


def test_private_sources_need_a_tenant():
    with pytest.raises(ValueError):
        make_file("kpis", "jsonl", random.Random(1), 3, NOW)


def test_raw_key_layout():
    key = raw_key("news", datetime(2026, 12, 16, 9, 30, tzinfo=timezone.utc), "jsonl", random.Random(1))
    assert key.startswith("raw/public/news/arrival_date=2026-12-16/news_093000_")
    key = raw_key("kpis", NOW, "xlsx", random.Random(1), "nike")
    assert key.startswith("raw/private/tenant_id=nike/kpis/arrival_date=2026-12-16/")
